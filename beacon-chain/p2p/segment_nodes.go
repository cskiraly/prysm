package p2p

// The host runs a SEACAST node at each fork digest where sync accepts segments: on Waggle with
// --seacast-waggle (segment_waggle.go), on gossipsub's router otherwise (segment_driver.go). Both
// bindings share the node's Prysm side (segmentgossip.WaggleConfig) and the table of nodes here.

import (
	"context"
	"fmt"
	"sync"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
)

// segmentNode is a SEACAST node at one fork digest, on either binding.
type segmentNode interface {
	Run(ctx context.Context) error
	Peers() []peer.ID
	PeersOf(t seacast.TypeID) []peer.ID
	Reserve(t seacast.TypeID) (release func(), ok bool)
	Publish(ctx context.Context, segs []*ethpb.ExecutionPayloadSegment) (seacast.PublishResult, error)
	PublishAggregate(ctx context.Context, segs []*segments.SegmentMessage, open func() bool) (seacast.PublishResult, error)
	AdvanceSlot(slot uint64, ended ...seacast.GroupID) error
	DropPayloadGroup(ctx context.Context, key [32]byte) error
}

var (
	_ segmentNode = (*segmentgossip.WaggleNode)(nil)
	_ segmentNode = (*segmentgossip.GossipNode)(nil)
)

// segmentNodes is a binding's SEACAST nodes by fork digest. A node stays in nodes until it has
// stopped, so that its digest's topics are gone before another node can take them. A node being
// stopped is marked stopping: lookups pass it over, and a join at its digest waits for it. Nothing
// waits for a node while it holds mu.
type segmentNodes[N segmentNode] struct {
	binding string // the binding's name, for the logs
	stop    func() // called by close, once every node has stopped

	mu     sync.Mutex
	nodes  map[[4]byte]*segmentNodeRun[N]
	closed bool
}

type segmentNodeRun[N segmentNode] struct {
	n        N
	cancel   context.CancelFunc
	done     chan struct{}
	stopping bool // under mu
}

func newSegmentNodes[N segmentNode](binding string, stop func()) segmentNodes[N] {
	return segmentNodes[N]{binding: binding, stop: stop, nodes: map[[4]byte]*segmentNodeRun[N]{}}
}

// close stops every node and takes no more, then calls stop.
func (sn *segmentNodes[N]) close() {
	sn.mu.Lock()
	sn.closed = true
	runs := make([]*segmentNodeRun[N], 0, len(sn.nodes))
	for _, run := range sn.nodes {
		run.stopping = true
		run.cancel()
		runs = append(runs, run)
	}
	sn.mu.Unlock()
	for _, run := range runs {
		<-run.done
	}
	sn.mu.Lock()
	clear(sn.nodes)
	sn.mu.Unlock()
	if sn.stop != nil {
		sn.stop()
	}
}

// lookup is the node at digest; false if there is none.
func (sn *segmentNodes[N]) lookup(digest [4]byte) (N, bool) {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	if run := sn.nodes[digest]; run != nil && !run.stopping {
		return run.n, true
	}
	var none N
	return none, false
}

// node is the node at digest, N's zero value if there is none.
func (sn *segmentNodes[N]) node(digest [4]byte) N {
	n, _ := sn.lookup(digest)
	return n
}

// running is the nodes that run.
func (sn *segmentNodes[N]) running() map[[4]byte]N {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	out := make(map[[4]byte]N, len(sn.nodes))
	for digest, run := range sn.nodes {
		if !run.stopping {
			out[digest] = run.n
		}
	}
	return out
}

// join runs a node at digest until leave or close, unless one runs there: newNode makes it, under
// mu, with the context the node runs under, which parent's end ends too. A join after close returns
// off. It reports whether it started a node, and the node.
func (sn *segmentNodes[N]) join(parent context.Context, digest [4]byte, off error, newNode func(ctx context.Context) (N, error)) (N, bool, error) {
	var none N
	sn.mu.Lock()
	defer sn.mu.Unlock()
	for {
		if sn.closed {
			return none, false, off
		}
		run := sn.nodes[digest]
		if run == nil {
			break
		}
		if !run.stopping {
			return none, false, nil
		}
		// The digest's node is stopping, and its topics go when it has stopped.
		sn.mu.Unlock()
		<-run.done
		sn.mu.Lock()
		if sn.nodes[digest] == run {
			delete(sn.nodes, digest)
		}
	}
	ctx, cancel := context.WithCancel(parent)
	n, err := newNode(ctx)
	if err != nil {
		cancel()
		return none, false, err
	}
	run := &segmentNodeRun[N]{n: n, cancel: cancel, done: make(chan struct{})}
	sn.nodes[digest] = run
	go func() {
		err := n.Run(ctx)
		close(run.done)
		if err == nil || ctx.Err() != nil {
			return
		}
		// The node stopped by itself (its topic could not be made, say): it leaves nodes, so that a
		// later join can run another.
		log.WithError(err).WithField("digest", fmt.Sprintf("%#x", digest)).Errorf("The SEACAST node on %s stopped", sn.binding)
		cancel()
		sn.mu.Lock()
		if sn.nodes[digest] == run {
			delete(sn.nodes, digest)
		}
		sn.mu.Unlock()
	}()
	return n, true, nil
}

// leave stops the node at digest, if one runs, and returns once it has stopped. From the start of
// the stop, lookups pass the node over.
func (sn *segmentNodes[N]) leave(digest [4]byte) {
	sn.mu.Lock()
	run := sn.nodes[digest]
	if run != nil {
		run.stopping = true
		run.cancel()
	}
	sn.mu.Unlock()
	if run == nil {
		return
	}
	<-run.done
	sn.mu.Lock()
	if sn.nodes[digest] == run {
		delete(sn.nodes, digest)
	}
	sn.mu.Unlock()
}

// segmentNodeMetrics is what a binding's nodes count.
type segmentNodeMetrics struct {
	violations prometheus.Counter
	faults     *prometheus.CounterVec
	events     *prometheus.CounterVec
}

// counted counts a node's rules under m.events. The node's goroutine and its link writers call it, so
// every counter's series is resolved before it is handed out.
func (m segmentNodeMetrics) counted() func(seacast.Counter) {
	var series [seacast.Counters]prometheus.Counter
	for c := range series {
		series[c] = m.events.WithLabelValues(seacast.CounterName(seacast.Counter(c)))
	}
	return func(c seacast.Counter) {
		if int(c) < len(series) {
			series[c].Inc()
		}
	}
}

// segmentNodeConfig is the node's settings at digest, on the binding whose topic names are topic and
// aggregateTopic, with accept and acceptAggregate as its level 1, which run until ctx ends.
// acceptAggregate nil: the node runs the payload alone. decoded takes each coded payload group the
// node decodes, on the node's goroutine; nil: nothing takes them.
func (s *Service) segmentNodeConfig(
	ctx context.Context,
	digest [4]byte,
	topic, aggregateTopic string,
	m segmentNodeMetrics,
	accept func(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult,
	acceptAggregate pubsub.ValidatorEx,
	decoded func(DecodedSegmentGroup),
) segmentgossip.WaggleConfig {
	cfg := segmentgossip.WaggleConfig{
		Digest:     digest,
		TopicName:  topic,
		Gossip:     pubsubGossipParam(),
		Limits:     seacast.DefaultLimits,
		UplinkMbps: features.Get().SeacastUplinkMbps,
		// The node pushes what a decode rebuilt only with --seacast-repair-push; it always announces it.
		RepairPush: features.Get().SeacastRepairPush,
		Counted:    m.counted(),
		Verify: func(seg *ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
			return waggleVerdict(accept(ctx, seg))
		},
		Violation: func(p peer.ID, err error) {
			m.violations.Inc()
			log.WithError(err).WithField("peer", p).Debug("Peer broke SEACAST's encoding")
		},
		Events: func(e seacast.NodeEvent) {
			switch e.Kind {
			case seacast.EventFault:
				m.faults.WithLabelValues(fmt.Sprint(e.Fault)).Inc()
			case seacast.EventDecoded:
				if p, ok := e.Payload.(*segmentgossip.DecodedPayload); ok && decoded != nil {
					decoded(*p)
				}
			}
		},
	}
	if acceptAggregate != nil {
		fullTopic := s.aggregateSegmentTopic(digest)
		cfg.Aggregate = &segmentgossip.WaggleAggregateConfig{
			Type:      s.segmentAggregateType,
			TopicName: aggregateTopic,
			Verify: func(from peer.ID, data []byte) segmentgossip.ChunkVerdict {
				msg := &pubsub.Message{
					Message:      &pubsubpb.Message{Topic: &fullTopic, Data: data},
					ReceivedFrom: from,
				}
				return waggleVerdict(acceptAggregate(ctx, from, msg))
			},
		}
	}
	return cfg
}

func waggleVerdict(result pubsub.ValidationResult) segmentgossip.ChunkVerdict {
	switch result {
	case pubsub.ValidationAccept:
		return segmentgossip.ChunkAccept
	case pubsub.ValidationReject:
		return segmentgossip.ChunkReject
	default:
		return segmentgossip.ChunkIgnore
	}
}

// segmentNodeAt is the node at digest on whichever binding runs, nil if none runs there.
func (s *Service) segmentNodeAt(digest [4]byte) segmentNode {
	if sw := s.segmentWaggle; sw != nil {
		if n, ok := sw.lookup(digest); ok {
			return n
		}
		return nil
	}
	if sd := s.segmentDriver; sd != nil {
		if n, ok := sd.lookup(digest); ok {
			return n
		}
	}
	return nil
}

// segmentNodesRunning is the nodes that run, on whichever binding.
func (s *Service) segmentNodesRunning() map[[4]byte]segmentNode {
	out := map[[4]byte]segmentNode{}
	if sw := s.segmentWaggle; sw != nil {
		for digest, n := range sw.running() {
			out[digest] = n
		}
	}
	if sd := s.segmentDriver; sd != nil {
		for digest, n := range sd.running() {
			out[digest] = n
		}
	}
	return out
}

// segmentBinding is the name of the binding the segments run on, for errors.
func (s *Service) segmentBinding() string {
	if s.segmentWaggle != nil {
		return "Waggle"
	}
	return "gossipsub"
}

// broadcastSegmentsNode is BroadcastSegments on a node: the node at digest publishes the group,
// after the payload's path has noted it under place. A group our publish already put out counts as
// sent, and its chunks are not sent again: the node would admit them to no peer. It returns
// ErrSegmentsNoPeers when no node runs at digest or the node has no link up, and
// ErrSegmentsNotEnqueued when the node pushed the group to no peer, did not take it before ctx ended
// (then it does not publish it later), or still waits to take an earlier one.
func (s *Service) broadcastSegmentsNode(ctx context.Context, digest [4]byte, place string, segs []*segments.SegmentMessage) error {
	root := string(segs[0].Group)
	if s.segmentPayloadType != nil && s.segmentPayloadType.Sent(root) {
		return nil
	}
	n, release, err := s.reserveSegmentPublish(ctx, digest, seacast.TypePayload)
	if err != nil {
		return err
	}
	pbs := make([]*ethpb.ExecutionPayloadSegment, 0, len(segs))
	for _, seg := range segs {
		pb, err := seg.ToProto()
		if err != nil {
			release()
			return errors.Wrap(err, "could not convert payload segment to its wire type")
		}
		pbs = append(pbs, pb)
	}
	d := segs[0].Descriptor
	count, threshold := int(d.Count), int(d.Required()) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	s.SegmentGroupSeen(bytesutil.ToBytes32(segs[0].Group), place, count, threshold)
	_, err = awaitSegmentPublish(ctx, release, func() (bool, error) {
		res, err := n.Publish(ctx, pbs)
		if errors.Is(err, segmentgossip.ErrNotSent) {
			return false, errors.Wrapf(ErrSegmentsNotEnqueued, "no peer's queue on %s took a chunk in time", s.segmentBinding())
		}
		if err != nil {
			return false, errors.Wrapf(err, "could not publish payload segments on %s", s.segmentBinding())
		}
		if res.Refused || res.PeersAdmitted == 0 {
			return false, ErrSegmentsNotEnqueued
		}
		if s.segmentPayloadType != nil {
			s.segmentPayloadType.MarkSent(root)
		}
		return true, nil
	})
	return err
}

// reserveSegmentPublish takes the place of type t's publish on the node at digest, before the batch is
// prepared: ErrSegmentsNoPeers when no node runs there or no peer can take t (PeersOf: on gossipsub,
// t's topic has none; on Waggle, no link is up), ErrSegmentsNotEnqueued when ctx has ended or an
// earlier publish of t still waits for the node.
func (s *Service) reserveSegmentPublish(ctx context.Context, digest [4]byte, t seacast.TypeID) (segmentNode, func(), error) {
	n := s.segmentNodeAt(digest)
	if n == nil || len(n.PeersOf(t)) == 0 {
		return nil, nil, ErrSegmentsNoPeers
	}
	if ctx.Err() != nil {
		return nil, nil, errors.Wrapf(ErrSegmentsNotEnqueued, "the caller gave the group up before the node on %s took it", s.segmentBinding())
	}
	release, ok := n.Reserve(t)
	if !ok {
		return nil, nil, errors.Wrapf(ErrSegmentsNotEnqueued, "an earlier group still waits for the node on %s", s.segmentBinding())
	}
	return n, release, nil
}

// awaitSegmentPublish runs the publish, holding the reservation until it returns, and reports what it
// did. Either node's publish keeps the caller's deadline: one the node took before ctx ended reports
// its outcome, which a wait that ended at the deadline would lose, and one it didn't take never runs.
func awaitSegmentPublish(ctx context.Context, release func(), publish func() (bool, error)) (bool, error) {
	sent, err := publish()
	release()
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return false, errors.Wrap(ErrSegmentsNotEnqueued, "the node did not take the group in time")
	}
	return sent, err
}
