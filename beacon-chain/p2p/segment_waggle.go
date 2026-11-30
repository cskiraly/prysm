package p2p

// The host runs a SEACAST node on Waggle at each fork digest where sync accepts segments.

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
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	gw "github.com/sukunrt/go-waggle/waggle"
)

var (
	errSegmentWaggleOff = errors.New("the segment path on Waggle is off")

	segmentWaggleViolations = promauto.NewCounter(prometheus.CounterOpts{
		Name: "p2p_seacast_waggle_violations_total",
		Help: "Messages Waggle peers sent on the segment topics that break SEACAST's encoding.",
	})
	segmentWaggleFaults = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "p2p_seacast_waggle_faults_total",
		Help: "Faults the SEACAST node on Waggle found against its peers, by kind.",
	}, []string{"fault"})
	segmentWaggleEvents = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "p2p_seacast_waggle_events_total",
		Help: "The rules the SEACAST node on Waggle applied, by the node's counter name.",
	}, []string{"counter"})
)

// waggleCounted counts a node's rules under segmentWaggleEvents. The node's goroutine and its link
// writers call it, so every counter's series is resolved before it is handed out.
func waggleCounted() func(seacast.Counter) {
	var series [seacast.Counters]prometheus.Counter
	for c := range series {
		series[c] = segmentWaggleEvents.WithLabelValues(seacast.CounterName(seacast.Counter(c)))
	}
	return func(c seacast.Counter) {
		if int(c) < len(series) {
			series[c].Inc()
		}
	}
}

// segmentWaggle is the host's Waggle and its SEACAST nodes by fork digest. A node stays in
// nodes until it has stopped, so that its digest's topic is gone before another node can take it.
// A node being stopped is marked stopping: lookups pass it over, and a join at its digest waits for
// it. Nothing waits for a node while it holds mu.
type segmentWaggle struct {
	w    *gw.Waggle
	stop func() // ConfigureHost's

	mu     sync.Mutex
	nodes  map[[4]byte]*segmentWaggleNode
	closed bool
}

type segmentWaggleNode struct {
	n        *segmentgossip.WaggleNode
	cancel   context.CancelFunc
	done     chan struct{}
	stopping bool // under mu
}

// newSegmentWaggle sets go-waggle up on h. It sends a topic on the streams it opens and reads those
// its peers open, as gattaca-com/pq-silver's Waggle does.
func newSegmentWaggle(h host.Host) (*segmentWaggle, error) {
	w := gw.NewWaggle(gw.WithOutboundSendStreams())
	stop, err := wlibp2p.ConfigureHost(w, h)
	if err != nil {
		return nil, errors.Wrap(err, "could not set Waggle up on the host")
	}
	return &segmentWaggle{w: w, stop: stop, nodes: map[[4]byte]*segmentWaggleNode{}}, nil
}

// close stops every node and takes no more, then stops Waggle on the host.
func (sw *segmentWaggle) close() {
	sw.mu.Lock()
	sw.closed = true
	nodes := make([]*segmentWaggleNode, 0, len(sw.nodes))
	for _, n := range sw.nodes {
		n.stopping = true
		n.cancel()
		nodes = append(nodes, n)
	}
	sw.mu.Unlock()
	for _, n := range nodes {
		<-n.done
	}
	sw.mu.Lock()
	clear(sw.nodes)
	sw.mu.Unlock()
	sw.stop()
	sw.w.Close()
}

// node is the node at digest, nil if there is none.
func (sw *segmentWaggle) node(digest [4]byte) *segmentgossip.WaggleNode {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if n := sw.nodes[digest]; n != nil && !n.stopping {
		return n.n
	}
	return nil
}

// running is the nodes that run.
func (sw *segmentWaggle) running() map[[4]byte]*segmentgossip.WaggleNode {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	out := make(map[[4]byte]*segmentgossip.WaggleNode, len(sw.nodes))
	for digest, n := range sw.nodes {
		if !n.stopping {
			out[digest] = n.n
		}
	}
	return out
}

// segmentWaggleTopic is the payload's Waggle topic at digest: the digest's 4 bytes, then the gossip
// topic's message name, as gattaca-com/pq-silver names its Waggle topics.
func segmentWaggleTopic(digest [4]byte) string {
	return string(digest[:]) + GossipExecutionPayloadSegmentMessage
}

func aggregateWaggleTopic(digest [4]byte) string {
	return string(digest[:]) + GossipAggregateAndProofSegmentMessage
}

// JoinSegmentWaggle runs the node at digest until LeaveSegmentWaggle or service shutdown.
// The callbacks validate on the node's goroutine, which they must neither call nor wait for.
func (s *Service) JoinSegmentWaggle(digest [4]byte, accept func(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult, acceptAggregate pubsub.ValidatorEx) error {
	sw := s.segmentWaggle
	if sw == nil || s.segmentPayloadType == nil {
		return errSegmentWaggleOff
	}
	sw.mu.Lock()
	defer sw.mu.Unlock()
	for {
		if sw.closed {
			return errSegmentWaggleOff
		}
		run := sw.nodes[digest]
		if run == nil {
			break
		}
		if !run.stopping {
			return nil
		}
		// The digest's node is stopping, and its topic goes when it has stopped.
		sw.mu.Unlock()
		<-run.done
		sw.mu.Lock()
		if sw.nodes[digest] == run {
			delete(sw.nodes, digest)
		}
	}
	ctx, cancel := context.WithCancel(s.ctx)
	topic := segmentWaggleTopic(digest)
	cfg := segmentgossip.WaggleConfig{
		Digest:     digest,
		TopicName:  topic,
		Gossip:     pubsubGossipParam(),
		Limits:     pubsub.DefaultSeacastLimits,
		UplinkMbps: features.Get().SeacastUplinkMbps,
		Counted:    waggleCounted(),
		Verify: func(seg *ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
			return waggleVerdict(accept(ctx, seg))
		},
		Violation: func(p peer.ID, err error) {
			segmentWaggleViolations.Inc()
			log.WithError(err).WithField("peer", p).Debug("Waggle peer broke SEACAST's encoding")
		},
		Events: func(e seacast.NodeEvent) {
			if e.Kind == seacast.EventFault {
				segmentWaggleFaults.WithLabelValues(fmt.Sprint(e.Fault)).Inc()
			}
		},
	}
	if acceptAggregate != nil {
		fullTopic := s.aggregateSegmentTopic(digest)
		cfg.Aggregate = &segmentgossip.WaggleAggregateConfig{
			Type:      s.segmentAggregateType,
			TopicName: aggregateWaggleTopic(digest),
			Verify: func(from peer.ID, data []byte) segmentgossip.ChunkVerdict {
				msg := &pubsub.Message{
					Message:      &pubsubpb.Message{Topic: &fullTopic, Data: data},
					ReceivedFrom: from,
				}
				return waggleVerdict(acceptAggregate(ctx, from, msg))
			},
		}
	}
	n, err := segmentgossip.NewWaggleNode(s.host, sw.w, s.segmentPayloadType, cfg)
	if err != nil {
		cancel()
		return errors.Wrap(err, "could not make the SEACAST node on Waggle")
	}
	run := &segmentWaggleNode{n: n, cancel: cancel, done: make(chan struct{})}
	sw.nodes[digest] = run
	go func() {
		err := n.Run(ctx)
		close(run.done)
		if err == nil || ctx.Err() != nil {
			return
		}
		// The node stopped by itself (its topic could not be made, say): it leaves nodes, so that a
		// later join can run another.
		log.WithError(err).WithField("digest", fmt.Sprintf("%#x", digest)).Error("The SEACAST node on Waggle stopped")
		cancel()
		sw.mu.Lock()
		if sw.nodes[digest] == run {
			delete(sw.nodes, digest)
		}
		sw.mu.Unlock()
	}()
	// The node's live window starts from the clock's slot; the slot ticker moves it from then on.
	go func() {
		if err := n.AdvanceSlot(s.seacastCurrentSlot()); err != nil {
			log.WithError(err).Debug("Could not give the SEACAST node on Waggle its slot")
		}
	}()
	log.WithFields(logrus.Fields{
		"digest": fmt.Sprintf("%#x", digest),
		"topic":  fmt.Sprintf("%#x", topic),
	}).Info("Payload segments on Waggle")
	if cfg.Aggregate != nil {
		log.WithFields(logrus.Fields{
			"digest": fmt.Sprintf("%#x", digest),
			"topic":  fmt.Sprintf("%#x", cfg.Aggregate.TopicName),
		}).Info("Aggregate segments on Waggle")
	}
	return nil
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

// LeaveSegmentWaggle stops the SEACAST node on Waggle at digest, if one runs, and returns once it
// has stopped. From the start of the stop, publishing passes the node over.
func (s *Service) LeaveSegmentWaggle(digest [4]byte) {
	sw := s.segmentWaggle
	if sw == nil {
		return
	}
	sw.mu.Lock()
	run := sw.nodes[digest]
	if run != nil {
		run.stopping = true
		run.cancel()
	}
	sw.mu.Unlock()
	if run == nil {
		return
	}
	<-run.done
	sw.mu.Lock()
	if sw.nodes[digest] == run {
		delete(sw.nodes, digest)
	}
	sw.mu.Unlock()
}

// broadcastSegmentsWaggle is BroadcastSegments on Waggle: the node at digest publishes the group,
// after the payload's path has noted it under place. It returns ErrSegmentsNoPeers when no node runs
// at digest or the node has no link up, and ErrSegmentsNotEnqueued when the node pushed the group to
// no peer, did not take it before ctx ended (then it does not publish it later), or still waits to
// take an earlier one.
func (s *Service) broadcastSegmentsWaggle(ctx context.Context, digest [4]byte, place string, segs []*segments.SegmentMessage) error {
	n, release, err := s.reserveWagglePublish(ctx, digest, seacast.TypePayload)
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
	_, err = awaitWagglePublish(ctx, release, func() (bool, error) {
		res, err := n.Publish(ctx, pbs)
		if err != nil {
			return false, errors.Wrap(err, "could not publish payload segments on Waggle")
		}
		if res.Refused || res.PeersAdmitted == 0 {
			return false, ErrSegmentsNotEnqueued
		}
		return true, nil
	})
	return err
}

// reserveWagglePublish takes the place of type t's publish on the node at digest, before the batch is
// prepared: ErrSegmentsNoPeers when no node runs there or it has no link up, ErrSegmentsNotEnqueued when
// ctx has ended or an earlier publish of t still waits for the node.
func (s *Service) reserveWagglePublish(ctx context.Context, digest [4]byte, t seacast.TypeID) (*segmentgossip.WaggleNode, func(), error) {
	n := s.segmentWaggle.node(digest)
	if n == nil || len(n.Peers()) == 0 {
		return nil, nil, ErrSegmentsNoPeers
	}
	if ctx.Err() != nil {
		return nil, nil, errors.Wrap(ErrSegmentsNotEnqueued, "the caller gave the group up before the node on Waggle took it")
	}
	release, ok := n.Reserve(t)
	if !ok {
		return nil, nil, errors.Wrap(ErrSegmentsNotEnqueued, "an earlier group still waits for the node on Waggle")
	}
	return n, release, nil
}

// awaitWagglePublish keeps the caller's deadline and holds the reservation until the publish returns.
func awaitWagglePublish(ctx context.Context, release func(), publish func() (bool, error)) (bool, error) {
	type published struct {
		sent bool
		err  error
	}
	out := make(chan published, 1)
	go func() {
		sent, err := publish()
		release()
		out <- published{sent, err}
	}()
	select {
	case p := <-out:
		if ctx.Err() == nil || !errors.Is(p.err, ctx.Err()) {
			return p.sent, p.err
		}
	case <-ctx.Done():
	}
	return false, errors.Wrap(ErrSegmentsNotEnqueued, "the node on Waggle did not take the group in time")
}
