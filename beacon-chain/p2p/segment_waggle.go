package p2p

// The payload's segments over Waggle (--seacast-waggle). The host runs go-waggle beside gossipsub,
// and SEACAST's node for the payload runs on it, one at each fork digest at which the sync service
// takes segments. The segment topic is then not on gossipsub at all; every other topic is.

import (
	"context"
	"fmt"
	"sync"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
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
	errSegmentWaggleOff = errors.New("the payload's segments are not on Waggle")

	segmentWaggleViolations = promauto.NewCounter(prometheus.CounterOpts{
		Name: "p2p_seacast_waggle_violations_total",
		Help: "Messages Waggle peers sent on the payload segment topic that break SEACAST's encoding.",
	})
	segmentWaggleFaults = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "p2p_seacast_waggle_faults_total",
		Help: "Faults the payload's SEACAST node on Waggle found against its peers, by kind.",
	}, []string{"fault"})
)

// segmentWaggle is the host's Waggle and the payload's nodes on it, by fork digest.
type segmentWaggle struct {
	w    *gw.Waggle
	stop func() // ConfigureHost's

	mu    sync.Mutex
	nodes map[[4]byte]*segmentWaggleNode
}

type segmentWaggleNode struct {
	n      *segmentgossip.WaggleNode
	cancel context.CancelFunc
	done   chan struct{}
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

// close stops every node, then Waggle on the host.
func (sw *segmentWaggle) close() {
	sw.mu.Lock()
	nodes := sw.nodes
	sw.nodes = map[[4]byte]*segmentWaggleNode{}
	sw.mu.Unlock()
	for _, n := range nodes {
		n.cancel()
		<-n.done
	}
	sw.stop()
	sw.w.Close()
}

// node is the node at digest, nil if there is none.
func (sw *segmentWaggle) node(digest [4]byte) *segmentgossip.WaggleNode {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if n := sw.nodes[digest]; n != nil {
		return n.n
	}
	return nil
}

// running is the nodes that run.
func (sw *segmentWaggle) running() []*segmentgossip.WaggleNode {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	out := make([]*segmentgossip.WaggleNode, 0, len(sw.nodes))
	for _, n := range sw.nodes {
		out = append(out, n.n)
	}
	return out
}

// segmentWaggleTopic is the payload's Waggle topic at digest: the digest's 4 bytes, then the gossip
// topic's message name, as gattaca-com/pq-silver names its Waggle topics.
func segmentWaggleTopic(digest [4]byte) string {
	return string(digest[:]) + GossipExecutionPayloadSegmentMessage
}

// JoinSegmentWaggle runs the payload's node on Waggle at digest until LeaveSegmentWaggle or the
// service stops. A node that runs already at digest stays as it is. accept is the node's level 1,
// the payload's accept path with its verdict as gossipsub's validation result: the node runs it on
// its goroutine, on each segment it receives, so it must neither publish segments nor wait for the
// node.
func (s *Service) JoinSegmentWaggle(digest [4]byte, accept func(*ethpb.ExecutionPayloadSegment) pubsub.ValidationResult) error {
	sw := s.segmentWaggle
	if sw == nil || s.segmentPayloadType == nil {
		return errSegmentWaggleOff
	}
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if sw.nodes[digest] != nil {
		return nil
	}
	topic := segmentWaggleTopic(digest)
	n, err := segmentgossip.NewWaggleNode(s.host, sw.w, s.segmentPayloadType, segmentgossip.WaggleConfig{
		Digest:    digest,
		TopicName: topic,
		Mesh:      segmentgossip.Mesh{D: gossipSubD, Dlo: gossipSubDlo, Dhi: gossipSubDhi},
		Heartbeat: gossipSubHeartbeatInterval,
		Limits:    pubsub.DefaultSeacastLimits,
		Verify: func(seg *ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
			switch accept(seg) {
			case pubsub.ValidationAccept:
				return segmentgossip.ChunkAccept
			case pubsub.ValidationReject:
				return segmentgossip.ChunkReject
			default:
				return segmentgossip.ChunkIgnore
			}
		},
		Violation: func(p peer.ID, err error) {
			segmentWaggleViolations.Inc()
			log.WithError(err).WithField("peer", p).Debug("Waggle peer broke SEACAST's encoding on the payload segment topic")
		},
		Events: func(e seacast.NodeEvent) {
			if e.Kind == seacast.EventFault {
				segmentWaggleFaults.WithLabelValues(fmt.Sprint(e.Fault)).Inc()
			}
		},
	})
	if err != nil {
		return errors.Wrap(err, "could not make the payload's node on Waggle")
	}
	ctx, cancel := context.WithCancel(s.ctx)
	run := &segmentWaggleNode{n: n, cancel: cancel, done: make(chan struct{})}
	sw.nodes[digest] = run
	go func() {
		defer close(run.done)
		if err := n.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.WithError(err).WithField("digest", fmt.Sprintf("%#x", digest)).Error("The payload's node on Waggle stopped")
		}
	}()
	// The node's live window starts from the clock's slot; the slot ticker moves it from then on.
	go func() {
		if err := n.AdvanceSlot(s.seacastCurrentSlot()); err != nil {
			log.WithError(err).Debug("Could not give the payload's node on Waggle its slot")
		}
	}()
	log.WithFields(logrus.Fields{
		"digest": fmt.Sprintf("%#x", digest),
		"topic":  fmt.Sprintf("%#x", topic),
	}).Info("Payload segments on Waggle")
	return nil
}

// LeaveSegmentWaggle stops the payload's node on Waggle at digest, if one runs.
func (s *Service) LeaveSegmentWaggle(digest [4]byte) {
	sw := s.segmentWaggle
	if sw == nil {
		return
	}
	sw.mu.Lock()
	run := sw.nodes[digest]
	delete(sw.nodes, digest)
	sw.mu.Unlock()
	if run != nil {
		run.cancel()
		<-run.done
	}
}

// broadcastSegmentsWaggle is BroadcastSegments on Waggle: the node at digest publishes the group,
// after the payload's path has noted it under place. It returns ErrSegmentsNoPeers when the node has
// no link up, and ErrSegmentsNotEnqueued when the node pushed the group to no peer.
func (s *Service) broadcastSegmentsWaggle(digest [4]byte, place string, segs []*segments.SegmentMessage) error {
	n := s.segmentWaggle.node(digest)
	if n == nil {
		return errors.Wrapf(errSegmentWaggleOff, "no node at digest %#x", digest)
	}
	if len(n.Peers()) == 0 {
		return ErrSegmentsNoPeers
	}
	pbs := make([]*ethpb.ExecutionPayloadSegment, 0, len(segs))
	for _, seg := range segs {
		pb, err := seg.ToProto()
		if err != nil {
			return errors.Wrap(err, "could not convert payload segment to its wire type")
		}
		pbs = append(pbs, pb)
	}
	d := segs[0].Descriptor
	count, threshold := int(d.Count), int(d.Required()) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	s.SegmentGroupSeen(bytesutil.ToBytes32(segs[0].Group), place, count, threshold)
	res, err := n.Publish(pbs)
	if err != nil {
		return errors.Wrap(err, "could not publish payload segments on Waggle")
	}
	if res.Refused || res.PeersAdmitted == 0 {
		return ErrSegmentsNotEnqueued
	}
	return nil
}
