package p2p

// The host runs a SEACAST node on Waggle at each fork digest where sync accepts segments.

import (
	"context"
	"fmt"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	gw "github.com/sukunrt/go-waggle/waggle"
)

var (
	errSegmentWaggleOff = errors.New("the segment path on Waggle is off")

	segmentWaggleMetrics = segmentNodeMetrics{
		violations: promauto.NewCounter(prometheus.CounterOpts{
			Name: "p2p_seacast_waggle_violations_total",
			Help: "Messages Waggle peers sent on the segment topics that break SEACAST's encoding.",
		}),
		faults: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "p2p_seacast_waggle_faults_total",
			Help: "Faults the SEACAST node on Waggle found against its peers, by kind.",
		}, []string{"fault"}),
		events: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "p2p_seacast_waggle_events_total",
			Help: "The rules the SEACAST node on Waggle applied, by the node's counter name.",
		}, []string{"counter"}),
	}
)

// segmentWaggle is the host's Waggle and its SEACAST nodes by fork digest.
type segmentWaggle struct {
	segmentNodes[*segmentgossip.WaggleNode]
	w *gw.Waggle
}

// newSegmentWaggle sets go-waggle up on h. It sends a topic on the streams it opens and reads those
// its peers open, as gattaca-com/pq-silver's Waggle does. Its close stops every node, then Waggle on
// the host.
func newSegmentWaggle(h host.Host) (*segmentWaggle, error) {
	w := gw.NewWaggle(gw.WithOutboundSendStreams())
	stop, err := wlibp2p.ConfigureHost(w, h)
	if err != nil {
		return nil, errors.Wrap(err, "could not set Waggle up on the host")
	}
	return &segmentWaggle{
		segmentNodes: newSegmentNodes[*segmentgossip.WaggleNode]("Waggle", func() {
			stop()
			w.Close()
		}),
		w: w,
	}, nil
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
// The callbacks validate on the node's goroutine, which they must neither call nor wait for. decoded
// takes each coded payload group the node decodes, on that goroutine too.
func (s *Service) JoinSegmentWaggle(digest [4]byte, accept func(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult, acceptAggregate pubsub.ValidatorEx, decoded func(DecodedSegmentGroup)) error {
	sw := s.segmentWaggle
	if sw == nil || s.segmentPayloadType == nil {
		return errSegmentWaggleOff
	}
	topic := segmentWaggleTopic(digest)
	var cfg segmentgossip.WaggleConfig
	n, started, err := sw.join(s.ctx, digest, errSegmentWaggleOff, func(ctx context.Context) (*segmentgossip.WaggleNode, error) {
		cfg = s.segmentNodeConfig(ctx, digest, topic, aggregateWaggleTopic(digest), segmentWaggleMetrics, accept, acceptAggregate, decoded)
		n, err := segmentgossip.NewWaggleNode(s.host, sw.w, s.segmentPayloadType, cfg)
		if err != nil {
			return nil, errors.Wrap(err, "could not make the SEACAST node on Waggle")
		}
		return n, nil
	})
	if err != nil || !started {
		return err
	}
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

// LeaveSegmentWaggle stops the SEACAST node on Waggle at digest, if one runs, and returns once it
// has stopped. From the start of the stop, publishing passes the node over.
func (s *Service) LeaveSegmentWaggle(digest [4]byte) {
	if sw := s.segmentWaggle; sw != nil {
		sw.leave(digest)
	}
}
