package p2p

// Without --seacast-waggle, the host runs a SEACAST node on gossipsub's router at each fork digest
// where sync accepts segments: seacast-go's driver, one per digest, under one mux that is the router's
// hooks (pubsub.WithRouterHooks) and claims the segment topics.

import (
	"context"
	"fmt"
	"runtime"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"
)

var (
	errSegmentGossipOff = errors.New("the segment path on gossipsub is off")

	segmentGossipMetrics = segmentNodeMetrics{
		violations: promauto.NewCounter(prometheus.CounterOpts{
			Name: "p2p_seacast_gossip_violations_total",
			Help: "Messages gossipsub peers sent on the segment topics that break SEACAST's encoding.",
		}),
		faults: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "p2p_seacast_gossip_faults_total",
			Help: "Faults the SEACAST node on gossipsub found against its peers, by kind.",
		}, []string{"fault"}),
		events: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "p2p_seacast_gossip_events_total",
			Help: "The rules the SEACAST node on gossipsub applied, by the node's counter name.",
		}, []string{"counter"}),
	}
)

// segmentDriver is the router's hooks on the segment topics, and the SEACAST nodes on them by fork
// digest.
type segmentDriver struct {
	segmentNodes[*segmentgossip.GossipNode]
	mux *gossipsub.Mux
}

// newSegmentDriver makes the hooks, which claim the payload's segment topic at every digest, and the
// aggregates' with aggregates. The router hands the node of a claimed topic its messages and control,
// and drops them where no node runs.
func newSegmentDriver(aggregates bool) *segmentDriver {
	claim := func(topic string) bool {
		return isSegmentTopic(topic) || (aggregates && isAggregateSegmentTopic(topic))
	}
	return &segmentDriver{
		segmentNodes: newSegmentNodes[*segmentgossip.GossipNode]("gossipsub", nil),
		mux:          gossipsub.NewMux(claim),
	}
}

// JoinSegmentGossip runs the node on gossipsub at digest until LeaveSegmentGossip or service
// shutdown. It subscribes to the digest's segment topics, so that the router keeps their meshes,
// which are the node's relations; their messages reach the node, not the subscriptions. The callbacks
// validate on workers, as many and with as long a queue as the router's validators have. A chunk
// beyond both is validated on the router's event loop, so the callbacks must neither call the router
// nor wait for it. decoded takes each coded payload group the node decodes, on the router's event
// loop, under the same rule.
func (s *Service) JoinSegmentGossip(digest [4]byte, accept func(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult, acceptAggregate pubsub.ValidatorEx, decoded func(DecodedSegmentGroup)) error {
	sd := s.segmentDriver
	if sd == nil || s.segmentPayloadType == nil {
		return errSegmentGossipOff
	}
	topic := fmt.Sprintf(ExecutionPayloadSegmentTopicFormat, digest) + s.Encoding().ProtocolSuffix()
	aggregateTopic := s.aggregateSegmentTopic(digest)
	var cfg segmentgossip.WaggleConfig
	n, started, err := sd.join(s.ctx, digest, errSegmentGossipOff, func(ctx context.Context) (*segmentgossip.GossipNode, error) {
		cfg = s.segmentNodeConfig(ctx, digest, topic, aggregateTopic, segmentGossipMetrics, accept, acceptAggregate, decoded)
		// The router's own validators: pubsub's default workers, and the queue pubsubOptions sets.
		cfg.Validators, cfg.ValidateQueue = runtime.NumCPU(), int(s.cfg.QueueSize)
		topics := []string{topic}
		if cfg.Aggregate != nil {
			topics = append(topics, aggregateTopic)
		}
		subs := make([]*pubsub.Subscription, 0, len(topics))
		cancelSubs := func() {
			for _, sub := range subs {
				sub.Cancel()
			}
		}
		for _, t := range topics {
			sub, err := s.SubscribeToTopic(t)
			if err != nil {
				cancelSubs()
				return nil, errors.Wrapf(err, "could not subscribe to %s", t)
			}
			subs = append(subs, sub)
		}
		handles := make(map[string]*pubsub.Topic, len(topics))
		for _, t := range topics {
			handle, err := s.JoinTopic(t)
			if err != nil {
				cancelSubs()
				return nil, errors.Wrapf(err, "could not join %s", t)
			}
			handles[t] = handle
		}
		// The node's peers on a topic are the router's.
		peers := func(topic string) []peer.ID {
			if h := handles[topic]; h != nil {
				return h.ListPeers()
			}
			return nil
		}
		n, err := segmentgossip.NewGossipNode(sd.mux, peers, s.segmentPayloadType, cfg)
		if err != nil {
			cancelSubs()
			return nil, errors.Wrap(err, "could not make the SEACAST node on gossipsub")
		}
		// The subscriptions and the topics end with the node, as sync leaves a topic of its own, before
		// a leave returns: a join after it subscribes again on a topic handle of its own.
		n.OnStop(func() {
			cancelSubs()
			for _, t := range topics {
				if err := s.LeaveTopic(t); err != nil {
					log.WithError(err).WithField("topic", t).Debug("Could not leave a segment topic")
				}
			}
		})
		return n, nil
	})
	if err != nil || !started {
		return err
	}
	// The node's live window starts from the clock's slot; the slot ticker moves it from then on. The
	// slot is read here, so that the goroutine reads no config of the caller's.
	slot := s.seacastCurrentSlot()
	go func() {
		if err := n.AdvanceSlot(slot); err != nil {
			log.WithError(err).Debug("Could not give the SEACAST node on gossipsub its slot")
		}
	}()
	log.WithFields(logrus.Fields{
		"digest": fmt.Sprintf("%#x", digest),
		"topic":  topic,
	}).Info("Payload segments on gossipsub")
	if cfg.Aggregate != nil {
		log.WithFields(logrus.Fields{
			"digest": fmt.Sprintf("%#x", digest),
			"topic":  aggregateTopic,
		}).Info("Aggregate segments on gossipsub")
	}
	return nil
}

// LeaveSegmentGossip stops the SEACAST node on gossipsub at digest, if one runs, and returns once it
// has stopped. From the start of the stop, publishing passes the node over.
func (s *Service) LeaveSegmentGossip(digest [4]byte) {
	if sd := s.segmentDriver; sd != nil {
		sd.leave(digest)
	}
}
