package p2p

import (
	"context"
	"fmt"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/time/slots"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/sirupsen/logrus"
)

// DecodedSegmentGroup is a coded payload group as a SEACAST node's decode recovered it, from the
// segments the node holds: the group's key, the slot the key binds, the descriptor's encoding and the
// bytes the group's root commits to. The node hands it over once per group, after it stored and pushed
// the segments it rebuilt.
type DecodedSegmentGroup = segmentgossip.DecodedPayload

// DropSegmentGroup has the SEACAST node at digest drop the payload group whose key is group, on sync's
// verdict on what the group decoded to, as it drops a group whose decode failed: it keeps, serves and
// forwards none of the group's segments from then on, and drops the later ones at admission. The
// holdings it sent stand. Nothing happens where no node runs at digest. It waits for the node's
// goroutine, until ctx ends.
func (s *Service) DropSegmentGroup(ctx context.Context, digest [4]byte, group [32]byte) error {
	n := s.segmentNodeAt(digest)
	if n == nil {
		return nil
	}
	return n.DropPayloadGroup(ctx, group)
}

// SegmentGroupSeen tells the payload's path the shape of a group and the topic its segments travel
// on, once a segment of it passed validation or this node is about to publish it. The first time
// while the path's record of the group stands, the group is logged with its key (seacast-lite.md §1's
// group_key, which every chunk of the group carries; neither the segments' root nor the block's),
// the slot the path keyed it by, its threshold and its count. At the publisher, the line comes before
// its segments are queued. A no-op while segmented payload gossip is off.
func (s *Service) SegmentGroupSeen(group [32]byte, topic string, count, threshold int) {
	if s.segmentPayloadType == nil {
		return
	}
	slot, isNew := s.segmentPayloadType.NoteGroupSlot(string(group[:]), topic, count, threshold)
	if !isNew {
		return
	}
	log.WithFields(logrus.Fields{
		"group": fmt.Sprintf("%#x", group),
		"slot":  slot,
		"k":     threshold,
		"n":     count,
		"topic": topic,
	}).Info("Payload segment group noted")
}

// seacastWindow moves SEACAST's live window with the beacon slot, from now and then at the start of
// every slot, until the service stops. A no-op while segmented payload gossip is off.
func (s *Service) seacastWindow() {
	if s.segmentPayloadType == nil {
		return
	}
	s.seacastAdvance(uint64(slots.CurrentSlot(s.genesisTime)))
	ticker := slots.NewSlotTicker(s.genesisTime, params.BeaconConfig().SlotDuration())
	defer ticker.Done()
	for {
		select {
		case slot := <-ticker.C():
			s.seacastAdvance(uint64(slot))
		case <-s.ctx.Done():
			return
		}
	}
}

// seacastAdvance tells each node its slot, and has the types drop their records of the groups the
// slot leaves behind.
//
// Where the node runs the PQ aggregates, the aggregate groups of the slots before slot end with their
// slot, as Silver's expire has it: each node that carried one expires it first, while the aggregates'
// type still places it, and the type frees them after. A group opened between the two stays until the
// next advance.
func (s *Service) seacastAdvance(slot uint64) {
	agg := s.segmentAggregateType
	var ended []string
	if agg != nil {
		ended = agg.Ending(slot)
	}
	for digest, n := range s.segmentNodesRunning() {
		var groups []seacast.GroupID
		if len(ended) > 0 {
			topic := s.aggregateSegmentTopic(digest)
			for _, root := range ended {
				if groupTopic, ok := agg.TopicOf(root); ok && groupTopic == topic {
					groups = append(groups, seacast.NewGroupID(segmentgossip.TypeAggregate, [32]byte([]byte(root)), 0))
				}
			}
		}
		if err := n.AdvanceSlot(slot, groups...); err != nil {
			log.WithError(err).Debug("Could not give the SEACAST node its slot")
		}
	}
	s.segmentPayloadType.Advance(slot)
	if agg != nil {
		agg.Advance(slot, ended)
	}
}
