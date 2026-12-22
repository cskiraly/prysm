package segmentintegrationtest

import (
	"fmt"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// seacastPayloadOn is SEGMENT_SEACAST_PAYLOAD: 1 puts the payload's topic on SEACAST's path (v2's) as an object
// type at protocol-v2.md §6.1's setting (protocol.md as a setting), the phase matcher excluding it; unset, the
// payload runs on the phase path as before. The payload-only cell for now: not beside the columns.
func seacastPayloadOn(t *testing.T) bool {
	switch v := os.Getenv("SEGMENT_SEACAST_PAYLOAD"); v {
	case "":
		return false
	case "1":
		return true
	default:
		t.Fatalf("bad SEGMENT_SEACAST_PAYLOAD %q (want 1 or unset)", v)
		return false
	}
}

// payloadPath is the cell's state for the payload on the path: each message's group (its root, the descriptor's
// group id) with its message number, the wire bytes by index for the decoder, K, and every node's counters and
// store.
type payloadPath struct {
	mu     sync.Mutex
	slot   map[string]uint64
	msgs   map[string][][]byte
	need   map[string]int
	ctrs   []pubsub.SeacastCounters
	stores []*pubsub.MapCellStore
}

func newPayloadPath(n int) *payloadPath {
	p := &payloadPath{slot: map[string]uint64{}, msgs: map[string][][]byte{}, need: map[string]int{},
		ctrs: make([]pubsub.SeacastCounters, n), stores: make([]*pubsub.MapCellStore, n)}
	for i := range p.stores {
		p.stores[i] = pubsub.NewMapCellStore()
	}
	return p
}

// note records message m's group from its arm: the root its structured ids name, the arm's bytes and K.
func (p *payloadPath) note(t *testing.T, m int, arm wireArm) {
	ids := segmentIDs(arm)
	if len(ids) == 0 {
		t.Fatal("SEGMENT_SEACAST_PAYLOAD needs the structured ids (SEGMENT_STRUCTURED_IDS)")
	}
	k, ok := segIDKey(ids[0])
	if !ok {
		t.Fatal("SEGMENT_SEACAST_PAYLOAD: the payload's first id is not structured")
	}
	root := string(k.group[:])
	p.mu.Lock()
	p.slot[root] = uint64(m) // lint:ignore uintcast -- a small positive message number.
	p.msgs[root] = arm.msgs
	p.need[root] = arm.need
	p.mu.Unlock()
}

// opts is node i's path options with push degree r: the payload type, its counters, every node's JOIN, the machine.
// The caller's phase matcher excludes the payload's topic.
func (p *payloadPath) opts(i, r int) []pubsub.Option {
	T := &seacastPayloadType{p: p, degree: r, store: p.stores[i]}
	opts := []pubsub.Option{pubsub.WithSeacast([]pubsub.ObjectType{T}, &p.ctrs[i]),
		pubsub.WithSeacastRoles(payloadRoles{}), pubsub.WithSeacastMachine()}
	if repairLateOn() {
		opts = append(opts, pubsub.WithRepairWritten(noteRepairWrite),
			pubsub.WithRepairPopped(func(_ peer.ID, fate pubsub.RepairFate, n int, waited time.Duration) {
				noteRepairPop(repairPopFate(fate), n, waited)
			}))
	}
	return opts
}

// shape is the payload's N and K: one arm per cell, so every group's are the same; the arm's defaults before any.
func (p *payloadPath) shape() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for root, m := range p.msgs {
		return len(m), p.need[root]
	}
	return 128, 64
}

// total is every node's counters summed.
func (p *payloadPath) total() *pubsub.SeacastCounters {
	var t pubsub.SeacastCounters
	tv := reflect.ValueOf(&t).Elem()
	for i := range p.ctrs {
		cv := reflect.ValueOf(&p.ctrs[i]).Elem()
		for f := 0; f < cv.NumField(); f++ {
			src, ok := cv.Field(f).Addr().Interface().(*atomic.Int64)
			if !ok {
				continue
			}
			tv.Field(f).Addr().Interface().(*atomic.Int64).Add(src.Load())
		}
	}
	return &t
}

// line is the path's counters over the run, and the check that the payload ran on the path: chunks accepted
// there, and no JOIN refused (a refusal is the phase matcher still claiming the topic).
func (p *payloadPath) line(t *testing.T) string {
	c := p.total()
	if c.Accepted.Load() == 0 || c.Refused.Load() != 0 {
		t.Errorf("SEGMENT_SEACAST_PAYLOAD: accepted on the path %d (want some), JOINs refused %d (want 0): the payload did not run on v2's path",
			c.Accepted.Load(), c.Refused.Load())
	}
	// A decode at K rebuilds the N - K chunks not received meanwhile (§4.6 decode_group's new); far fewer means
	// something else marked them held before the decode installed (the phase path's HaveAll at completion did).
	n, k := p.shape()
	if d := c.DecodesDone.Load(); d > 0 && 2*c.CellsRebuilt.Load() < d*int64(n-k) {
		t.Errorf("SEGMENT_SEACAST_PAYLOAD: %d cells rebuilt over %d decodes (want at least half of %d each): the decodes were pre-empted",
			c.CellsRebuilt.Load(), d, n-k)
	}
	return fmt.Sprintf("payload on v2's path (SEGMENT_SEACAST_PAYLOAD, protocol-v2.md §6.1): pushed %d, offered %d, arrived %d, accepted %d, "+
		"own %d, rejected %d, ignored %d, refused JOINs %d; wants sent %d, served from store %d, gossip ids offered %d; holdings sent %d, "+
		"duplicates acked %d; groups completed %d, decodes done %d failed %d, cells rebuilt %d, repair pushes %d offers %d",
		c.Pushed.Load(), c.Offered.Load(), c.Arrived.Load(), c.Accepted.Load(), c.Own.Load(), c.Rejected.Load(), c.Ignored.Load(),
		c.Refused.Load(), c.WantsSent.Load(), c.ServedFromStore.Load(), c.GossipIdsOffered.Load(), c.HoldingsSent.Load(),
		c.DupAcked.Load(), c.GroupsCompleted.Load(), c.DecodesDone.Load(), c.DecodesFailed.Load(), c.CellsRebuilt.Load(),
		c.RepairPushes.Load(), c.RepairOffers.Load())
}

// seacastPayloadType is the payload on SEACAST's path at protocol-v2.md §6.1's setting: one family, every group
// the payload of one message (Cross none), interest ALL and duty FORWARD at every node (payloadRoles), the push
// relation the mesh (Eager, RNode the node's push degree), the announce relation the mesh plus the heartbeat's
// sample (AnnounceSample), the decode claim at K (DecodeAtK, under the machine), the repair into the mesh (REPAIR_TO,
// RepairToRelation: §6.3's "v0.3: the mesh"), no start delay, no serve limit.
type seacastPayloadType struct {
	p      *payloadPath
	store  *pubsub.MapCellStore
	degree int
}

func (*seacastPayloadType) Name() string { return "payload" }

func (s *seacastPayloadType) Params() pubsub.TypeParams {
	return pubsub.TypeParams{Eager: true, RNode: s.degree, AnnounceExtra: pubsub.AnnounceSample,
		RepairTo: pubsub.RepairToRelation, DecodeAtK: func(string) bool { return true }}
}

func (*seacastPayloadType) Topics() []string { return []string{segmentTopic()} }

// HeaderKnown: the harness's payload carries no header to wait for (the toy installs every header at the publish).
func (*seacastPayloadType) HeaderKnown(string) bool { return true }

// IndexCount is the group's N, Threshold its K: the arm's (aadaptcf: 128 and 64); before the group is known, the
// arm's defaults.
func (s *seacastPayloadType) IndexCount(root string) int {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	if m, ok := s.p.msgs[root]; ok {
		return len(m)
	}
	return 128
}

func (s *seacastPayloadType) Threshold(root string) int {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	if k, ok := s.p.need[root]; ok {
		return k
	}
	return 64
}

func (s *seacastPayloadType) Store() pubsub.CellStore { return s.store }

// SlotOf is the group's message number, the slot the driver advances every router to (SeacastAdvanceSlot).
func (s *seacastPayloadType) SlotOf(root string) (uint64, bool) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	sl, ok := s.p.slot[root]
	return sl, ok
}

func (*seacastPayloadType) TopicOf(root string) (string, bool) {
	return segmentTopic(), len(root) == 32
}

func (*seacastPayloadType) DerivedInterest(string, pubsub.NodeID, pubsub.Join) ([]uint32, bool) {
	return nil, false
}

func (*seacastPayloadType) Cross(string, uint32) (pubsub.GroupIndex, string, bool) {
	return pubsub.GroupIndex{}, "", false
}

func (*seacastPayloadType) Family(string) string { return "payload" }

// Decode rebuilds the group's missing chunks from the arm's bytes (pubsub.Decoder): with signing off a chunk's id
// is its data's, so the rebuilt message is the published one, byte for byte.
func (s *seacastPayloadType) Decode(root string, held []uint32) func() (map[uint32]*pubsub.Message, bool) {
	s.p.mu.Lock()
	msgs, need := s.p.msgs[root], s.p.need[root]
	s.p.mu.Unlock()
	return func() (map[uint32]*pubsub.Message, bool) {
		if msgs == nil || len(held) < need {
			return nil, false
		}
		have := make(map[uint32]bool, len(held))
		for _, i := range held {
			have[i] = true
		}
		out := map[uint32]*pubsub.Message{}
		for i := range msgs {
			if !have[uint32(i)] { // lint:ignore uintcast -- an index below 128.
				tp := segmentTopic()
				out[uint32(i)] = &pubsub.Message{Message: &pubsubpb.Message{Data: msgs[i], Topic: &tp}} // lint:ignore uintcast -- an index below 128.
			}
		}
		return out, true
	}
}

// payloadRoles: every node joins the payload with interest ALL and duty FORWARD (§6.1's JOIN).
type payloadRoles struct{}

func (payloadRoles) JoinOf(_ peer.ID, T pubsub.ObjectType) (pubsub.Join, bool) {
	if T.Name() != "payload" {
		return pubsub.Join{}, false
	}
	return pubsub.Join{Interest: pubsub.InterestAll, Duty: pubsub.DutyForward}, true
}

func (payloadRoles) NodeIDOf(peer.ID) (pubsub.NodeID, bool) { return pubsub.NodeID{}, false }
