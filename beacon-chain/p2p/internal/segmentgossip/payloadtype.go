package segmentgossip

import (
	"bytes"
	"sync"

	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
)

// MaxPlainChunks is the payload's MAX_PLAIN_CHUNKS (seacast-lite.md §8), the most indices a payload
// group can have. Before a group's descriptor is known, it stands for the group's count.
const MaxPlainChunks = 8192

// PayloadConfig is what the payload type needs from the node.
type PayloadConfig struct {
	// CurrentTopic is the segment topic at the current fork digest.
	CurrentTopic func() string
	// CurrentSlot is the node's current slot.
	CurrentSlot func() uint64
	// UplinkMbps is the node's configured uplink, which sets the push budget.
	UplinkMbps int
}

// groupShape is what the node learned of a group when it published it or its first segment passed
// validation, and whether our own publish of it put a chunk out (MarkSent).
type groupShape struct {
	n, k  int
	slot  uint64
	topic string
	sent  bool
	// held is a copy of the first K segments of a coded group that passed level 1 (NoteHeld), until
	// the group's decode takes them or the live window passes the group.
	held map[uint32]*ethpb.ExecutionPayloadSegment
	// decoded is set once the group's decode took its held segments; no segment is kept after it.
	decoded bool
}

// PayloadType is the execution payload on SEACAST's path (seacast.md §6.1): one group per
// payload, keyed by its group key (seacast-lite.md §1, the chunk's group field and the head of its
// message id), every peer with interest ALL and duty FORWARD. The node reads it through its binding's
// object type (waggleType). A coded group is decoded at K (Decode), so that the node pushes the
// segments it rebuilt to the mesh peers still short of K (seacast.md §4.6's push_rebuilt); Prysm's
// accept path still rebuilds the payload itself, for the import.
//
// A group's shape (its N and K), the slot that keys it and its topic are recorded by NoteGroup: at
// the source when it publishes the group, elsewhere when the group's first segment passes
// validation. Until then the group reads as MaxPlainChunks indices with K of the same, so nothing
// completes on a count the node does not know.
type PayloadType struct {
	cfg    PayloadConfig
	params seacast.TypeParams
	// recordSlots is RecordSlots at the configuration the type was made with.
	recordSlots uint64

	mu     sync.Mutex
	groups map[string]groupShape
	// slot is the slot last given to the node, once slotKnown.
	slot      uint64
	slotKnown bool

	counts DecodeCounts
}

// NewPayloadType makes the payload type for a node.
func NewPayloadType(cfg PayloadConfig) *PayloadType {
	return &PayloadType{
		cfg:         cfg,
		params:      PayloadParams(cfg.UplinkMbps),
		recordSlots: 2 * uint64(params.BeaconConfig().SlotsPerEpoch),
		groups:      map[string]groupShape{},
	}
}

// NoteGroup records a group's count and threshold, the topic its segments travel on, and the node's
// slot as the group's: at the source before it publishes the group, elsewhere when the group's first
// segment passes validation. The node's slot is the one last given to the node (Advance), and the
// clock's before the first. It reports whether the group was new. A group whose record still stands,
// expired or not, is not new.
func (t *PayloadType) NoteGroup(root, topic string, n, k int) bool {
	_, isNew := t.NoteGroupSlot(root, topic, n, k)
	return isNew
}

// NoteGroupSlot is NoteGroup that also returns the group's slot, read under the same lock: the slot the
// new group was keyed by, or the one its standing record holds.
func (t *PayloadType) NoteGroupSlot(root, topic string, n, k int) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[root]; ok {
		return g.slot, false
	}
	slot := t.slot
	if !t.slotKnown {
		slot = t.cfg.CurrentSlot()
	}
	t.groups[root] = groupShape{n: n, k: k, slot: slot, topic: topic}
	return slot, true
}

// MarkSent records that our own publish of root's group put a chunk out, while its record stands.
func (t *PayloadType) MarkSent(root string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[root]; ok {
		g.sent = true
		t.groups[root] = g
	}
}

// Sent says whether our own publish of root's group put a chunk out (MarkSent).
func (t *PayloadType) Sent(root string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.groups[root].sent
}

// RecordSlots is how long the type keeps a group's record after the group's slot: two epochs of the
// configuration the type was made with (64 slots at 32 an epoch), the span of the node's seen cache,
// longer than any copy of the group is offered or relayed. While the record stands, a late segment,
// offer or ask of the group finds its slot, and the node drops it as expired; after it, the group
// could be taken up again as new.
func (t *PayloadType) RecordSlots() uint64 { return t.recordSlots }

// Advance takes the slot the service gave the node. A group noted from now on is keyed by it, so the
// type and the node read one clock. A group's record goes RecordSlots slots after its slot. A lower
// slot than the last is ignored, as the node ignores it.
func (t *PayloadType) Advance(slot uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.slotKnown && slot < t.slot {
		return
	}
	t.slot, t.slotKnown = slot, true
	for root, g := range t.groups {
		switch {
		case g.slot+t.recordSlots <= slot:
			delete(t.groups, root)
		case g.held != nil && g.slot+liveWindow <= slot:
			// The node expires the group at this slot, and decodes it no more.
			g.held = nil
			t.groups[root] = g
		}
	}
}

func (t *PayloadType) Params() seacast.TypeParams { return t.params }

func (t *PayloadType) IndexCount(root string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[root]; ok {
		return g.n
	}
	return MaxPlainChunks
}

func (t *PayloadType) Threshold(root string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[root]; ok {
		return g.k
	}
	return MaxPlainChunks
}

// SlotOf is the node's slot when it first saw the group (NoteGroup), not the slot its chunks name: the
// node's live window runs on the node's own clock, and the record keeps it for RecordSlots slots.
func (t *PayloadType) SlotOf(root string) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	g, ok := t.groups[root]
	return g.slot, ok
}

// TopicOf is the topic the group's segments travel on: the one recorded for it; for a group not yet
// recorded, the segment topic at the current digest, and none while the node doesn't know it.
func (t *PayloadType) TopicOf(root string) (string, bool) {
	if len(root) != 32 {
		return "", false
	}
	t.mu.Lock()
	g, ok := t.groups[root]
	t.mu.Unlock()
	if ok && g.topic != "" {
		return g.topic, true
	}
	topic := t.cfg.CurrentTopic()
	return topic, topic != ""
}

func sameDescriptor(a, b *segments.Descriptor) bool {
	return a.Version == b.Version && a.HashID == b.HashID && a.Encoding == b.Encoding && a.Count == b.Count &&
		a.SegmentSize == b.SegmentSize && a.TotalLength == b.TotalLength && bytes.Equal(a.Root, b.Root)
}
