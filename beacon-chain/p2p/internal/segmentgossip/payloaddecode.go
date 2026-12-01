package segmentgossip

import (
	"bytes"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
)

// The payload's level 2 (seacast.md §4.6's T.decode; card 10 of seacast-lite.md, "decode claim and
// repair"). At its K-th segment a node that holds K of a coded group claims all N, rebuilds the others
// and pushes them to the mesh peers still short of K (push_rebuilt), so that the segments a builder
// released to few peers, or not at all, are in the network again. The node keeps the chunks it accepts
// to itself, so the type keeps a copy of the first K segments of each coded group that pass level 1
// (NoteHeld), and the decode rebuilds the rest from them.

// liveWindow is the node's live window in slots (seacast.DefaultLimits, which the p2p service gives the
// node): at a slot this far past a group's, the node expires the group and decodes it no more, so the
// type lets its held segments go.
var liveWindow = seacast.DefaultLimits.LiveWindow

// DecodeCounts is what the payload type's decodes count.
type DecodeCounts struct {
	// Decodes counts the decodes that rebuilt a group's missing segments.
	Decodes atomic.Int64
	// Short counts the decodes that found fewer than K held segments, and so rebuilt nothing: a segment
	// the node holds that did not pass level 1 here. The node then pushes nothing for the group.
	Short atomic.Int64
	// Failed counts the decodes whose held segments do not make the group: the decode fails, and the
	// node drops the group (seacast.md §4.6's drop_group).
	Failed atomic.Int64
	// Relabelled counts the decodes whose held segments make the group but disagree on the block root,
	// which neither the group's key nor a segment's proof binds: a relay can hand the node a segment
	// under another root. The decode rebuilds nothing and fails nothing, so a relabelled segment costs
	// the node its repair push, not the group (seacast-lite.md §4.6 leaves relabelled copies open). A
	// group whose held segments don't make it fails whatever their roots.
	Relabelled atomic.Int64
}

// Counts is the type's decode counts.
func (t *PayloadType) Counts() *DecodeCounts { return &t.counts }

var (
	errDecode = errors.New("payload decode")
	// errShort is a decode with fewer than K held segments, which rebuilds nothing.
	errShort = fmt.Errorf("%w: fewer than K held segments", errDecode)
	// errRelabelled is a decode whose held segments disagree on the block root, which rebuilds nothing.
	errRelabelled = fmt.Errorf("%w: held segments disagree on the block root", errDecode)
)

// NoteHeld keeps a segment that passed level 1, for the decode of its group: the first K of a coded
// group the type knows (NoteGroup), until the group's decode takes them or the live window passes the
// group. A segment of a plain group, which the node never decodes, isn't kept. The type writes nothing
// to the segment, and nor may the caller.
func (t *PayloadType) NoteHeld(seg *ethpb.ExecutionPayloadSegment) {
	if seg == nil || len(seg.Group) != 32 {
		return
	}
	root := string(seg.Group)
	t.mu.Lock()
	defer t.mu.Unlock()
	g, ok := t.groups[root]
	if !ok || g.n <= g.k || g.decoded || int(seg.Index) >= g.n || len(g.held) >= g.k {
		return
	}
	if t.slotKnown && g.slot+liveWindow <= t.slot {
		return
	}
	if _, dup := g.held[seg.Index]; dup {
		return
	}
	if g.held == nil {
		g.held = make(map[uint32]*ethpb.ExecutionPayloadSegment, g.k)
		t.groups[root] = g
	}
	g.held[seg.Index] = seg
}

// DecodeAtK is §6.3's DECODE_AT_K for the payload ("everyone, at once", seacast.md §6.1): a coded group
// decodes at K, once the type holds K of its segments. A plain group has nothing to rebuild. A group
// whose K segments the type doesn't hold completes without a decode, and its node claims only what it
// received.
func (t *PayloadType) DecodeAtK(root string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	g, ok := t.groups[root]
	return ok && g.n > g.k && !g.decoded && len(g.held) >= g.k
}

// Decode is the payload's decode (seacast.md §4.6's T.decode). On the node's goroutine it takes the
// group's held segments. Off it, it recovers the committed bytes from them, cuts them again as the
// publisher cut them, gives the cut the held segments' slot, block root and group key, checks that the
// cut is the group's, and returns the segments at the indices the node does not hold, as the node's
// chunks. So each rebuilt chunk is byte for byte the source's. Held segments that don't make the group
// fail the decode. A decode with fewer than K held segments (Short), or with held segments that
// disagree on the block root (Relabelled), rebuilds nothing and fails nothing.
func (t *PayloadType) Decode(root string, held []uint32) func() (map[uint32]seacast.Chunk, bool) {
	var segs map[uint32]*ethpb.ExecutionPayloadSegment
	t.mu.Lock()
	if g, ok := t.groups[root]; ok {
		segs, g.held, g.decoded = g.held, nil, true
		t.groups[root] = g
	}
	t.mu.Unlock()
	have := make(map[uint32]bool, len(held))
	for _, i := range held {
		have[i] = true
	}
	return func() (map[uint32]seacast.Chunk, bool) {
		out, err := rebuildMissing(root, segs, have)
		switch {
		case errors.Is(err, errShort):
			t.counts.Short.Add(1)
			return map[uint32]seacast.Chunk{}, true
		case errors.Is(err, errRelabelled):
			t.counts.Relabelled.Add(1)
			return map[uint32]seacast.Chunk{}, true
		case err != nil:
			t.counts.Failed.Add(1)
			return nil, false
		}
		t.counts.Decodes.Add(1)
		return out, true
	}
}

// rebuildMissing is Decode's work: the segments of the coded group whose key is group at the indices
// not in have, from the held segments segs, as the node's chunks.
func rebuildMissing(group string, segs map[uint32]*ethpb.ExecutionPayloadSegment, have map[uint32]bool) (map[uint32]seacast.Chunk, error) {
	var first *segments.SegmentMessage
	var d *segments.Descriptor
	var h segments.Hasher
	var data [][]byte
	held, relabelled := 0, false
	for i, pb := range segs {
		m, mh, err := segments.FromProto(pb)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		if string(m.Group) != group {
			return nil, fmt.Errorf("%w: a held segment of another group", errDecode)
		}
		if first == nil {
			first, d, h = m, m.Descriptor, mh
			data = make([][]byte, d.Count)
		} else if !sameDescriptor(d, m.Descriptor) {
			return nil, fmt.Errorf("%w: held segments disagree on the descriptor", errDecode)
		} else if m.Slot != first.Slot {
			// The key binds the slot, so held segments of one group name one slot.
			return nil, fmt.Errorf("%w: held segments disagree on the slot", errDecode)
		} else if !bytes.Equal(m.BeaconBlockRoot, first.BeaconBlockRoot) {
			// The block root is not bound, so a relay can relabel a segment, and the held segments
			// cannot all be rebuilt as the source's. Every other check still runs, so the answer
			// doesn't depend on the order the held segments are read in.
			relabelled = true
		}
		if m.Index != i || int(i) >= len(data) {
			return nil, fmt.Errorf("%w: segment %d held under index %d", errDecode, m.Index, i)
		}
		data[i] = m.Data
		held++
	}
	if first == nil || d.Version != segments.VersionCoded {
		return nil, errShort
	}
	k := int(d.Required()) // lint:ignore uintcast -- bounded by MaxSegments.
	if held < k {
		return nil, errShort
	}
	committed, err := segments.RecoverAndVerify(d, h, data)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errDecode, err)
	}
	cut, err := segments.Build(committed, segments.Layout{
		SegmentSize: int(d.SegmentSize),
		Hasher:      h,
		Encoding:    d.Encoding,
		Parity:      len(data) - k,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errDecode, err)
	}
	if len(cut) != len(data) || !sameDescriptor(d, cut[0].Descriptor) {
		return nil, fmt.Errorf("%w: the rebuilt group is not the committed one", errDecode)
	}
	if relabelled {
		// The held segments make the group, under more than one block root: rebuild nothing rather
		// than choose one.
		return nil, errRelabelled
	}
	if err := segments.WithContext(cut, h, first.Slot, first.BeaconBlockRoot); err != nil {
		return nil, fmt.Errorf("%w: %w", errDecode, err)
	}
	if string(cut[0].Group) != group {
		return nil, fmt.Errorf("%w: the rebuilt group's key is not the group's", errDecode)
	}
	out := make(map[uint32]seacast.Chunk, len(cut)-len(have))
	for i, seg := range cut {
		idx := uint32(i) // lint:ignore uintcast -- an index below the group's count.
		if have[idx] {
			continue
		}
		pb, err := seg.ToProto()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		c, err := ChunkOfSegment(pb)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		out[idx] = c
	}
	return out, nil
}
