package segmentgossip

import (
	"bytes"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/OffchainLabs/prysm/v7/container/segments"
	seacast "github.com/cskiraly/seacast-go"
)

// The payload's level 2 (seacast.md §4.6's T.decode; card 10 of seacast-lite.md, "decode claim and
// repair"). At its K-th segment a node that holds K of a coded group claims all N and decodes the group
// from the chunks it holds. The decode recovers the bytes the group's root commits to and rebuilds the
// other segments. The node holds and announces those, and with RepairPush also pushes them to the mesh
// peers still short of K (push_rebuilt), so that the segments a builder released to few peers, or not
// at all, are in the network again, and hands the recovered bytes to its host (seacast.EventDecoded,
// with a DecodedPayload).

// DecodedPayload is what a coded group's decode hands the node's host (seacast.EventDecoded's Payload):
// the bytes the group's root commits to, with the group's key, the slot the key binds and the
// descriptor's encoding, which says how to read the bytes.
type DecodedPayload struct {
	Group     [32]byte
	Slot      uint64
	Encoding  segments.Encoding
	Committed []byte
}

// DecodeCounts is what the payload type's decodes count.
type DecodeCounts struct {
	// Decodes counts the decodes that rebuilt a group's missing segments.
	Decodes atomic.Int64
	// Failed counts the decodes whose held segments do not make the group: the decode fails, and the
	// node drops the group (seacast.md §4.6's drop_group).
	Failed atomic.Int64
	// Relabelled counts the decodes whose held segments make the group but disagree on the block root,
	// which neither the group's key nor a segment's proof binds: a relay can hand the node a segment
	// under another root. The decode rebuilds nothing and fails nothing, so a relabelled segment costs
	// the node its repair push, not the group (seacast-lite.md §4.6 leaves relabelled copies open). It
	// still hands over the recovered bytes. A group whose held segments don't make it fails whatever
	// their roots.
	Relabelled atomic.Int64
}

// Counts is the type's decode counts.
func (t *PayloadType) Counts() *DecodeCounts { return &t.counts }

var (
	errDecode = errors.New("payload decode")
	// errRelabelled is a decode whose held segments disagree on the block root, which rebuilds nothing.
	errRelabelled = fmt.Errorf("%w: held segments disagree on the block root", errDecode)
)

// DecodeAtK is §6.3's DECODE_AT_K for the payload ("everyone, at once", seacast.md §6.1): a coded group
// decodes at K. A plain group has nothing to rebuild, and a group the type doesn't know yet (NoteGroup)
// doesn't complete.
func (t *PayloadType) DecodeAtK(root string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	g, ok := t.groups[root]
	return ok && g.n > g.k
}

// Decode is the payload's decode (seacast.md §4.6's T.decode), from the chunks the node holds, in index
// order. Off the node's goroutine, it recovers the committed bytes from them, cuts them again as the
// publisher cut them, gives the cut the held segments' slot, block root and group key, checks that the
// cut is the group's, and returns the segments at the indices the node does not hold, as the node's
// chunks, with the recovered bytes (DecodedPayload). So each rebuilt chunk is byte for byte the
// source's. Held segments that don't make the group, or fewer than K of them, fail the decode.
// Held segments that make the group but disagree on the block root (Relabelled) rebuild nothing and
// fail nothing: the result has the recovered bytes and no chunks.
func (t *PayloadType) Decode(root string, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	return func() seacast.DecodeResult {
		p, cells, err := rebuildMissing(root, held)
		switch {
		case errors.Is(err, errRelabelled):
			t.counts.Relabelled.Add(1)
			return seacast.DecodeResult{Status: seacast.DecodeDone, Payload: p}
		case err != nil:
			t.counts.Failed.Add(1)
			return seacast.DecodeResult{Status: seacast.DecodeFailed}
		}
		t.counts.Decodes.Add(1)
		return seacast.DecodeResult{Status: seacast.DecodeDone, Cells: cells, Payload: p}
	}
}

// rebuildMissing is Decode's work: the bytes that the coded group whose key is group commits to, and its
// segments at the indices not in held, as the node's chunks, from the held chunks. With errRelabelled it
// gives the bytes and no chunks.
func rebuildMissing(group string, held []seacast.IndexedChunk) (*DecodedPayload, []seacast.IndexedChunk, error) {
	var first *segments.SegmentMessage
	var d *segments.Descriptor
	var h segments.Hasher
	var data [][]byte
	n, relabelled := 0, false
	for _, x := range held {
		pb, err := SegmentOfChunk(x.Chunk)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		m, mh, err := segments.FromProto(pb)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		if string(m.Group) != group {
			return nil, nil, fmt.Errorf("%w: a held segment of another group", errDecode)
		}
		if first == nil {
			first, d, h = m, m.Descriptor, mh
			data = make([][]byte, d.Count)
		} else if !sameDescriptor(d, m.Descriptor) {
			return nil, nil, fmt.Errorf("%w: held segments disagree on the descriptor", errDecode)
		} else if m.Slot != first.Slot {
			// The key binds the slot, so held segments of one group name one slot.
			return nil, nil, fmt.Errorf("%w: held segments disagree on the slot", errDecode)
		} else if !bytes.Equal(m.BeaconBlockRoot, first.BeaconBlockRoot) {
			// The block root is not bound, so a relay can relabel a segment, and the held segments
			// cannot all be rebuilt as the source's. Every other check still runs, so the answer
			// doesn't depend on the order the held segments are read in.
			relabelled = true
		}
		if m.Index != x.Index || int(m.Index) >= len(data) || data[m.Index] != nil {
			return nil, nil, fmt.Errorf("%w: segment %d held under index %d", errDecode, m.Index, x.Index)
		}
		data[m.Index] = m.Data
		n++
	}
	if first == nil || d.Version != segments.VersionCoded {
		return nil, nil, fmt.Errorf("%w: no coded group held", errDecode)
	}
	k := int(d.Required()) // lint:ignore uintcast -- bounded by MaxSegments.
	if n < k {
		return nil, nil, fmt.Errorf("%w: %d held segments of %d", errDecode, n, k)
	}
	committed, err := segments.RecoverAndVerify(d, h, data)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
	}
	cut, err := segments.Build(committed, segments.Layout{
		SegmentSize: int(d.SegmentSize),
		Hasher:      h,
		Encoding:    d.Encoding,
		Parity:      len(data) - k,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
	}
	if len(cut) != len(data) || !sameDescriptor(d, cut[0].Descriptor) {
		return nil, nil, fmt.Errorf("%w: the rebuilt group is not the committed one", errDecode)
	}
	p := &DecodedPayload{Slot: first.Slot, Encoding: d.Encoding, Committed: committed}
	copy(p.Group[:], group)
	if relabelled {
		// The held segments make the group, under more than one block root: rebuild nothing rather
		// than choose one.
		return p, nil, errRelabelled
	}
	if err := segments.WithContext(cut, h, first.Slot, first.BeaconBlockRoot); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
	}
	if string(cut[0].Group) != group {
		return nil, nil, fmt.Errorf("%w: the rebuilt group's key is not the group's", errDecode)
	}
	cells := make([]seacast.IndexedChunk, 0, len(cut)-n)
	for i, seg := range cut {
		if data[i] != nil {
			continue
		}
		pb, err := seg.ToProto()
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		c, err := ChunkOfSegment(pb)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", errDecode, err)
		}
		cells = append(cells, seacast.IndexedChunk{Index: c.Index, Chunk: c})
	}
	return p, cells, nil
}
