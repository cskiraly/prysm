package segmentgossip_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"google.golang.org/protobuf/proto"
)

const decodeTopic = "/eth2/aaaaaaaa/execution_payload_segment/ssz_snappy"

// decodeGroup is a group as its source cuts it: coded with as many parity segments as data segments
// when coded is set, plain otherwise.
type decodeGroup struct {
	segs []*ethpb.ExecutionPayloadSegment
	g    seacast.GroupID
	root string
	n, k int
}

func newDecodeGroup(t testing.TB, size int, coded bool) *decodeGroup {
	t.Helper()
	return newDecodeGroupOf(t, size, segments.Layout{SegmentSize: 4096}, coded)
}

// newDecodeGroupOf is newDecodeGroup with l's segment size and encoding.
func newDecodeGroupOf(t testing.TB, size int, l segments.Layout, coded bool) *decodeGroup {
	t.Helper()
	msg := make([]byte, size)
	rng := rand.New(rand.NewPCG(uint64(size), 1))
	for i := range msg {
		msg[i] = byte(rng.Uint32())
	}
	h, err := segments.HasherByID(segments.HashSHA256)
	require.NoError(t, err)
	l.Hasher = h
	if coded {
		l.Parity = (size + l.SegmentSize - 1) / l.SegmentSize
	}
	cut, err := segments.Build(msg, l)
	require.NoError(t, err)
	require.NoError(t, segments.WithContext(cut, h, 7, bytes.Repeat([]byte{0xbe}, 32)))
	d := &decodeGroup{n: len(cut), k: int(cut[0].Descriptor.Required()), root: string(cut[0].Group)}
	for _, s := range cut {
		pb, err := s.ToProto()
		require.NoError(t, err)
		d.segs = append(d.segs, pb)
	}
	c, err := segmentgossip.ChunkOfSegment(d.segs[0])
	require.NoError(t, err)
	d.g = c.Group
	return d
}

// node is the payload type and the object type a node reads over it, with a level 1 that accepts every
// segment and notes its group, as the accept path does (SegmentGroupSeen).
func (d *decodeGroup) node() (*segmentgossip.PayloadType, seacast.ObjectType) {
	typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
		CurrentTopic: func() string { return decodeTopic },
		CurrentSlot:  func() uint64 { return 7 },
		UplinkMbps:   100,
	})
	return typ, segmentgossip.WaggleTypeOf(typ, func(seg *ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
		typ.NoteGroup(string(seg.Group), decodeTopic, d.n, d.k)
		return segmentgossip.ChunkAccept
	})
}

// receive has x pass level 1 on the segments at idx, in that order.
func (d *decodeGroup) receive(t testing.TB, x seacast.ObjectType, idx []int) []uint32 {
	t.Helper()
	held := make([]uint32, 0, len(idx))
	for _, i := range idx {
		c, err := segmentgossip.ChunkOfSegment(d.segs[i])
		require.NoError(t, err)
		require.Equal(t, seacast.VerdictAccept, x.Verify(c))
		held = append(held, uint32(i)) // lint:ignore uintcast -- an index below the group's count.
	}
	return held
}

func decoderOf(t testing.TB, x seacast.ObjectType) (seacast.Decoder, seacast.DecodePolicy) {
	t.Helper()
	d, ok := x.(seacast.Decoder)
	require.Equal(t, true, ok)
	p, ok := x.(seacast.DecodePolicy)
	require.Equal(t, true, ok)
	return d, p
}

// TestPayloadDecodeIsTheSource: from a random K of a coded group, the decode's chunk at every index the
// node doesn't hold is the source's, field for field, and it gives none at a held index. The node
// decodes at K, at once.
func TestPayloadDecodeIsTheSource(t *testing.T) {
	d := newDecodeGroup(t, 40*4096+123, true)
	require.Equal(t, 2*d.k, d.n)
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			typ, x := d.node()
			dec, pol := decoderOf(t, x)
			order := rand.New(rand.NewPCG(seed, 2)).Perm(d.n)
			held := d.receive(t, x, order[:d.k-1])
			require.Equal(t, false, pol.DecodeAtK(d.g), "decodes before K")
			held = append(held, d.receive(t, x, order[d.k-1:d.k])...)
			require.Equal(t, true, pol.DecodeAtK(d.g))
			_, later := pol.DecodeLater(d.g)
			require.Equal(t, false, later)

			cells, ok := dec.Decode(d.g, held)()
			require.Equal(t, true, ok)
			require.Equal(t, d.n-d.k, len(cells))
			for _, i := range held {
				_, rebuilt := cells[i]
				require.Equal(t, false, rebuilt, "held index %d rebuilt", i)
			}
			for i, c := range cells {
				want, err := segmentgossip.ChunkOfSegment(d.segs[i])
				require.NoError(t, err)
				require.Equal(t, i, c.Index)
				require.Equal(t, want.Group, c.Group)
				require.DeepEqual(t, want.Data, c.Data)
				require.DeepEqual(t, want.Proof, c.Proof)
				require.DeepEqual(t, want.Header, c.Header)
				require.DeepEqual(t, want.Context, c.Context)
				require.Equal(t, nil, c.Ref)
			}
			require.Equal(t, int64(1), typ.Counts().Decodes.Load())
		})
	}
}

// TestPayloadDecodesOnlyCodedGroups: a plain group has nothing to rebuild, so the node completes it
// without a decode, and the type keeps none of its segments.
func TestPayloadDecodesOnlyCodedGroups(t *testing.T) {
	d := newDecodeGroup(t, 10*4096, false)
	require.Equal(t, d.n, d.k)
	typ, x := d.node()
	_, pol := decoderOf(t, x)
	d.receive(t, x, rand.New(rand.NewPCG(1, 2)).Perm(d.n))
	require.Equal(t, false, pol.DecodeAtK(d.g))
	require.Equal(t, 0, typ.HeldCount(d.root))
}

// TestPayloadDecodeTakesTheSegmentsOnce: the decode takes the held segments, so a second decode of the
// group rebuilds nothing, and a segment that passes level 1 after it is not kept.
func TestPayloadDecodeTakesTheSegmentsOnce(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	typ, x := d.node()
	dec, pol := decoderOf(t, x)
	held := d.receive(t, x, rand.New(rand.NewPCG(3, 2)).Perm(d.n)[:d.k])
	cells, ok := dec.Decode(d.g, held)()
	require.Equal(t, true, ok)
	require.Equal(t, d.n-d.k, len(cells))

	for i := range d.n {
		d.receive(t, x, []int{i})
	}
	require.Equal(t, false, pol.DecodeAtK(d.g), "decodes a decoded group again")
	cells, ok = dec.Decode(d.g, held)()
	require.Equal(t, true, ok)
	require.Equal(t, 0, len(cells))
	require.Equal(t, int64(1), typ.Counts().Short.Load())
}

// TestPayloadDecodeShortRebuildsNothing: a decode with fewer than K held segments, which a node whose
// segments did not all pass level 1 here would start, rebuilds nothing and doesn't fail the group. The
// type doesn't have the node decode it at K.
func TestPayloadDecodeShortRebuildsNothing(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	typ, x := d.node()
	dec, pol := decoderOf(t, x)
	order := rand.New(rand.NewPCG(4, 2)).Perm(d.n)
	held := d.receive(t, x, order[:d.k-1])
	require.Equal(t, false, pol.DecodeAtK(d.g))
	held = append(held, uint32(order[d.k-1])) // lint:ignore uintcast -- an index below the group's count.
	cells, ok := dec.Decode(d.g, held)()
	require.Equal(t, true, ok)
	require.Equal(t, 0, len(cells))
	require.Equal(t, int64(1), typ.Counts().Short.Load())
	require.Equal(t, int64(0), typ.Counts().Failed.Load())
}

// TestPayloadDecodeRefusesAnotherCode: held segments that don't make the committed group fail the decode,
// rather than give chunks the root doesn't commit to: one held segment whose data was changed.
func TestPayloadDecodeRefusesAnotherCode(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	typ, x := d.node()
	dec, _ := decoderOf(t, x)
	order := rand.New(rand.NewPCG(5, 2)).Perm(d.n)
	bad, ok := proto.Clone(d.segs[order[0]]).(*ethpb.ExecutionPayloadSegment)
	require.Equal(t, true, ok)
	bad.Data[0] ^= 0xff
	d.segs[order[0]] = bad
	held := d.receive(t, x, order[:d.k])
	_, ok = dec.Decode(d.g, held)()
	require.Equal(t, false, ok)
	require.Equal(t, int64(1), typ.Counts().Failed.Load())
}

// TestPayloadHeldGoesWithTheWindow: the type keeps K segments of a group, however many pass level 1
// before its decode. Once the live window passes the group, the type lets them go and keeps no more,
// so the node decodes the group no more.
func TestPayloadHeldGoesWithTheWindow(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	typ, x := d.node()
	_, pol := decoderOf(t, x)
	typ.Advance(7)
	order := rand.New(rand.NewPCG(6, 2)).Perm(d.n)
	d.receive(t, x, order[:d.k-1])
	typ.Advance(8)
	d.receive(t, x, order[d.k-1:d.k+1])
	require.Equal(t, true, pol.DecodeAtK(d.g), "the window is 2 slots")
	require.Equal(t, d.k, typ.HeldCount(d.root), "keeps other than K of K+1")
	typ.Advance(9)
	require.Equal(t, false, pol.DecodeAtK(d.g))
	require.Equal(t, 0, typ.HeldCount(d.root), "keeps segments past the window")
	d.receive(t, x, order[d.k+1:])
	require.Equal(t, false, pol.DecodeAtK(d.g))
	require.Equal(t, 0, typ.HeldCount(d.root), "keeps segments that arrive past the window")
}

// BenchmarkPayloadDecode is the decode's work from K held segments of a coded group at the payload's
// layout (segmentauth.DefaultParams: 16 KiB segments, snappy, as many parity segments as data ones),
// for payloads of random bytes: what a node spends off its goroutine before it pushes what it
// rebuilt.
func BenchmarkPayloadDecode(b *testing.B) {
	for _, size := range []int{512 << 10, 1 << 20, 2 << 20} {
		b.Run(fmt.Sprintf("%d KiB", size>>10), func(b *testing.B) {
			d := newDecodeGroupOf(b, size, segments.Layout{SegmentSize: 16 << 10, Encoding: segments.EncodingSnappy}, true)
			order := rand.New(rand.NewPCG(7, 2)).Perm(d.n)[:d.k]
			b.ReportMetric(float64(d.k), "K")
			for range b.N {
				b.StopTimer()
				_, x := d.node()
				dec, _ := decoderOf(b, x)
				held := d.receive(b, x, order)
				work := dec.Decode(d.g, held)
				b.StartTimer()
				cells, ok := work()
				if !ok || len(cells) != d.n-d.k {
					b.Fatalf("the decode gave %d cells, ok %v", len(cells), ok)
				}
			}
		})
	}
}

// TestPayloadDecodeRelabelledRoot: the key and the proof bind no block root, so a relay can hand a node
// one of its first K segments under another root, which level 1 takes where the node doesn't know that
// block. The decode then rebuilds nothing and fails nothing, so the node doesn't drop the group.
func TestPayloadDecodeRelabelledRoot(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	typ, x := d.node()
	dec, _ := decoderOf(t, x)
	order := rand.New(rand.NewPCG(8, 2)).Perm(d.n)
	other, ok := proto.Clone(d.segs[order[0]]).(*ethpb.ExecutionPayloadSegment)
	require.Equal(t, true, ok)
	other.BeaconBlockRoot = bytes.Repeat([]byte{0x0e}, 32)
	d.segs[order[0]] = other
	held := d.receive(t, x, order[:d.k])
	cells, ok := dec.Decode(d.g, held)()
	require.Equal(t, true, ok, "a relabelled root fails the decode, and the node drops the group")
	require.Equal(t, 0, len(cells))
	require.Equal(t, int64(1), typ.Counts().Relabelled.Load())
	require.Equal(t, int64(0), typ.Counts().Failed.Load())
}

// TestPayloadDecodeRelabelledFaultyFails: a relabelled root doesn't spare a group whose held segments
// don't make it. With one held segment relabelled and another's data changed, every decode fails and
// none counts as relabelled; fifty nodes each decode once, since each decode reads its held segments
// in a new map order.
func TestPayloadDecodeRelabelledFaultyFails(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	order := rand.New(rand.NewPCG(9, 2)).Perm(d.n)
	other, ok := proto.Clone(d.segs[order[0]]).(*ethpb.ExecutionPayloadSegment)
	require.Equal(t, true, ok)
	other.BeaconBlockRoot = bytes.Repeat([]byte{0x0e}, 32)
	d.segs[order[0]] = other
	bad, ok := proto.Clone(d.segs[order[1]]).(*ethpb.ExecutionPayloadSegment)
	require.Equal(t, true, ok)
	bad.Data[0] ^= 0xff
	d.segs[order[1]] = bad
	for i := range 50 {
		typ, x := d.node()
		dec, _ := decoderOf(t, x)
		held := d.receive(t, x, order[:d.k])
		_, ok := dec.Decode(d.g, held)()
		require.Equal(t, false, ok, "decode %d", i)
		require.Equal(t, int64(1), typ.Counts().Failed.Load(), "decode %d", i)
		require.Equal(t, int64(0), typ.Counts().Relabelled.Load(), "decode %d", i)
	}
}
