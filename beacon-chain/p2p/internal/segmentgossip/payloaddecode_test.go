package segmentgossip_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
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
// when coded is set, plain otherwise. committed is the bytes its root commits to.
type decodeGroup struct {
	segs      []*ethpb.ExecutionPayloadSegment
	g         seacast.GroupID
	root      string
	n, k      int
	committed []byte
	encoding  segments.Encoding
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
	d := &decodeGroup{
		n: len(cut), k: int(cut[0].Descriptor.Required()), root: string(cut[0].Group),
		committed: msg, encoding: l.Encoding,
	}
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

// receive has x pass level 1 on the segments at idx, in that order, and returns them as the node holds
// them: in index order.
func (d *decodeGroup) receive(t testing.TB, x seacast.ObjectType, idx []int) []seacast.IndexedChunk {
	t.Helper()
	held := make([]seacast.IndexedChunk, 0, len(idx))
	for _, i := range idx {
		c, err := segmentgossip.ChunkOfSegment(d.segs[i])
		require.NoError(t, err)
		require.Equal(t, seacast.VerdictAccept, x.Verify(c))
		held = append(held, seacast.IndexedChunk{Index: c.Index, Chunk: c})
	}
	slices.SortFunc(held, func(a, b seacast.IndexedChunk) int { return int(a.Index) - int(b.Index) })
	return held
}

// payloadOf is the decoded payload a result hands the node's host.
func payloadOf(t testing.TB, res seacast.DecodeResult) *segmentgossip.DecodedPayload {
	t.Helper()
	p, ok := res.Payload.(*segmentgossip.DecodedPayload)
	require.Equal(t, true, ok, "the result's payload is %T", res.Payload)
	return p
}

// requirePayload checks that p is d's: its key, its slot, its encoding and the bytes its root commits to.
func (d *decodeGroup) requirePayload(t testing.TB, p *segmentgossip.DecodedPayload) {
	t.Helper()
	require.Equal(t, d.root, string(p.Group[:]))
	require.Equal(t, uint64(7), p.Slot)
	require.Equal(t, d.encoding, p.Encoding)
	require.DeepEqual(t, d.committed, p.Committed)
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
// node doesn't hold is the source's, field for field, and it gives none at a held index. It hands over
// the bytes the group's root commits to. The node decodes a coded group at K, at once, once it knows the
// group.
func TestPayloadDecodeIsTheSource(t *testing.T) {
	d := newDecodeGroup(t, 40*4096+123, true)
	require.Equal(t, 2*d.k, d.n)
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			typ, x := d.node()
			dec, pol := decoderOf(t, x)
			require.Equal(t, false, pol.DecodeAtK(d.g), "decodes a group it doesn't know")
			order := rand.New(rand.NewPCG(seed, 2)).Perm(d.n)
			held := d.receive(t, x, order[:d.k])
			require.Equal(t, true, pol.DecodeAtK(d.g))
			_, later := pol.DecodeLater(d.g)
			require.Equal(t, false, later)

			res := dec.Decode(d.g, held)()
			require.Equal(t, seacast.DecodeDone, res.Status)
			d.requirePayload(t, payloadOf(t, res))
			require.Equal(t, d.n-d.k, len(res.Cells))
			have := map[uint32]bool{}
			for _, x := range held {
				have[x.Index] = true
			}
			for _, x := range res.Cells {
				require.Equal(t, false, have[x.Index], "held index %d rebuilt", x.Index)
				c := x.Chunk
				want, err := segmentgossip.ChunkOfSegment(d.segs[x.Index])
				require.NoError(t, err)
				require.Equal(t, x.Index, c.Index)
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
// without a decode.
func TestPayloadDecodesOnlyCodedGroups(t *testing.T) {
	d := newDecodeGroup(t, 10*4096, false)
	require.Equal(t, d.n, d.k)
	_, x := d.node()
	_, pol := decoderOf(t, x)
	d.receive(t, x, rand.New(rand.NewPCG(1, 2)).Perm(d.n))
	require.Equal(t, false, pol.DecodeAtK(d.g))
}

// TestPayloadDecodeShortFails: fewer than K held segments don't make the group, so the decode fails
// rather than complete the group with nothing to hand over. The node starts no such decode.
func TestPayloadDecodeShortFails(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	typ, x := d.node()
	dec, _ := decoderOf(t, x)
	held := d.receive(t, x, rand.New(rand.NewPCG(4, 2)).Perm(d.n)[:d.k-1])
	res := dec.Decode(d.g, held)()
	require.Equal(t, seacast.DecodeFailed, res.Status)
	require.Equal(t, 0, len(res.Cells))
	require.Equal(t, nil, res.Payload)
	require.Equal(t, int64(1), typ.Counts().Failed.Load())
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
	res := dec.Decode(d.g, held)()
	require.Equal(t, seacast.DecodeFailed, res.Status)
	require.Equal(t, nil, res.Payload)
	require.Equal(t, int64(1), typ.Counts().Failed.Load())
}

// TestPayloadDecodeRefusesMisplacedChunks: a held chunk at an index other than its own, or two at one
// index, fail the decode.
func TestPayloadDecodeRefusesMisplacedChunks(t *testing.T) {
	d := newDecodeGroup(t, 12*4096, true)
	for name, misplace := range map[string]func([]seacast.IndexedChunk){
		"another index":   func(h []seacast.IndexedChunk) { h[0].Index = uint32(d.n - 1) }, // lint:ignore uintcast -- a small count.
		"one index twice": func(h []seacast.IndexedChunk) { h[1] = h[0] },
	} {
		t.Run(name, func(t *testing.T) {
			typ, x := d.node()
			dec, _ := decoderOf(t, x)
			held := d.receive(t, x, rand.New(rand.NewPCG(10, 2)).Perm(d.n)[:d.k+1])
			misplace(held)
			res := dec.Decode(d.g, held)()
			require.Equal(t, seacast.DecodeFailed, res.Status)
			require.Equal(t, int64(1), typ.Counts().Failed.Load())
		})
	}
}

// BenchmarkPayloadDecode is the decode's work from K held segments of a coded group at the payload's
// layout (segmentauth.DefaultParams: 16 KiB segments, snappy, as many parity segments as data ones),
// for payloads of random bytes: what a node spends off its goroutine before it announces, or pushes,
// what it rebuilt.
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
				res := work()
				if res.Status != seacast.DecodeDone || len(res.Cells) != d.n-d.k {
					b.Fatalf("the decode gave %d cells, status %d", len(res.Cells), res.Status)
				}
			}
		})
	}
}

// TestPayloadDecodeRelabelledRoot: the key and the proof bind no block root, so a relay can hand a node
// one of its first K segments under another root, which level 1 takes where the node doesn't know that
// block. The decode then rebuilds nothing and fails nothing, so the node doesn't drop the group, and it
// hands over the committed bytes.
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
	res := dec.Decode(d.g, held)()
	require.Equal(t, seacast.DecodeDone, res.Status, "a relabelled root fails the decode, and the node drops the group")
	require.Equal(t, 0, len(res.Cells))
	d.requirePayload(t, payloadOf(t, res))
	require.Equal(t, int64(1), typ.Counts().Relabelled.Load())
	require.Equal(t, int64(0), typ.Counts().Failed.Load())
}

// TestPayloadDecodeRelabelledFaultyFails: a relabelled root doesn't spare a group whose held segments
// don't make it. With one held segment relabelled and another's data changed, every decode fails and
// none counts as relabelled, whatever order the held chunks are read in: fifty decodes, each of the
// held chunks in a new order.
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
	for i := range uint64(50) {
		typ, x := d.node()
		dec, _ := decoderOf(t, x)
		held := d.receive(t, x, order[:d.k])
		rand.New(rand.NewPCG(i, 3)).Shuffle(len(held), func(a, b int) { held[a], held[b] = held[b], held[a] })
		res := dec.Decode(d.g, held)()
		require.Equal(t, seacast.DecodeFailed, res.Status, "decode %d", i)
		require.Equal(t, int64(1), typ.Counts().Failed.Load(), "decode %d", i)
		require.Equal(t, int64(0), typ.Counts().Relabelled.Load(), "decode %d", i)
	}
}
