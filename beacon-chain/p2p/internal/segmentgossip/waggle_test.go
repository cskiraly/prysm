package segmentgossip_test

import (
	"bytes"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/golang/snappy"
)

// TestChunkOfSegment: the Waggle node's chunk of a segment is the one whose encoding carries the
// segment's SSZ (TestCoreEncodingIsTheSegment's mapping), and SegmentOfChunk gives the segment back.
// A chunk of another type is not a segment.
func TestChunkOfSegment(t *testing.T) {
	seg := testSegment()
	ssz, err := seg.MarshalSSZ()
	require.NoError(t, err)
	c, err := segmentgossip.ChunkOfSegment(seg)
	require.NoError(t, err)
	enc, err := wire.Encode(c)
	require.NoError(t, err)
	require.Equal(t, byte(0x06), enc[0])
	body, err := snappy.Decode(nil, enc[1:])
	require.NoError(t, err)
	require.Equal(t, true, bytes.Equal(body, ssz), "the chunk's encoding is not the segment's SSZ")

	back, err := segmentgossip.SegmentOfChunk(c)
	require.NoError(t, err)
	got, err := back.MarshalSSZ()
	require.NoError(t, err)
	require.Equal(t, true, bytes.Equal(got, ssz), "the chunk does not give the segment back")

	other := c
	other.Group = seacast.NewGroupID(seacast.TypeColumn, c.Group.Key(), 0)
	_, err = segmentgossip.SegmentOfChunk(other)
	require.NotNil(t, err)
	_, err = segmentgossip.ChunkOfSegment(&ethpb.ExecutionPayloadSegment{})
	require.NotNil(t, err)
}

// TestWaggleTypeVerify: level 1 is the accept path's verdict. An ignored chunk is deferred, and the
// node's second ask for the same chunk at its deferral is answered without the accept path; a later
// copy runs it again. A chunk that is not a payload segment is rejected without it.
func TestWaggleTypeVerify(t *testing.T) {
	typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
		CurrentSlot: func() uint64 { return 1 }, UplinkMbps: 50,
	})
	verdict, calls := segmentgossip.ChunkIgnore, 0
	x := segmentgossip.WaggleTypeOf(typ, func(*ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
		calls++
		return verdict
	})
	c, err := segmentgossip.ChunkOfSegment(testSegment())
	require.NoError(t, err)

	require.Equal(t, seacast.VerdictDefer, x.Verify(c))
	require.Equal(t, 1, calls)
	require.Equal(t, seacast.VerdictDefer, x.Verify(c), "the deferral's ask")
	require.Equal(t, 1, calls, "the deferral's ask ran the accept path")
	require.Equal(t, seacast.VerdictDefer, x.Verify(c), "a later copy")
	require.Equal(t, 2, calls, "a later copy did not run the accept path")

	verdict = segmentgossip.ChunkAccept
	c2 := c
	c2.Data = append([]byte(nil), c.Data...) // another copy of the same chunk
	require.Equal(t, seacast.VerdictAccept, x.Verify(c2))
	verdict = segmentgossip.ChunkReject
	require.Equal(t, seacast.VerdictReject, x.Verify(c2))
	require.Equal(t, 4, calls)

	bad := c
	bad.Header = bad.Header[:10]
	require.Equal(t, seacast.VerdictReject, x.Verify(bad))
	require.Equal(t, 4, calls, "a malformed chunk ran the accept path")
	require.Equal(t, true, x.Authenticable(c.Group))
}
