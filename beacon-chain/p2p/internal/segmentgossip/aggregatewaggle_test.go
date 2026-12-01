package segmentgossip_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestWaggleAggregateWire(t *testing.T) {
	v := loadAggregateVectors(t)
	frames := vectorFrames(t, v)
	claim := unhex(t, v.Claim)
	frame := frames[1]
	seg, _, err := segments.UnmarshalAttached(frame)
	require.NoError(t, err)
	c, err := segmentgossip.ChunkOfAggregateSegment(seg)
	require.NoError(t, err)
	id := append([]byte{3}, unhex(t, v.GroupKey)...)
	id = append(id, 0, 0)
	require.DeepEqual(t, id, []byte(c.Group))
	require.DeepEqual(t, frame, c.Data)

	newType := func() *segmentgossip.AggregateType {
		return segmentgossip.NewAggregateType(segmentgossip.AggregateConfig{Rule: segmentgossip.AggregateRuleForwardAll})
	}
	src := newType()
	require.Equal(t, true, src.Open(string(seg.Group), v.Topic, claim, v.N, v.K, ""))
	writer := segmentgossip.WaggleAggregateTypeOf(src, nil)
	attachment, pieces, ok := writer.Write("receiver", c)
	require.Equal(t, true, ok)
	require.DeepEqual(t, claim, attachment)
	decoded, err := snappy.Decode(nil, pieces)
	require.NoError(t, err)
	require.DeepEqual(t, frame, decoded)

	plain, plainPieces, ok := writer.Write("receiver", c)
	require.Equal(t, true, ok)
	require.Equal(t, 0, len(plain))
	require.DeepEqual(t, pieces, plainPieces)
	attachment, _, ok = writer.Write("other receiver", c)
	require.Equal(t, true, ok)
	require.DeepEqual(t, claim, attachment)
	writer.Told(c.Group, "already has it")
	attachment, _, ok = writer.Write("already has it", c)
	require.Equal(t, true, ok)
	require.Equal(t, 0, len(attachment))
	require.Equal(t, int64(1), src.Compressions())

	// A new link to a peer: the claim written on an earlier link may not have reached it, so the
	// next chunk written to it carries the claim again. Another peer is still told.
	writer.Linked("receiver")
	attachment, _, ok = writer.Write("receiver", c)
	require.Equal(t, true, ok)
	require.DeepEqual(t, claim, attachment)
	attachment, _, ok = writer.Write("other receiver", c)
	require.Equal(t, true, ok)
	require.Equal(t, 0, len(attachment))

	dst := newType()
	calls := 0
	verdict := segmentgossip.ChunkIgnore
	reader := segmentgossip.WaggleAggregateTypeOf(dst, func(from peer.ID, msg []byte) segmentgossip.ChunkVerdict {
		require.Equal(t, peer.ID("sender"), from)
		data, err := snappy.Decode(nil, msg)
		require.NoError(t, err)
		require.DeepEqual(t, segmentgossip.Attach(claim, frame), data)
		calls++
		return verdict
	})
	_, ok, err = reader.Read("sender", c.Group, nil, pieces)
	require.NoError(t, err, "a claimless chunk of an unknown group is dropped without fault")
	require.Equal(t, false, ok)
	received, ok, err := reader.Read("sender", c.Group, claim, pieces)
	require.NoError(t, err)
	require.Equal(t, true, ok)
	require.Equal(t, c.Group, received.Group)
	require.Equal(t, uint32(1), received.Index)
	require.DeepEqual(t, c.Data, received.Data)

	require.Equal(t, seacast.VerdictIgnore, reader.Verify(received))
	require.Equal(t, 1, calls)
	verdict = segmentgossip.ChunkReject
	require.Equal(t, seacast.VerdictReject, reader.Verify(received))
	verdict = segmentgossip.ChunkAccept
	require.Equal(t, seacast.VerdictAccept, reader.Verify(received))

	claimless, ok, err := reader.Read("sender", c.Group, nil, pieces)
	require.NoError(t, err)
	require.Equal(t, true, ok, "an earlier copy can supply the claim while validation is pending")
	require.Equal(t, true, dst.Open(string(seg.Group), v.Topic, nil, v.N, v.K, "sender"))
	require.DeepEqual(t, claim, dst.ClaimOf(string(seg.Group)))
	hash := sha256.Sum256(frame)
	wantChunkID := append(binary.LittleEndian.AppendUint32(bytes.Clone(id), 1), hash[:20]...)
	for _, chunk := range []seacast.Chunk{c, received, claimless} {
		got, err := reader.ChunkID(chunk)
		require.NoError(t, err)
		require.Equal(t, string(wantChunkID), got)
	}

	dst.Advance(1, dst.Ending(1))
	_, ok, err = reader.Read("sender", c.Group, claim, pieces)
	require.NoError(t, err)
	require.Equal(t, false, ok, "the group has expired")
	require.Equal(t, false, reader.Offerable(c.Group))

	t.Run("invalid wire form", func(t *testing.T) {
		for _, g := range []seacast.GroupID{
			seacast.NewGroupID(3, [32]byte{1}, 0),
			seacast.NewGroupID(3, c.Group.Key(), 1),
		} {
			_, ok, err := reader.Read("sender", g, claim, pieces)
			require.ErrorIs(t, err, wire.ErrViolation)
			require.Equal(t, false, ok)
		}
		_, ok, err := reader.Read("sender", c.Group, claim, []byte{0xff})
		require.ErrorIs(t, err, wire.ErrViolation)
		require.Equal(t, false, ok)
	})
}
