package sync

import (
	"bytes"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p"
	p2ptest "github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/testing"
	mockSync "github.com/OffchainLabs/prysm/v7/beacon-chain/sync/initial-sync/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/verification/segmentauth"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	enginev1 "github.com/OffchainLabs/prysm/v7/proto/engine/v1"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/pkg/errors"
)

// decodedPayloadOf is the payload a node's decode of msgs' group hands over: the group's key, the slot
// the key binds, the encoding and the bytes the group's root commits to, recovered from every segment.
func decodedPayloadOf(t *testing.T, msgs []*segments.SegmentMessage) p2p.DecodedSegmentGroup {
	t.Helper()
	d := msgs[0].Descriptor
	h, err := segments.HasherByID(d.HashID)
	require.NoError(t, err)
	data := make([][]byte, len(msgs))
	for _, m := range msgs {
		data[m.Index] = m.Data
	}
	var committed []byte
	if d.Version == segments.VersionCoded {
		committed, err = segments.RecoverAndVerify(d, h, data)
	} else {
		committed, err = segments.Join(d, h, data)
	}
	require.NoError(t, err)
	return p2p.DecodedSegmentGroup{
		Group:     bytesutil.ToBytes32(msgs[0].Group),
		Slot:      msgs[0].Slot,
		Encoding:  d.Encoding,
		Committed: committed,
	}
}

// largeEnvelope gives env forty transactions of 4 KiB, so that its group needs several segments.
func largeEnvelope(t *testing.T, env *ethpb.SignedExecutionPayloadEnvelope) {
	t.Helper()
	txs := make([][]byte, 40)
	for i := range txs {
		txs[i] = bytes.Repeat([]byte{byte(i + 1)}, 4096)
	}
	txList, err := enginev1.NewProgressiveTransactionList(txs)
	require.NoError(t, err)
	env.Message.Payload.Transactions = txList
}

// TestSegmentGroupDecoded: the payload a node decoded from a coded group imports once through
// segmentGroupDecoded. Bytes that don't decode as the descriptor says, or don't make the fork's
// envelope, import nothing, nor does a payload handed over while the node is syncing. A verdict every
// node reaches has the node drop the group: those bytes, and an envelope its block's checks reject.
// One that depends on the node's view drops nothing: a block not seen yet, a slot below the finalized
// one, an envelope already imported. A node's level 1 still recovers a plain group, which the node
// doesn't decode, and imports it at its last chunk.
func TestSegmentGroupDecoded(t *testing.T) {
	coded := func(t *testing.T, v mockExecutionPayloadEnvelopeVerifier) (*segmentNode, *ethpb.SignedExecutionPayloadEnvelope, []*segments.SegmentMessage) {
		n := newSegmentNode(t, 1, v)
		env, _ := n.block(t, 1)
		largeEnvelope(t, env)
		msgs, err := segmentauth.SegmentMessagesForEnvelope(env, segmentauth.DefaultParams())
		require.NoError(t, err)
		require.Equal(t, segments.VersionCoded, msgs[0].Descriptor.Version)
		return n, env, msgs
	}
	decoded := func(n *segmentNode, p p2p.DecodedSegmentGroup) {
		n.s.segmentGroupDecoded(n.s.currentForkDigest(), "test", p)
		n.s.segmentWork.Wait()
	}
	// drops is the groups the node was told to drop.
	drops := func(t *testing.T, n *segmentNode) []p2ptest.DroppedSegmentGroup {
		p, ok := n.p.(*p2ptest.TestP2P)
		require.Equal(t, true, ok)
		return p.DroppedSegmentGroups()
	}
	requireDropped := func(t *testing.T, n *segmentNode, p p2p.DecodedSegmentGroup) {
		got := drops(t, n)
		require.Equal(t, 1, len(got), "groups dropped")
		require.Equal(t, p2ptest.DroppedSegmentGroup{Digest: n.s.currentForkDigest(), Group: p.Group}, got[0])
	}

	t.Run("a decoded payload imports once", func(t *testing.T) {
		n, env, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{})
		p := decodedPayloadOf(t, msgs)
		decoded(n, p)
		require.Equal(t, 1, n.imported(env))
		decoded(n, p)
		require.Equal(t, 1, n.imported(env))
		require.Equal(t, 0, len(drops(t, n)), "a group dropped for an envelope already seen")
	})
	t.Run("bytes that don't decode as the descriptor says", func(t *testing.T) {
		n, env, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{})
		p := decodedPayloadOf(t, msgs)
		p.Committed = append([]byte{}, p.Committed...)
		p.Committed[0] ^= 0xff
		decoded(n, p)
		require.Equal(t, 0, n.imported(env))
		requireDropped(t, n, p)
	})
	t.Run("bytes that are not the fork's envelope", func(t *testing.T) {
		n, env, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{})
		p := decodedPayloadOf(t, msgs)
		p.Encoding = segments.EncodingRaw // the snappy frame read as an envelope
		decoded(n, p)
		require.Equal(t, 0, n.imported(env))
		requireDropped(t, n, p)
	})
	t.Run("an envelope its block's checks reject", func(t *testing.T) {
		n, env, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{errPayloadHash: errors.New("not the bid's block hash")})
		p := decodedPayloadOf(t, msgs)
		decoded(n, p)
		require.Equal(t, 0, n.imported(env))
		requireDropped(t, n, p)
	})
	t.Run("a block not seen yet", func(t *testing.T) {
		// The envelope is queued for its block, which the test's chain has in forkchoice, so the queue
		// imports it at once; what matters here is that nothing is dropped.
		n, _, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{errBlockRootSeen: errors.New("not seen")})
		decoded(n, decodedPayloadOf(t, msgs))
		require.Equal(t, 0, len(drops(t, n)))
	})
	t.Run("a slot below the finalized one", func(t *testing.T) {
		n, env, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{errSlotAboveFinalized: errors.New("finalized")})
		decoded(n, decodedPayloadOf(t, msgs))
		require.Equal(t, 0, n.imported(env))
		require.Equal(t, 0, len(drops(t, n)))
	})
	t.Run("while the node syncs", func(t *testing.T) {
		n, env, msgs := coded(t, mockExecutionPayloadEnvelopeVerifier{})
		n.s.cfg.initialSync = &mockSync.Sync{IsSyncing: true}
		decoded(n, decodedPayloadOf(t, msgs))
		require.Equal(t, 0, n.imported(env))
		require.Equal(t, 0, len(drops(t, n)))
	})
	t.Run("a plain group through a node's level 1", func(t *testing.T) {
		n := newSegmentNode(t, 1, mockExecutionPayloadEnvelopeVerifier{})
		env, _ := n.block(t, 1)
		largeEnvelope(t, env)
		params := segmentauth.DefaultParams()
		params.Coded = false
		params.Encoding = segments.EncodingRaw // the transactions' repeated bytes compress to one segment
		msgs, err := segmentauth.SegmentMessagesForEnvelope(env, params)
		require.NoError(t, err)
		require.Equal(t, true, len(msgs) > 1)
		for i, m := range msgs {
			chunk, err := m.ToProto()
			require.NoError(t, err)
			v, err := n.s.acceptSegment(t.Context(), segmentArrival{
				from: peer.ID("other"), place: "/seacast", digest: n.s.currentForkDigest(), chunk: chunk, decodes: true,
			})
			require.NoError(t, err)
			require.Equal(t, segmentAccept, v, "chunk %d", i)
			n.s.segmentWork.Wait()
			if i < len(msgs)-1 {
				require.Equal(t, 0, n.imported(env), "imported at chunk %d of %d", i, len(msgs))
			}
		}
		require.Equal(t, 1, n.imported(env))
	})
}
