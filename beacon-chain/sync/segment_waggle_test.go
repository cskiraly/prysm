package sync

import (
	"bytes"
	"testing"

	p2ptest "github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/verification/segmentauth"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	enginev1 "github.com/OffchainLabs/prysm/v7/proto/engine/v1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// TestSegmentAcceptPathOverWaggle: with the segments on Waggle, the sync service hands the p2p service
// the accept path at the current fork digest, as the Waggle node's level 1. Through it, a coded group's
// K chunks are each accepted, without a sender, and the K-th imports the envelope; the path notes the
// group under the segment topic's gossip name. A chunk whose group key is not its descriptor's is
// rejected. Leaving the digest takes the level 1 away.
func TestSegmentAcceptPathOverWaggle(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	n := newSegmentNode(t, 1, mockExecutionPayloadEnvelopeVerifier{})
	s := n.s
	p, ok := s.cfg.p2p.(*p2ptest.TestP2P)
	require.Equal(t, true, ok)

	nse := params.GetNetworkScheduleEntry(s.cfg.clock.CurrentEpoch())
	s.joinSegmentWaggle(nse)
	accept := p.SegmentWaggleAccept(nse.ForkDigest)
	require.NotNil(t, accept)

	env, _ := n.block(t, 1)
	txs := make([][]byte, 40)
	for i := range txs {
		txs[i] = bytes.Repeat([]byte{byte(i + 1)}, 4096)
	}
	txList, err := enginev1.NewProgressiveTransactionList(txs)
	require.NoError(t, err)
	env.Message.Payload.Transactions = txList
	msgs, err := segmentauth.SegmentMessagesForEnvelope(env, segmentauth.DefaultParams())
	require.NoError(t, err)
	k := int(msgs[0].Descriptor.Required())
	require.Equal(t, segments.VersionCoded, msgs[0].Descriptor.Version)

	bad, err := msgs[0].ToProto()
	require.NoError(t, err)
	bad.Slot++ // the key binds the slot
	require.Equal(t, pubsub.ValidationReject, accept(bad))

	for i, m := range msgs[k : 2*k] {
		chunk, err := m.ToProto()
		require.NoError(t, err)
		require.Equal(t, pubsub.ValidationAccept, accept(chunk), "chunk %d", i)
		s.segmentWork.Wait()
		if i < k-1 {
			require.Equal(t, 0, n.imported(env), "imported at chunk %d of %d", i, k)
		}
	}
	require.Equal(t, 1, n.imported(env), "not imported at the %dth chunk", k)
	place := s.addDigestToTopic("/eth2/%x/execution_payload_segment", nse.ForkDigest) + s.cfg.p2p.Encoding().ProtocolSuffix()
	seen := p.SeenSegmentGroups()
	require.Equal(t, k, len(seen))
	for _, g := range seen {
		require.Equal(t, place, g.Topic)
	}

	p.LeaveSegmentWaggle(nse.ForkDigest)
	require.Equal(t, true, p.SegmentWaggleAccept(nse.ForkDigest) == nil)
}
