package sync

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	p2ptest "github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/verification/segmentauth"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	enginev1 "github.com/OffchainLabs/prysm/v7/proto/engine/v1"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	gcache "github.com/patrickmn/go-cache"
)

// TestSegmentAcceptPathOverWaggle: with the segments on Waggle, the sync service hands the p2p service
// the accept path at the current fork digest, as the Waggle node's level 1. Through it, a coded group's
// K chunks are each accepted, without a sender, and neither buffered nor recovered, since the node
// decodes the group itself; the payload it hands over (SegmentDecoded) imports the envelope, once. The
// path notes the group under the segment topic's gossip name. A chunk whose group key is not its
// descriptor's is rejected, and ignored where the validation's context has ended, as gossipsub's
// wrapper does, or sync has stopped. As on gossipsub, a chunk is ignored before chain start, and at a
// digest other than the current one, without reaching the path.
func TestSegmentAcceptPathOverWaggle(t *testing.T) {
	testSegmentAcceptPathOverNode(t,
		func(s *Service, nse params.NetworkScheduleEntry) { s.joinSegmentWaggle(nse) },
		(*p2ptest.TestP2P).SegmentWaggleAccept)
}

// TestSegmentAcceptPathOverGossip: the same as TestSegmentAcceptPathOverWaggle, with the segments on
// the SEACAST node over gossipsub's router, whose level 1 is not told the sender either.
func TestSegmentAcceptPathOverGossip(t *testing.T) {
	testSegmentAcceptPathOverNode(t,
		func(s *Service, nse params.NetworkScheduleEntry) { s.joinSegmentGossip(nse) },
		(*p2ptest.TestP2P).SegmentGossipAccept)
}

// testSegmentAcceptPathOverNode runs the accept path's checks on the node that join starts at a
// digest, whose level 1 lookup returns.
func testSegmentAcceptPathOverNode(
	t *testing.T,
	join func(*Service, params.NetworkScheduleEntry),
	lookup func(*p2ptest.TestP2P, [4]byte) func(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult,
) {
	params.SetupTestConfigCleanup(t)
	n := newSegmentNode(t, 1, mockExecutionPayloadEnvelopeVerifier{})
	s := n.s
	// Sync's context, set before anything reads it, so that the test can stop sync at its end.
	syncCtx := &stoppingCtx{Context: s.ctx}
	s.ctx = syncCtx
	p, ok := s.cfg.p2p.(*p2ptest.TestP2P)
	require.Equal(t, true, ok)
	// Past chain start, as a node whose sync carries segments: an import then looks at the pending
	// blocks too.
	s.chainStarted.Store(true)
	s.slotToPendingBlocks = gcache.New(time.Second, 2*time.Second)

	nse := params.GetNetworkScheduleEntry(s.cfg.clock.CurrentEpoch())
	join(s, nse)
	level1 := lookup(p, nse.ForkDigest)
	require.NotNil(t, level1)
	accept := func(chunk *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult { return level1(t.Context(), chunk) }
	other := nse
	other.ForkDigest = [4]byte{0x01, 0x02, 0x03, 0x04}
	join(s, other)
	acceptOther := lookup(p, other.ForkDigest)
	require.NotNil(t, acceptOther)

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
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.Equal(t, pubsub.ValidationIgnore, level1(ended, bad), "a rejection as the context ended")
	require.Equal(t, pubsub.ValidationReject, accept(bad))

	first, err := msgs[k].ToProto()
	require.NoError(t, err)
	require.Equal(t, pubsub.ValidationIgnore, acceptOther(t.Context(), first), "a chunk at another digest")
	s.chainStarted.Store(false)
	require.Equal(t, pubsub.ValidationIgnore, accept(first), "a chunk before chain start")
	s.chainStarted.Store(true)
	require.Equal(t, 0, len(p.SeenSegmentGroups()), "an ignored chunk reached the path")

	for i, m := range msgs[k : 2*k] {
		chunk, err := m.ToProto()
		require.NoError(t, err)
		require.Equal(t, pubsub.ValidationAccept, accept(chunk), "chunk %d", i)
		s.segmentWork.Wait()
		require.Equal(t, 0, n.imported(env), "imported at chunk %d of %d", i, k)
	}
	require.Equal(t, 0, s.segmentReassembler.Bytes(), "the level 1 of a node that decodes buffered chunks")
	decoded := p.SegmentDecoded(nse.ForkDigest)
	require.NotNil(t, decoded)
	payload := decodedPayloadOf(t, msgs)
	decoded(payload)
	s.segmentWork.Wait()
	require.Equal(t, 1, n.imported(env), "the decoded payload not imported")
	decoded(payload)
	s.segmentWork.Wait()
	require.Equal(t, 1, n.imported(env), "a payload handed over twice imported twice")
	place := s.addDigestToTopic("/eth2/%x/execution_payload_segment", nse.ForkDigest) + s.cfg.p2p.Encoding().ProtocolSuffix()
	seen := p.SeenSegmentGroups()
	require.Equal(t, k, len(seen))
	for _, g := range seen {
		require.Equal(t, place, g.Topic)
	}

	// Sync stopped: a rejection reached then is not held against the peer either.
	syncCtx.stopped.Store(true)
	require.Equal(t, pubsub.ValidationIgnore, accept(bad), "a rejection as sync stopped")
}

// stoppingCtx is a test fake that shows its stop through Err while Done stays open, so that no
// AfterFunc callback runs: the moment after a context is cancelled and before its callbacks run.
type stoppingCtx struct {
	context.Context
	stopped atomic.Bool
}

func (c *stoppingCtx) Err() error {
	if c.stopped.Load() {
		return context.Canceled
	}
	return c.Context.Err()
}
