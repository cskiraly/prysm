package p2p

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/verification/segmentauth"
	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Publishing our own aggregate, as pq-silver f06eaec1c2's publish has it
// (crates/gossip/src/handler/seacast/mod.rs:885-946): an aggregate goes as chunks unless it has no
// claim, covers more than one committee, or a group that passed its level 2 has every vote of its
// claim; then it goes whole, and none of its chunks goes out. Our own group opens settled and not
// held, and its first chunk to a peer carries the claim (Silver's Attached layout).

// aggregatePublisher is a service with the aggregates' path on gossipsub's router at slot 33, its
// SEACAST node running both types at the node's digest under the forward-all rule, as the node runs
// them. When peered, a second such service is its peer, and the chunks that reach the peer's level 1
// for aggregates come out of the channel returned, in their order. The peer runs the hooks, as every
// node on the segment topics does: the source's pushes after a link's lead follow the peer's WANTs,
// which a router without the hooks does not send. extra is the publisher's router options.
func aggregatePublisher(t *testing.T, peered bool, extra ...pubsub.Option) (*Service, string, <-chan []byte) {
	t.Helper()
	seacastGenesisConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{
		EnableSegmentedPayloadGossip:   true,
		EnableSegmentedAggregateGossip: true,
		SeacastUplinkMbps:              100,
	}))
	svc := driverService(t, 33, extra...)
	digest, err := svc.currentForkDigest()
	require.NoError(t, err)
	fullTopic := svc.aggregateSegmentTopic(digest)
	require.Equal(t, segmentgossip.AggregateRuleForwardAll, svc.segmentAggregateType.Rule())
	acceptAggregate := func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	require.NoError(t, svc.JoinSegmentGossip(digest, acceptAll, acceptAggregate, nil))
	if !peered {
		return svc, fullTopic, nil
	}
	arrived := make(chan []byte, 64)
	p2 := driverService(t, 33)
	require.NoError(t, p2.JoinSegmentGossip(digest, acceptAll, func(_ context.Context, _ peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
		select {
		case arrived <- msg.GetData():
		default:
		}
		return pubsub.ValidationAccept
	}, nil))
	require.NoError(t, p2.host.Connect(t.Context(), peer.AddrInfo{ID: svc.host.ID(), Addrs: svc.host.Addrs()}))
	require.Eventually(t, func() bool {
		for _, s := range []*Service{svc, p2} {
			n := s.segmentDriver.node(digest)
			if n == nil || len(n.Peers()) == 0 {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond, "the nodes did not see each other")
	time.Sleep(2 * gossipSubHeartbeatInterval) // the mesh
	return svc, fullTopic, arrived
}

// nextChunk is the next chunk out of arrived within wait, and false if none came.
func nextChunk(arrived <-chan []byte, wait time.Duration) ([]byte, bool) {
	select {
	case data := <-arrived:
		return data, true
	case <-time.After(wait):
		return nil, false
	}
}

// TestBroadcastAggregateSegmentsWhole: with the aggregates' path off, and for an aggregate
// without a claim (aggregation bits over 257 bytes) or of two committees, nothing goes out as chunks
// and the caller sends the aggregate whole. Under the forward-all rule a group that passed covers no
// claim, so our 0b1111 goes as chunks beside a passed 0b0111. (Silver's rule, where a passed group's
// votes send ours whole, is the rule tests' in segmentgossip: no node runs it without a level 2.)
func TestBroadcastAggregateSegmentsWhole(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	ctx := context.Background()

	chunked, err := (&Service{}).BroadcastAggregateSegments(ctx, testAggregatePQ(0b0111, 1))
	require.NoError(t, err)
	require.Equal(t, false, chunked, "with the path off")

	svc, topic, arrived := aggregatePublisher(t, true)
	agg := svc.segmentAggregateType

	long := testAggregatePQ(0b0111, 2)
	long.Message.Aggregate.AggregationBits = bitfield.NewBitlist(2056)
	long.Message.Aggregate.AggregationBits.SetBitAt(0, true)
	_, ok := segmentgossip.AggregateClaim(long)
	require.Equal(t, false, ok, "the long aggregate has a claim")
	chunked, err = svc.BroadcastAggregateSegments(ctx, long)
	require.NoError(t, err)
	require.Equal(t, false, chunked, "an aggregate without a claim")

	two := testAggregatePQ(0b0111, 3)
	two.Message.Aggregate.CommitteeBits.SetBitAt(3, true)
	chunked, err = svc.BroadcastAggregateSegments(ctx, two)
	require.NoError(t, err)
	require.Equal(t, false, chunked, "an aggregate of two committees")

	passed, ok := segmentgossip.AggregateClaim(testAggregatePQ(0b0111, 4))
	require.Equal(t, true, ok)
	passedRoot := string(bytes.Repeat([]byte{0xd4}, 32))
	require.Equal(t, true, agg.Open(passedRoot, topic, passed, 26, 13, peer.ID("t-peer")))
	agg.Settle(passedRoot, true)
	require.Equal(t, false, agg.Covered(passed), "a claim covered under forward-all")

	ours := testAggregatePQ(0b1111, 6)
	claim, ok := segmentgossip.AggregateClaim(ours)
	require.Equal(t, true, ok)
	want, err := segmentauth.SegmentMessagesForAggregate(ours, segmentauth.DefaultParams())
	require.NoError(t, err)
	chunked, err = svc.BroadcastAggregateSegments(ctx, ours)
	require.NoError(t, err)
	require.Equal(t, true, chunked, "our 0b1111 under a passed 0b0111")

	// Only our 0b1111's chunks went out, at least K of them (the peer, once it holds K, needs no
	// more). The first carries the claim, and each later one the claim or an empty attachment, since
	// the peer was told of the group (Silver's Attached layout).
	root := string(want[0].Group)
	k := int(want[0].Descriptor.Required())
	for i := 0; ; i++ {
		wait := 500 * time.Millisecond
		if i < k {
			wait = 5 * time.Second
		}
		data, ok := nextChunk(arrived, wait)
		if !ok {
			require.Equal(t, true, i >= k, "%d chunks reached the peer, K is %d", i, k)
			break
		}
		got, seg, _, err := ReadAggregateSegment(data)
		require.NoError(t, err)
		require.Equal(t, true, bytes.Equal(claim, got) || (i > 0 && len(got) == 0), "chunk %d's claim, the %d-th to the peer", seg.Index, i)
		require.Equal(t, root, string(seg.Group), "a chunk of another group")
	}

	held, ok := agg.Held(root)
	require.Equal(t, true, ok, "our group's record")
	require.Equal(t, false, held, "our group is held")
	got, ok := agg.TopicOf(root)
	require.Equal(t, true, ok)
	require.Equal(t, topic, got)
	require.Equal(t, len(want), agg.IndexCount(root))
	require.Equal(t, int(want[0].Descriptor.Required()), agg.Threshold(root))
}

// TestBroadcastAggregateSegmentsNoPeers: a topic without peers is an error, so that the caller sends
// the aggregate whole in time.
func TestBroadcastAggregateSegmentsNoPeers(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	svc, _, _ := aggregatePublisher(t, false)
	chunked, err := svc.BroadcastAggregateSegments(context.Background(), testAggregatePQ(0b1111, 7))
	require.ErrorIs(t, err, ErrSegmentsNoPeers)
	require.Equal(t, false, chunked)
}

// TestBroadcastAggregateSegmentsPayloadPeerOnly: a peer on the payload's topic alone takes no
// aggregate. The publish is ErrSegmentsNoPeers before the group opens, as with no peer at all, so
// that the caller sends the aggregate whole, and a later publish of it in the slot isn't answered
// from the record of a group that reached no one.
func TestBroadcastAggregateSegmentsPayloadPeerOnly(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	svc, _, _ := aggregatePublisher(t, false)
	digest, err := svc.currentForkDigest()
	require.NoError(t, err)
	payloadOnly := driverService(t, 33)
	require.NoError(t, payloadOnly.JoinSegmentGossip(digest, acceptAll, nil, nil))
	require.NoError(t, payloadOnly.host.Connect(t.Context(), peer.AddrInfo{ID: svc.host.ID(), Addrs: svc.host.Addrs()}))
	require.Eventually(t, func() bool {
		n := svc.segmentDriver.node(digest)
		return n != nil && len(n.PeersOf(seacast.TypePayload)) == 1
	}, 5*time.Second, 10*time.Millisecond, "the node did not see the payload's peer")
	time.Sleep(2 * gossipSubHeartbeatInterval) // the mesh

	ours := testAggregatePQ(0b1111, 10)
	want, err := segmentauth.SegmentMessagesForAggregate(ours, segmentauth.DefaultParams())
	require.NoError(t, err)
	chunked, err := svc.BroadcastAggregateSegments(context.Background(), ours)
	require.ErrorIs(t, err, ErrSegmentsNoPeers)
	require.Equal(t, false, chunked)
	_, recorded := svc.segmentAggregateType.TopicOf(string(want[0].Group))
	require.Equal(t, false, recorded, "the group opened with no peer on the aggregates' topic")
}

// TestBroadcastAggregateSegmentsOurs: our own group opens settled and goes out whatever its votes
// (Silver's settle_ours): under a peer's group of its slot and committee with more votes and no level 2
// yet, our 0b0111 goes as chunks and is not held. Published again, our 0b0111 is a group the path
// records, so it counts as sent and none of its chunks goes out again; under the forward-all rule our
// passed group covers no claim, so the record decides, not the cover (Silver's rule sends it whole).
// An aggregate whose group a peer opened, with no level 2 yet and not covered, counts as sent, and
// none of its chunks goes out (Silver's store.find).
func TestBroadcastAggregateSegmentsOurs(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	ctx := context.Background()
	svc, topic, arrived := aggregatePublisher(t, true)
	agg := svc.segmentAggregateType

	more, ok := segmentgossip.AggregateClaim(testAggregatePQ(0b1111, 8))
	require.Equal(t, true, ok)
	moreRoot := string(bytes.Repeat([]byte{0xd8}, 32))
	require.Equal(t, true, agg.Open(moreRoot, topic, more, 26, 13, peer.ID("t-peer")))
	held, ok := agg.Held(moreRoot)
	require.Equal(t, true, ok)
	require.Equal(t, false, held, "the peer's group is held")

	ours := testAggregatePQ(0b0111, 9)
	want, err := segmentauth.SegmentMessagesForAggregate(ours, segmentauth.DefaultParams())
	require.NoError(t, err)
	root := string(want[0].Group)
	chunked, err := svc.BroadcastAggregateSegments(ctx, ours)
	require.NoError(t, err)
	require.Equal(t, true, chunked, "our 0b0111 under a peer's 0b1111 before its level 2")
	held, ok = agg.Held(root)
	require.Equal(t, true, ok, "our group's record")
	require.Equal(t, false, held, "our group is held")
	k := int(want[0].Descriptor.Required())
	for i := 0; ; i++ {
		wait := 500 * time.Millisecond
		if i < k {
			wait = 5 * time.Second
		}
		data, ok := nextChunk(arrived, wait)
		if !ok {
			require.Equal(t, true, i >= k, "%d chunks reached the peer, K is %d", i, k)
			break
		}
		_, seg, _, err := ReadAggregateSegment(data)
		require.NoError(t, err)
		require.Equal(t, root, string(seg.Group), "a chunk of another group")
	}

	chunked, err = svc.BroadcastAggregateSegments(ctx, ours)
	require.NoError(t, err)
	require.Equal(t, true, chunked, "our 0b0111 published again, its group recorded")

	// 0b1001 has a vote that neither our 0b0111 nor anything passed has.
	theirs := testAggregatePQ(0b1001, 10)
	claim, ok := segmentgossip.AggregateClaim(theirs)
	require.Equal(t, true, ok)
	segs, err := segmentauth.SegmentMessagesForAggregate(theirs, segmentauth.DefaultParams())
	require.NoError(t, err)
	theirRoot := string(segs[0].Group)
	require.Equal(t, true, agg.Open(theirRoot, topic, claim, len(segs), int(segs[0].Descriptor.Required()), peer.ID("t-peer")))
	chunked, err = svc.BroadcastAggregateSegments(ctx, theirs)
	require.NoError(t, err)
	require.Equal(t, true, chunked, "an aggregate whose group a peer opened")

	_, ok = nextChunk(arrived, 500*time.Millisecond)
	require.Equal(t, false, ok, "a chunk beyond our 0b0111's")
}

// TestBroadcastAggregateSegmentsRetryNothingSent: our aggregate whose publish put none of its chunks
// out, every one over the router's size limit, opened its group's record, which says so: published
// again, the aggregate does not count as sent, and the caller sends it whole.
func TestBroadcastAggregateSegmentsRetryNothingSent(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	ctx := context.Background()
	svc, _, _ := aggregatePublisher(t, true, pubsub.WithMaxMessageSize(200))

	ours := testAggregatePQ(0b0111, 9)
	want, err := segmentauth.SegmentMessagesForAggregate(ours, segmentauth.DefaultParams())
	require.NoError(t, err)
	root := string(want[0].Group)
	chunked, err := svc.BroadcastAggregateSegments(ctx, ours)
	require.ErrorIs(t, err, ErrSegmentsNotEnqueued)
	require.Equal(t, false, chunked)
	recorded, sent := svc.segmentAggregateType.Sent(root)
	require.Equal(t, true, recorded, "our group's record")
	require.Equal(t, false, sent, "our group counts as sent")

	chunked, err = svc.BroadcastAggregateSegments(ctx, ours)
	require.NoError(t, err)
	require.Equal(t, false, chunked, "published again after none of its chunks went out")
}
