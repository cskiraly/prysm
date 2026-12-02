package p2p

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/peers"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/peers/scorers"
	"github.com/OffchainLabs/prysm/v7/config/features"
	fieldparams "github.com/OffchainLabs/prysm/v7/config/fieldparams"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	dto "github.com/prometheus/client_model/go"
)

// seacastGenesisConfig schedules every fork up to the PQ fork at genesis, so that a node at an early
// slot runs at the digest where both segment topics are allowed.
func seacastGenesisConfig(t *testing.T) {
	cfg := params.MainnetTestConfig()
	if fieldparams.Preset == "minimal" {
		cfg = params.MinimalSpecConfig()
	}
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0
	cfg.PQForkEpoch = 0
	params.SetActiveTestCleanup(t, cfg)
}

// driverService is a service on a loopback host of its own at slot, whose gossipsub router runs the
// SEACAST hooks, as NewService builds it with the segment flags the caller set.
func driverService(t *testing.T, slot uint64, extra ...pubsub.Option) *Service {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	genesis := time.Now().Add(-time.Duration(slot) * params.BeaconConfig().SlotDuration()) // lint:ignore uintcast -- a few slots.
	s := &Service{
		cfg:                   &Config{QueueSize: 600},
		ctx:                   ctx,
		cancel:                cancel,
		host:                  h,
		genesisTime:           genesis,
		genesisValidatorsRoot: bytesutil.PadTo([]byte{'A'}, 32),
		joinedTopics:          map[string]*pubsub.Topic{},
		upload:                newUploadTracer(),
		// The router's score inspector reads the peers' scorers.
		peers: peers.NewStatus(ctx, &peers.StatusConfig{PeerLimit: 30, ScorerParams: &scorers.Config{}}),
	}
	opts, err := s.pubsubOptions()
	require.NoError(t, err)
	require.NotNil(t, s.segmentDriver)
	s.pubsub, err = pubsub.NewGossipSub(ctx, h, append(opts, extra...)...)
	require.NoError(t, err)
	t.Cleanup(s.segmentDriver.close)
	return s
}

// driverServices starts count services with the payload's segments on gossipsub at slot
// waggleTestSlot, each with its node at the current fork digest, all connected to each other. It
// returns once each node has every other as a peer, after a setup delay of two heartbeats for the
// meshes to form. The services' accept hooks are those of waggleService, which runs on either binding.
func driverServices(t *testing.T, count int) ([]*waggleService, [4]byte) {
	t.Helper()
	seacastGenesisConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100}))

	svcs := make([]*waggleService, count)
	var digest [4]byte
	for i := range svcs {
		svcs[i], digest = driverPeer(t)
	}
	for i, a := range svcs {
		for _, b := range svcs[i+1:] {
			require.NoError(t, a.s.host.Connect(t.Context(), peer.AddrInfo{ID: b.s.host.ID(), Addrs: b.s.host.Addrs()}))
		}
	}
	require.Eventually(t, func() bool {
		for _, w := range svcs {
			n := w.s.segmentDriver.node(digest)
			if n == nil || len(n.Peers()) != len(svcs)-1 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "the nodes did not see their peers")
	time.Sleep(2 * gossipSubHeartbeatInterval) // the setup delay
	return svcs, digest
}

// driverPeer is a service with the payload's segments on gossipsub at slot waggleTestSlot, its node
// running at the current fork digest with waggleService's accept hook, and the digest. extra goes to
// its router after the service's own options. The config and the flags are the caller's
// (driverServices').
func driverPeer(t *testing.T, extra ...pubsub.Option) (*waggleService, [4]byte) {
	t.Helper()
	s := driverService(t, waggleTestSlot, extra...)
	digest, err := s.currentForkDigest()
	require.NoError(t, err)
	reasm, err := segments.NewReassembler(segments.ReassemblerConfig{AllowUnauthenticated: true})
	require.NoError(t, err)
	w := &waggleService{s: s, reasm: reasm, calls: map[uint32]int{}, groups: map[string]int{}}
	require.NoError(t, s.JoinSegmentGossip(digest, w.accept, nil, w.onDecoded))
	return w, digest
}

// gossipEvents is the nodes' exported count of the rule named counter, on gossipsub.
func gossipEvents(t *testing.T, counter string) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, segmentGossipMetrics.events.WithLabelValues(counter).Write(m))
	return m.GetCounter().GetValue()
}

// TestBroadcastSegmentsOverGossip: five services with the payload's segments on gossipsub's router,
// on loopback hosts, fully connected, each running the payload's node at the current fork digest.
// One service publishes a coded group of 66 segments, 33 of them needed, through BroadcastSegments.
// Every other service's accept hook completes the group once, and in the half second after the last
// completion no hook has run twice on an index. Every other service's node decodes the group once,
// and hands over the message (requireDecodedOnce). Each receiver took in at least K chunks, as the
// nodes' exported counter has it, and the source's router wrote the segment topic's frames.
func TestBroadcastSegmentsOverGossip(t *testing.T) {
	const count, threshold = 66, 33
	svcs, digest := driverServices(t, 5)
	segs := waggleTestGroup(t, count, threshold, 0xbb)
	topic := segmentTopicAt(svcs[0].s, digest)

	arrived := gossipEvents(t, "Accept")
	require.NoError(t, svcs[0].s.BroadcastSegments(t.Context(), segs))
	require.Equal(t, count, svcs[0].s.segmentPayloadType.IndexCount(string(segs[0].Group)), "the source noted its group")
	require.Eventually(t, func() bool {
		for _, w := range svcs[1:] {
			if c, _, _ := w.state(); c == 0 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "not every service completed the group")
	time.Sleep(500 * time.Millisecond) // the stragglers
	for i, w := range svcs[1:] {
		completed, maxCalls, rejected := w.state()
		t.Logf("service %d: completed %d, most runs on one index %d, rejected %d", i+1, completed, maxCalls, rejected)
		require.Equal(t, 1, completed)
		require.Equal(t, 1, maxCalls)
		require.Equal(t, 0, rejected)
	}
	requireDecodedOnce(t, svcs, segs, threshold, 0xbb)
	got := gossipEvents(t, "Accept") - arrived
	t.Logf("chunks taken in, as exported: %.0f", got)
	require.Equal(t, true, got >= float64((len(svcs)-1)*threshold), "%.0f chunks taken in, as exported", got)

	_, byTopic := svcs[0].s.upload.uploadSnapshot()
	t.Logf("the source wrote %d frames, %d bytes on the segment topic", byTopic[topic].frames, byTopic[topic].bytes)
	require.Equal(t, true, byTopic[topic].frames >= int64(count), "the source wrote %d frames on the segment topic", byTopic[topic].frames)
}

// segmentTopicAt is the payload's segment topic at digest.
func segmentTopicAt(s *Service, digest [4]byte) string {
	return fmt.Sprintf(ExecutionPayloadSegmentTopicFormat, digest) + s.Encoding().ProtocolSuffix()
}

// TestJoinSegmentGossipNeedsTheFlag: a service without the hooks runs no node on gossipsub, and a
// leave there is a no-op.
func TestJoinSegmentGossipNeedsTheFlag(t *testing.T) {
	s := &Service{}
	require.ErrorIs(t, s.JoinSegmentGossip([4]byte{1}, acceptAll, nil, nil), errSegmentGossipOff)
	s.LeaveSegmentGossip([4]byte{1})
}

// TestSegmentGossipLeaveAndJoin: a leave stops the node at the digest and leaves its topics, so that a
// publish there finds no node (ErrSegmentsNoPeers); a join right after it runs a new node, which finds
// its peer again. The router keeps the old peer out of the topic's mesh for its unsubscribe backoff
// (10 s, and up to 15 heartbeats more before it clears the entry), so a publish then goes to no peer
// (ErrSegmentsNotEnqueued). A peer that connects after the join joins the mesh at once, and a group
// published through the new node reaches it.
func TestSegmentGossipLeaveAndJoin(t *testing.T) {
	svcs, digest := driverServices(t, 2)
	src := svcs[0]
	old := src.s.segmentDriver.node(digest)
	require.NotNil(t, old)

	src.s.LeaveSegmentGossip(digest)
	require.Equal(t, true, src.s.segmentDriver.node(digest) == nil, "a node after the leave")
	src.s.joinedTopicsLock.RLock()
	_, joined := src.s.joinedTopics[segmentTopicAt(src.s, digest)]
	src.s.joinedTopicsLock.RUnlock()
	require.Equal(t, false, joined, "the segment topic still joined after the leave returned")
	require.ErrorIs(t, src.s.BroadcastSegments(t.Context(), waggleTestGroup(t, 8, 4, 0xe1)), ErrSegmentsNoPeers)

	require.NoError(t, src.s.JoinSegmentGossip(digest, src.accept, nil, nil))
	require.Eventually(t, func() bool {
		n := src.s.segmentDriver.node(digest)
		return n != nil && n != old && len(n.Peers()) == 1
	}, 5*time.Second, 20*time.Millisecond, "the new node did not find the peer")
	time.Sleep(2 * gossipSubHeartbeatInterval)
	require.ErrorIs(t, src.s.BroadcastSegments(t.Context(), waggleTestGroup(t, 8, 4, 0xe2)), ErrSegmentsNotEnqueued, "a mesh within the backoff")

	fresh, _ := driverPeer(t)
	require.NoError(t, fresh.s.host.Connect(t.Context(), peer.AddrInfo{ID: src.s.host.ID(), Addrs: src.s.host.Addrs()}))
	require.Eventually(t, func() bool {
		return len(src.s.segmentDriver.node(digest).Peers()) == 2
	}, 5*time.Second, 20*time.Millisecond, "the new node did not see the fresh peer")
	time.Sleep(2 * gossipSubHeartbeatInterval) // the mesh
	group := waggleTestGroup(t, 8, 4, 0xe3)
	require.NoError(t, src.s.BroadcastSegments(t.Context(), group))
	require.Eventually(t, func() bool {
		fresh.mu.Lock()
		defer fresh.mu.Unlock()
		return fresh.groups[string(group[0].Group)] > 0
	}, 5*time.Second, 20*time.Millisecond, "the group published after the join did not reach the fresh peer")
}

// TestSegmentGossipPublishPlacePerType: a node on gossipsub that runs both types keeps one publish place per
// type, as a node on Waggle does (TestWagglePublishPlacePerType); a node that runs the payload alone
// has no place for an aggregate.
func TestSegmentGossipPublishPlacePerType(t *testing.T) {
	seacastGenesisConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{
		EnableSegmentedPayloadGossip:   true,
		EnableSegmentedAggregateGossip: true,
		SeacastUplinkMbps:              100,
	}))
	s := driverService(t, 1)
	digest, err := s.currentForkDigest()
	require.NoError(t, err)
	acceptAggregate := func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	require.NoError(t, s.JoinSegmentGossip(digest, acceptAll, acceptAggregate, nil))

	n := s.segmentDriver.node(digest)
	releasePayload, ok := n.Reserve(seacast.TypePayload)
	require.Equal(t, true, ok, "the payload's place")
	_, ok = n.Reserve(seacast.TypePayload)
	require.Equal(t, false, ok, "a second payload while the first holds the place")
	releaseAggregate, ok := n.Reserve(segmentgossip.TypeAggregate)
	require.Equal(t, true, ok, "the aggregate's place while a payload holds the payload's")
	_, ok = n.Reserve(segmentgossip.TypeAggregate)
	require.Equal(t, false, ok, "a second aggregate while the first holds the place")
	releasePayload()
	releaseAggregate()
}

// chunkMessageIDs is a message id function for a peer without the hooks: the hash of the data, since
// the node's messages carry no sender and no sequence number.
func chunkMessageIDs() pubsub.Option {
	return pubsub.WithMessageIdFn(func(m *pubsubpb.Message) string {
		h := sha256.Sum256(m.GetData())
		return string(h[:])
	})
}

// connectDrivers connects b to a and waits until a's node at digest sees b, then for the mesh.
func connectDrivers(t *testing.T, a, b *waggleService, digest [4]byte) {
	t.Helper()
	require.NoError(t, b.s.host.Connect(t.Context(), peer.AddrInfo{ID: a.s.host.ID(), Addrs: a.s.host.Addrs()}))
	require.Eventually(t, func() bool {
		n := a.s.segmentDriver.node(digest)
		return n != nil && slices.Contains(n.Peers(), b.s.host.ID())
	}, 5*time.Second, 20*time.Millisecond, "the node did not see the peer")
	time.Sleep(2 * gossipSubHeartbeatInterval) // the mesh
}

// reached says whether w's accept hook ran on a segment of group within wait.
func reached(w *waggleService, group []byte, wait time.Duration) bool {
	for end := time.Now().Add(wait); ; time.Sleep(20 * time.Millisecond) {
		w.mu.Lock()
		n := w.groups[string(group)]
		w.mu.Unlock()
		if n > 0 || time.Now().After(end) {
			return n > 0
		}
	}
}

// randomTestGroup is a coded group of count segments of size bytes of random data, threshold of
// them needed: each segment's message stays about size bytes once compressed.
func randomTestGroup(t *testing.T, count, threshold, size int, seed byte) []*segments.SegmentMessage {
	t.Helper()
	hasher, err := segments.HasherByID(segments.HashSHA256)
	require.NoError(t, err)
	msg := make([]byte, threshold*size)
	_, err = rand.Read(msg)
	require.NoError(t, err)
	segs, err := segments.BuildCodedSegmentMessages(msg, size, count-threshold, hasher)
	require.NoError(t, err)
	require.NoError(t, segments.WithContext(segs, hasher, waggleTestSlot, bytes.Repeat([]byte{seed}, 32)))
	return segs
}

// TestBroadcastSegmentsNotSent: the node admits a group to its peer while the router refuses every
// write of one of its chunks (here each is over the router's message size limit, as a full queue
// refuses them): the publish is ErrSegmentsNotEnqueued, so that the caller sends the envelope whole,
// as the gossipsub path's router reported a batch no peer's queue took. A group of small segments
// after it goes out, to the same peer.
func TestBroadcastSegmentsNotSent(t *testing.T) {
	seacastGenesisConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100}))
	src, digest := driverPeer(t, pubsub.WithMaxMessageSize(4096))
	dst, _ := driverPeer(t)
	connectDrivers(t, src, dst, digest)

	big := randomTestGroup(t, 8, 4, 8192, 0xe6)
	require.ErrorIs(t, src.s.BroadcastSegments(t.Context(), big), ErrSegmentsNotEnqueued)
	require.Equal(t, false, reached(dst, big[0].Group, time.Second), "a chunk over the router's limit reached the peer")

	small := waggleTestGroup(t, 8, 4, 0xe7)
	require.NoError(t, src.s.BroadcastSegments(t.Context(), small))
	require.Equal(t, true, reached(dst, small[0].Group, 5*time.Second), "the small group did not reach the peer")
}

// TestBroadcastSegmentsRepublished: a payload group published again after its first publish put it
// out counts as sent: its chunks are not sent again, which the node would admit to no peer, and the
// caller does not send the payload whole.
func TestBroadcastSegmentsRepublished(t *testing.T) {
	seacastGenesisConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100}))
	src, digest := driverPeer(t)
	dst, _ := driverPeer(t)
	connectDrivers(t, src, dst, digest)

	group := waggleTestGroup(t, 8, 4, 0xea)
	require.NoError(t, src.s.BroadcastSegments(t.Context(), group))
	require.Equal(t, true, reached(dst, group[0].Group, 5*time.Second), "the group did not reach the peer")
	require.NoError(t, src.s.BroadcastSegments(t.Context(), group), "the group published again")
}

// TestSegmentGossipJoinPush: a peer that joins the mesh after a group went by, once the heartbeat's
// gossip no longer offers the group, is offered it on the graft (seacast.md §4.1's join_push, as the
// gossipsub path's router ran it), and its accept hook runs on the group's segments.
func TestSegmentGossipJoinPush(t *testing.T) {
	svcs, digest := driverServices(t, 2)
	src := svcs[0]
	group := waggleTestGroup(t, 8, 4, 0xe8)
	require.NoError(t, src.s.BroadcastSegments(t.Context(), group))
	require.Equal(t, true, reached(svcs[1], group[0].Group, 5*time.Second), "the group did not reach the first peer")
	// Past the heartbeat's gossip windows.
	time.Sleep(time.Duration(gossipSubMcacheGossip+2) * gossipSubHeartbeatInterval)

	late, _ := driverPeer(t)
	connectDrivers(t, src, late, digest)
	require.Equal(t, true, reached(late, group[0].Group, 5*time.Second), "the late peer was not offered the group on its graft")
}

// TestSegmentGossipPlaceFreedOnTheLoop: a publish frees its type's place once the router's loop took
// the group, before it waits for the router to take a chunk. While a group whose chunks the router
// refuses waits, the type's next group can take the place, and the waiting publish's release then
// leaves the new holder's place alone.
func TestSegmentGossipPlaceFreedOnTheLoop(t *testing.T) {
	seacastGenesisConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100}))
	src, digest := driverPeer(t, pubsub.WithMaxMessageSize(4096))
	dst, _ := driverPeer(t)
	connectDrivers(t, src, dst, digest)

	big := randomTestGroup(t, 8, 4, 8192, 0xe9)
	done := make(chan error, 1)
	go func() { done <- src.s.BroadcastSegments(t.Context(), big) }()
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("the publish returned before its deadline: %v", err)
	default:
	}
	n := src.s.segmentDriver.node(digest)
	release, ok := n.Reserve(seacast.TypePayload)
	require.Equal(t, true, ok, "the payload's place stayed taken while the group waited for the router")
	require.ErrorIs(t, <-done, ErrSegmentsNotEnqueued)
	_, ok = n.Reserve(seacast.TypePayload)
	require.Equal(t, false, ok, "the waiting publish's release freed the next holder's place")
	release()
}
