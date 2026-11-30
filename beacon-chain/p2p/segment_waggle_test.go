package p2p

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	mock "github.com/OffchainLabs/prysm/v7/beacon-chain/blockchain/testing"
	testDB "github.com/OffchainLabs/prysm/v7/beacon-chain/db/testing"
	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	wconn "github.com/sukunrt/go-waggle/conn"
)

// TestSegmentsOnWaggleLeaveGossipsub: with --seacast-waggle, the subscription allowlist
// leaves the segment topic out while it keeps the envelope topic, the router gets no SEACAST
// options and still builds, and the payload type the Waggle node reads is made. Without an uplink
// the node does not start.
func TestSegmentsOnWaggleLeaveGossipsub(t *testing.T) {
	seacastGloasConfig(t)
	cfg := params.BeaconConfig()
	digest := params.ForkDigest(cfg.GloasForkEpoch)
	segmentTopic := fmt.Sprintf(ExecutionPayloadSegmentTopicFormat, digest) + (&Service{}).Encoding().ProtocolSuffix()
	envelopeTopic := fmt.Sprintf(ExecutionPayloadEnvelopeTopicFormat, digest) + (&Service{}).Encoding().ProtocolSuffix()

	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
	defer reset()
	filt := pubsub.NewAllowlistSubscriptionFilter((&Service{}).allTopicStrings()...)
	require.Equal(t, true, filt.CanSubscribe(envelopeTopic), "the envelope topic")
	require.Equal(t, false, filt.CanSubscribe(segmentTopic), "the segment topic")

	s := &Service{cfg: &Config{QueueSize: 600}}
	opts, err := s.pubsubOptions()
	require.NoError(t, err)
	require.NotNil(t, s.segmentPayloadType)
	require.Equal(t, true, s.seacastMetrics == nil, "the router got the SEACAST path")
	require.NoError(t, newRouter(t, opts))
	require.Equal(t, pubsub.DefaultGossipSubParams().MaxIHaveMessages, pubsubGossipParam().MaxIHaveMessages)

	reset2 := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true})
	defer reset2()
	s = &Service{cfg: &Config{QueueSize: 600}}
	_, err = s.pubsubOptions()
	require.ErrorContains(t, "seacast-uplink-mbps", err)
}

// TestSegmentWaggleTopic: the payload's Waggle topic is the fork digest's 4 bytes, then the
// segment topic's message name, as gattaca-com/pq-silver names its Waggle topics.
func TestSegmentWaggleTopic(t *testing.T) {
	require.Equal(t, "\xaa\xbb\xcc\xddexecution_payload_segment", segmentWaggleTopic([4]byte{0xaa, 0xbb, 0xcc, 0xdd}))
}

// TestWaggleOnTheHostOnlyWithTheFlag: without --seacast-waggle the host serves no
// /waggle/1.0; with it the host serves it until Stop.
func TestWaggleOnTheHostOnlyWithTheFlag(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	serves := func(s *Service) bool {
		return slices.Contains(s.host.Mux().Protocols(), protocol.ID(wconn.WaggleProtocolID))
	}

	db := testDB.SetupDB(t)
	s, err := NewService(t.Context(), &Config{StateNotifier: &mock.MockStateNotifier{}, DB: db})
	require.NoError(t, err)
	require.Equal(t, true, s.segmentWaggle == nil)
	require.Equal(t, false, serves(s), "/waggle/1.0 without the flag")
	require.NoError(t, s.Stop())

	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
	defer reset()
	s, err = NewService(t.Context(), &Config{StateNotifier: &mock.MockStateNotifier{}, DB: db})
	require.NoError(t, err)
	require.Equal(t, true, serves(s), "/waggle/1.0 with the flag")
	require.NoError(t, s.Stop())
	require.Equal(t, false, serves(s), "/waggle/1.0 after Stop")
}

// TestJoinSegmentWaggleNeedsTheFlag: a service without --seacast-waggle runs no node on Waggle.
func TestJoinSegmentWaggleNeedsTheFlag(t *testing.T) {
	s := &Service{}
	err := s.JoinSegmentWaggle([4]byte{1}, func(*ethpb.ExecutionPayloadSegment) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	})
	require.ErrorIs(t, err, errSegmentWaggleOff)
	s.LeaveSegmentWaggle([4]byte{1}) // a no-op
}

// waggleService is a p2p service with --seacast-waggle on a loopback host of its own, without a
// gossipsub router, and the accept hook its sync service would give it: a reassembler, as the
// payload's accept path verifies a segment, and the group noted when it opens.
type waggleService struct {
	s     *Service
	reasm *segments.Reassembler

	mu        sync.Mutex
	calls     map[uint32]int // the hook's runs, by index
	rejected  int
	completed int
}

func (w *waggleService) accept(pb *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult {
	seg, h, err := segments.FromProto(pb)
	if err != nil {
		return pubsub.ValidationReject
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls[seg.Index]++
	complete, err := w.reasm.Add(h, seg)
	if err != nil {
		w.rejected++
		return pubsub.ValidationReject
	}
	d := seg.Descriptor
	w.s.SegmentGroupSeen(bytesutil.ToBytes32(seg.Group), "waggle", int(d.Count), int(d.Required())) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	if complete != nil {
		w.completed++
	}
	return pubsub.ValidationAccept
}

func (w *waggleService) state() (completed, maxCalls, rejected int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.calls {
		maxCalls = max(maxCalls, c)
	}
	return w.completed, maxCalls, w.rejected
}

// TestBroadcastSegmentsOverWaggle: five services with --seacast-waggle on loopback hosts,
// fully connected, each running the payload's node at the current fork digest, with four links up
// before the publish. One service publishes a coded group of 66 segments, 33 of them needed, through
// BroadcastSegments. Every other service's accept hook completes the group once and runs on no index
// twice. No service has a gossipsub router, so a publish or a receive that reached gossipsub would
// panic.
func TestBroadcastSegmentsOverWaggle(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
	t.Cleanup(reset)
	const slot, count, threshold, size = 7, 66, 33, 1024
	genesis := time.Now().Add(-slot * params.BeaconConfig().SlotDuration())
	root := bytesutil.PadTo([]byte{'A'}, 32)

	svcs := make([]*waggleService, 5)
	var digest [4]byte
	for i := range svcs {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		s := &Service{cfg: &Config{QueueSize: 600}, ctx: ctx, cancel: cancel, host: h, genesisTime: genesis, genesisValidatorsRoot: root}
		_, err = s.pubsubOptions()
		require.NoError(t, err)
		s.segmentWaggle, err = newSegmentWaggle(h)
		require.NoError(t, err)
		t.Cleanup(func() {
			s.segmentWaggle.close()
			cancel()
			require.NoError(t, h.Close())
		})
		digest, err = s.currentForkDigest()
		require.NoError(t, err)
		reasm, err := segments.NewReassembler(segments.ReassemblerConfig{AllowUnauthenticated: true})
		require.NoError(t, err)
		svcs[i] = &waggleService{s: s, reasm: reasm, calls: map[uint32]int{}}
		require.NoError(t, s.JoinSegmentWaggle(digest, svcs[i].accept))
	}
	for i, a := range svcs {
		for _, b := range svcs[i+1:] {
			require.NoError(t, a.s.host.Connect(t.Context(), peer.AddrInfo{ID: b.s.host.ID(), Addrs: b.s.host.Addrs()}))
		}
	}
	require.Eventually(t, func() bool {
		for _, w := range svcs {
			if len(w.s.segmentWaggle.node(digest).Peers()) != len(svcs)-1 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "the links did not come up to 4 each")

	hasher, err := segments.HasherByID(segments.HashSHA256)
	require.NoError(t, err)
	msg := make([]byte, threshold*size)
	for i := range msg {
		msg[i] = byte(i * 7)
	}
	segs, err := segments.BuildCodedSegmentMessages(msg, size, count-threshold, hasher)
	require.NoError(t, err)
	require.NoError(t, segments.WithContext(segs, hasher, slot, root))
	require.Equal(t, count, len(segs))
	require.Equal(t, threshold, int(segs[0].Descriptor.Required()))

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
}
