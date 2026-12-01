package p2p

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	mock "github.com/OffchainLabs/prysm/v7/beacon-chain/blockchain/testing"
	testDB "github.com/OffchainLabs/prysm/v7/beacon-chain/db/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/config/features"
	fieldparams "github.com/OffchainLabs/prysm/v7/config/fieldparams"
	"github.com/OffchainLabs/prysm/v7/config/params"
	leakybucket "github.com/OffchainLabs/prysm/v7/container/leaky-bucket"
	prysmnetwork "github.com/OffchainLabs/prysm/v7/network"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// seacastGloasConfig schedules every fork up to Gloas in the first epochs, so the fork schedule has
// a segment topic.
func seacastGloasConfig(t *testing.T) {
	cfg := params.MainnetTestConfig()
	if fieldparams.Preset == "minimal" {
		cfg = params.MinimalSpecConfig()
	}
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 1, 2
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 3, 4, 5, 6
	params.SetActiveTestCleanup(t, cfg)
}

// newRouter builds a gossipsub router on a fresh host with opts, and returns NewGossipSub's error.
func newRouter(t *testing.T, opts []pubsub.Option) error {
	_, err := newPubSub(t, opts)
	return err
}

func newPubSub(t *testing.T, opts []pubsub.Option) (*pubsub.PubSub, error) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return pubsub.NewGossipSub(ctx, h, opts...)
}

// TestSeacastWindowFollowsTheSlot checks that the node moves SEACAST's live window with the beacon
// slot: a group is noted at the clock's slot until the first advance, and at the slot last advanced to
// from then on, so that the type and the nodes read one clock; its record goes RecordSlots slots
// after its slot.
func TestSeacastWindowFollowsTheSlot(t *testing.T) {
	seacastGloasConfig(t)
	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100})
	defer reset()
	slot := params.BeaconConfig().SlotDuration()
	s := &Service{
		cfg:                   &Config{QueueSize: 600},
		genesisTime:           time.Now().Add(-10*slot - slot/2),
		genesisValidatorsRoot: make([]byte, 32),
	}
	opts, err := s.pubsubOptions()
	require.NoError(t, err)
	s.pubsub, err = newPubSub(t, opts)
	require.NoError(t, err)

	root := string(bytes.Repeat([]byte{7}, 32))
	topic, ok := s.segmentPayloadType.TopicOf(root)
	require.Equal(t, true, ok)
	require.Equal(t, true, isSegmentTopic(topic), topic)
	require.Equal(t, true, s.segmentPayloadType.NoteGroup(root, topic, 128, 64))
	seen, ok := s.segmentPayloadType.SlotOf(root)
	require.Equal(t, true, ok)
	require.Equal(t, uint64(10), seen)

	keep := s.segmentPayloadType.RecordSlots()
	s.seacastAdvance(11)
	s.seacastAdvance(10 + keep - 1)
	seen, ok = s.segmentPayloadType.SlotOf(root)
	require.Equal(t, true, ok, "a group's record dropped before its slots passed")
	require.Equal(t, uint64(10), seen)
	s.seacastAdvance(10 + keep)
	_, ok = s.segmentPayloadType.SlotOf(root)
	require.Equal(t, false, ok, "a group's record kept after its slots passed")

	// The clock moves three slots past the last advance before the ticker gives the slot: a group
	// whose first segment passes now is the last advance's slot's, not the clock's, so that no node
	// takes it for a group of a future slot.
	last := 10 + keep
	s.genesisTime = time.Now().Add(-time.Duration(last+3)*slot - slot/2) // lint:ignore uintcast -- a few slots.
	require.Equal(t, last+3, s.seacastCurrentSlot())
	fresh := string(bytes.Repeat([]byte{8}, 32))
	require.Equal(t, true, s.segmentPayloadType.NoteGroup(fresh, topic, 4, 2))
	seen, ok = s.segmentPayloadType.SlotOf(fresh)
	require.Equal(t, true, ok)
	require.Equal(t, last, seen)
}

// TestSeacastRouterOptions: with the segment flag on, the node's options build a router whose hooks
// claim the segment topics, with the payload type on SEACAST's path; a setting that breaks a condition
// stops startup; and with --seacast-waggle, or the flag off, the router runs without hooks.
func TestSeacastRouterOptions(t *testing.T) {
	seacastGloasConfig(t)

	t.Run("the node's options build a router with the hooks", func(t *testing.T) {
		reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100})
		defer reset()
		s := &Service{cfg: &Config{QueueSize: 600}}
		opts, err := s.pubsubOptions()
		require.NoError(t, err)
		require.NotNil(t, s.segmentPayloadType)
		require.NotNil(t, s.segmentDriver)
		require.Equal(t, (*segmentgossip.AggregateType)(nil), s.segmentAggregateType)
		require.NoError(t, newRouter(t, opts))
	})

	t.Run("the aggregates' flag adds their type, forward-all", func(t *testing.T) {
		reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, EnableSegmentedAggregateGossip: true, SeacastUplinkMbps: 100})
		defer reset()
		s := &Service{cfg: &Config{QueueSize: 600}}
		opts, err := s.pubsubOptions()
		require.NoError(t, err)
		require.NotNil(t, s.segmentDriver)
		require.NotNil(t, s.segmentAggregateType)
		require.Equal(t, segmentgossip.AggregateRuleForwardAll, s.segmentAggregateType.Rule())
		require.NoError(t, newRouter(t, opts))
	})

	t.Run("no uplink stops startup", func(t *testing.T) {
		reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true})
		defer reset()
		s := &Service{cfg: &Config{QueueSize: 600}}
		_, err := s.pubsubOptions()
		require.ErrorContains(t, "seacast-uplink-mbps", err)
		require.Equal(t, (*segmentgossip.PayloadType)(nil), s.segmentPayloadType)
		require.Equal(t, (*segmentDriver)(nil), s.segmentDriver)
	})

	t.Run("Waggle, no hooks", func(t *testing.T) {
		reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
		defer reset()
		s := &Service{cfg: &Config{QueueSize: 600}}
		opts, err := s.pubsubOptions()
		require.NoError(t, err)
		require.NotNil(t, s.segmentPayloadType)
		require.Equal(t, (*segmentDriver)(nil), s.segmentDriver)
		require.NoError(t, newRouter(t, opts))
	})

	t.Run("flag off, no path", func(t *testing.T) {
		s := &Service{cfg: &Config{QueueSize: 600}}
		opts, err := s.pubsubOptions()
		require.NoError(t, err)
		require.Equal(t, (*segmentgossip.PayloadType)(nil), s.segmentPayloadType)
		require.Equal(t, (*segmentDriver)(nil), s.segmentDriver)
		require.NoError(t, newRouter(t, opts))
	})
}

// TestSeacastSettingErrorClosesTheHost: a node whose segment setting stops startup closes the host it
// built before the check, so the host's port is free again.
func TestSeacastSettingErrorClosesTheHost(t *testing.T) {
	seacastGloasConfig(t)
	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true})
	defer reset()
	ip := prysmnetwork.IPAddr().String()
	l, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())

	_, err = NewService(t.Context(), &Config{
		StateNotifier: &mock.MockStateNotifier{}, DB: testDB.SetupDB(t), TCPPort: uint(port), // lint:ignore uintcast -- a port.
	})
	require.ErrorContains(t, "seacast-uplink-mbps", err)
	l, err = net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
	require.NoError(t, err, "the stopped node's host still holds its port")
	require.NoError(t, l.Close())
}

// TestSeacastSettingErrorStopsTheLimiter: a node whose segment setting stops startup also stops the IP
// limiter's prune goroutine, so repeated refusals leave none behind.
func TestSeacastSettingErrorStopsTheLimiter(t *testing.T) {
	seacastGloasConfig(t)
	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true})
	defer reset()
	db := testDB.SetupDB(t)
	prunes := func() int {
		buf := make([]byte, 1<<22)
		return strings.Count(string(buf[:runtime.Stack(buf, true)]), "(*Collector).PeriodicPrune.func1(")
	}
	before := prunes()
	// The count sees a limiter's goroutine.
	c := leakybucket.NewCollector(1, 1, time.Second, true)
	require.Equal(t, before+1, prunes(), "a new limiter's prune goroutine not counted")
	c.Free()
	for range 5 {
		_, err := NewService(t.Context(), &Config{StateNotifier: &mock.MockStateNotifier{}, DB: db})
		require.ErrorContains(t, "seacast-uplink-mbps", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for prunes() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	require.Equal(t, before, prunes(), "prune goroutines left by refused starts")
}
