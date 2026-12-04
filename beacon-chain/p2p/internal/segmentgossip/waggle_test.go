package segmentgossip_test

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	gw "github.com/sukunrt/go-waggle/waggle"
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

// TestWaggleNodeConfig checks the Waggle node's settings against the router's, from gossipsub's
// parameters (here not their defaults), the heartbeat's and the pace's phase lists, the ask window
// below 50 Mbps, the room in bytes, and the writer's switches.
func TestWaggleNodeConfig(t *testing.T) {
	typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{UplinkMbps: 50})
	g := pubsub.DefaultGossipSubParams()
	g.D, g.Dlo, g.Dhi = 8, 6, 12
	g.HeartbeatInterval, g.HistoryLength, g.HistoryGossip = 700*time.Millisecond, 6, 3
	g.IDontWantMessageTTL, g.Dlazy, g.GossipFactor, g.MaxIHaveLength, g.GossipRetransmission = 5, 7, 0.3, 4000, 4
	at := func(mbps int) seacast.Config {
		return segmentgossip.WaggleNodeConfig(typ.Params(), segmentgossip.WaggleConfig{Gossip: g, UplinkMbps: mbps})
	}
	c := at(50)
	require.Equal(t, true, c.HostHeartbeat)
	require.Equal(t, 700*time.Millisecond, c.Heartbeat)
	// The router's order: its limits, ageing and sweep, its mesh's upkeep, then its gossip.
	beat := []seacast.HeartbeatPhase{seacast.BeatLimits, seacast.BeatAge, seacast.BeatSweep, seacast.BeatRelations, seacast.BeatGossip}
	require.Equal(t, true, slices.Equal(beat, segmentgossip.WaggleBeat), "the heartbeat's phases %v", segmentgossip.WaggleBeat)
	require.Equal(t, true, slices.Equal([]seacast.HeartbeatPhase{seacast.BeatPace}, segmentgossip.WagglePace), "the pace tick's phases %v", segmentgossip.WagglePace)
	require.Equal(t, 5, c.HaveTTL)
	require.Equal(t, 6, c.PushTTL)
	require.Equal(t, max(int(pubsub.TimeCacheDuration/g.HeartbeatInterval)+1, 7), c.HoldTTL)
	require.Equal(t, 64, c.OfferGroupsPerPeer)
	require.Equal(t, 30*time.Second, c.OfferTTL)
	require.Equal(t, segmentgossip.MaxIHaveMessages, c.MaxIHaveMessages)
	require.Equal(t, 4000, c.MaxIHaveLength)
	require.Equal(t, 4, c.Retransmissions)
	require.Equal(t, 7, c.DLazy)
	require.Equal(t, 0.3, c.GossipFactor)
	require.Equal(t, 3, c.GossipWindows)
	require.Equal(t, true, c.Gossip && c.PacedGossip && c.GossipOneEntry && c.PaceSkipHeld)
	require.Equal(t, true, c.IHaveLimits && c.LastResort && c.DiscardHoldings && c.OwnFirst)
	require.Equal(t, true, c.SenderInForward && c.AckByHolding && c.OutstandingBeforeParked)
	require.Equal(t, false, c.JoinPush || c.JoinedByLink || c.ForwardPerID)
	// By default the node announces what a decode rebuilt and pushes none of it; RepairPush turns
	// the push on, and nothing else.
	require.Equal(t, false, c.PushRebuilt)
	require.Equal(t, true, c.DropTombstones)
	rp := segmentgossip.WaggleNodeConfig(typ.Params(), segmentgossip.WaggleConfig{Gossip: g, UplinkMbps: 50, RepairPush: true})
	require.Equal(t, true, rp.PushRebuilt)
	rp.PushRebuilt = false
	require.DeepEqual(t, c, rp)
	require.Equal(t, 200*time.Millisecond, c.Window)
	require.Equal(t, 200*time.Millisecond, at(100).Window)
	require.Equal(t, time.Second, at(10).Window)
	// 50 Mbps for RTT_REF + TARGET (132 ms) is 825,000 bytes: 69 chunks of 12,000 bytes.
	require.Equal(t, 828_000, segmentgossip.WaggleRoomBytes(50))

	w := segmentgossip.WaggleWriterOf(typ)
	require.Equal(t, true, w.Cancel && w.Rarest && w.Project)
	require.Equal(t, 2, w.FanIn)
	require.NotNil(t, w.Need)
}

// TestWaggleTypeVerify: level 1 is the accept path's verdict. A chunk the accept path ignores is
// ignored by the node (VerdictIgnore), each verdict from one run of the accept path. A chunk that is
// not a payload segment is rejected without it.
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

	require.Equal(t, seacast.VerdictIgnore, x.Verify(c))
	require.Equal(t, 1, calls)
	require.Equal(t, seacast.VerdictIgnore, x.Verify(c), "a later copy")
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

// TestWaggleTypeVerifyConcurrent: level 1 may run off the node's goroutine, several checks at once
// (the gossipsub driver's Validators). Each check of an ignored copy runs the accept path and ignores
// the copy, with no state shared between the checks.
func TestWaggleTypeVerifyConcurrent(t *testing.T) {
	typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
		CurrentSlot: func() uint64 { return 1 }, UplinkMbps: 50,
	})
	var calls atomic.Int32
	x := segmentgossip.WaggleTypeOf(typ, func(*ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
		calls.Add(1)
		return segmentgossip.ChunkIgnore
	})
	c, err := segmentgossip.ChunkOfSegment(testSegment())
	require.NoError(t, err)

	const copies = 8
	var wg sync.WaitGroup
	verdicts := make([][2]seacast.Verdict, copies)
	for i := range copies {
		ci := c
		ci.Data = append([]byte(nil), c.Data...)
		wg.Go(func() {
			verdicts[i] = [2]seacast.Verdict{x.Verify(ci), x.Verify(ci)}
		})
	}
	wg.Wait()
	for i, v := range verdicts {
		require.Equal(t, [2]seacast.Verdict{seacast.VerdictIgnore, seacast.VerdictIgnore}, v, "copy %d", i)
	}
	require.Equal(t, int32(2*copies), calls.Load(), "the accept path's runs for %d copies, checked twice each", copies)
}

// TestWagglePublishGivesUp: a publish whose context ends while the node's goroutine is busy returns
// at its deadline with the context's error, not once the goroutine is free, and the node never
// publishes the group.
func TestWagglePublishGivesUp(t *testing.T) {
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	w := gw.NewWaggle(gw.WithOutboundSendStreams())
	stop, err := wlibp2p.ConfigureHost(w, h)
	require.NoError(t, err)
	t.Cleanup(func() {
		stop()
		w.Close()
	})
	typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
		UplinkMbps:   50,
		CurrentSlot:  func() uint64 { return 0 },
		CurrentTopic: func() string { return "t" },
	})
	var verified atomic.Int32
	n, err := segmentgossip.NewWaggleNode(h, w, typ, segmentgossip.WaggleConfig{
		TopicName:  "t",
		Gossip:     pubsub.DefaultGossipSubParams(),
		UplinkMbps: 50,
		Verify: func(*ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
			verified.Add(1)
			return segmentgossip.ChunkAccept
		},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		_ = n.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-ran
	})

	// The node's goroutine is freed after 2 s, or at the cleanup, before the node stops.
	release := segmentgossip.HoldLoop(n)
	var once sync.Once
	free := func() { once.Do(release) }
	t.Cleanup(free)
	time.AfterFunc(2*time.Second, free)
	pctx, pcancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer pcancel()
	start := time.Now()
	res, err := n.Publish(pctx, []*ethpb.ExecutionPayloadSegment{testSegment()})
	took := time.Since(start)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, seacast.PublishResult{}, res)
	require.Equal(t, true, took < time.Second, "the publish returned after %v, while the node was busy", took)
}
