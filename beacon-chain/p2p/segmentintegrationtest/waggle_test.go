package segmentintegrationtest

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/verification/segmentauth"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	gw "github.com/sukunrt/go-waggle/waggle"
)

// The payload's chunks over Waggle: real libp2p hosts on loopback, each with go-waggle (the outbound
// option, as the beacon node sets it) and the payload's SEACAST node on it, as the p2p service runs
// them with --seacast-waggle. Level 1 is a reassembler, as the node's accept path verifies a segment.

const (
	waggleNodes   = 5
	waggleSlot    = 7
	waggleSettle  = 10 * time.Second
	wagglePoll    = 100 * time.Millisecond // the binding's default Poll
	waggleBadSeg  = 7
	waggleTopicID = "execution_payload_segment"
)

var waggleDigest = [4]byte{0xaa, 0xbb, 0xcc, 0xdd}

// waggleNode is one host and its payload node on Waggle, with what its level 1 saw.
type waggleNode struct {
	h     host.Host
	w     *gw.Waggle
	stop  func()
	n     *segmentgossip.WaggleNode
	typ   *segmentgossip.PayloadType
	reasm *segments.Reassembler

	mu        sync.Mutex
	calls     map[uint32]int // level 1's runs, by index
	accepted  map[uint32]bool
	rejected  map[uint32]int
	completed int
	faults    atomic.Int64
}

func (n *waggleNode) verify(pb *ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
	seg, h, err := segments.FromProto(pb)
	if err != nil {
		return segmentgossip.ChunkReject
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls[seg.Index]++
	complete, err := n.reasm.Add(h, seg)
	if err != nil {
		n.rejected[seg.Index]++
		return segmentgossip.ChunkReject
	}
	n.accepted[seg.Index] = true
	d := seg.Descriptor
	n.typ.NoteGroup(string(seg.Group), "waggle", int(d.Count), int(d.Required())) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	if complete != nil {
		n.completed++
	}
	return segmentgossip.ChunkAccept
}

func (n *waggleNode) state() (completed int, maxCalls int, rejected map[uint32]int, accepted map[uint32]bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range n.calls {
		maxCalls = max(maxCalls, c)
	}
	rejected = map[uint32]int{}
	for i, c := range n.rejected {
		rejected[i] = c
	}
	accepted = map[uint32]bool{}
	for i := range n.accepted {
		accepted[i] = true
	}
	return n.completed, maxCalls, rejected, accepted
}

// waggleNetwork starts count hosts, each with its node on Waggle at digests[i] (waggleDigest where
// digests is shorter), all connected to each other. stop ends the nodes, then Waggle and the hosts.
func waggleNetwork(t *testing.T, count int, digests ...[4]byte) ([]*waggleNode, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	nodes := make([]*waggleNode, count)
	for i := range nodes {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		require.NoError(t, err)
		w := gw.NewWaggle(gw.WithOutboundSendStreams())
		stop, err := wlibp2p.ConfigureHost(w, h)
		require.NoError(t, err)
		typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
			CurrentSlot: func() uint64 { return waggleSlot },
			UplinkMbps:  pathUpMbps,
		})
		reasm, err := segments.NewReassembler(segments.ReassemblerConfig{AllowUnauthenticated: true})
		require.NoError(t, err)
		wn := &waggleNode{h: h, w: w, stop: stop, typ: typ, reasm: reasm,
			calls: map[uint32]int{}, accepted: map[uint32]bool{}, rejected: map[uint32]int{}}
		digest := waggleDigest
		if i < len(digests) {
			digest = digests[i]
		}
		wn.n, err = segmentgossip.NewWaggleNode(h, w, typ, segmentgossip.WaggleConfig{
			Digest:    digest,
			TopicName: string(digest[:]) + waggleTopicID,
			Mesh:      segmentgossip.Mesh{D: 8, Dlo: 6, Dhi: 12},
			Heartbeat: pathHeartbeat,
			Limits:    pubsub.DefaultSeacastLimits,
			Verify:    wn.verify,
			Events: func(e seacast.NodeEvent) {
				if e.Kind == seacast.EventFault {
					wn.faults.Add(1)
				}
			},
		})
		require.NoError(t, err)
		wg.Go(func() { _ = wn.n.Run(ctx) })
		require.NoError(t, wn.n.AdvanceSlot(waggleSlot))
		nodes[i] = wn
	}
	for i, a := range nodes {
		for _, b := range nodes[i+1:] {
			require.NoError(t, a.h.Connect(context.Background(), peer.AddrInfo{ID: b.h.ID(), Addrs: b.h.Addrs()}))
		}
	}
	stop := func() {
		cancel()
		wg.Wait()
		for _, n := range nodes {
			n.stop()
			n.w.Close()
			_ = n.h.Close()
		}
	}
	return nodes, stop
}

// awaitLinks waits until each of nodes has want links up, and fails after a deadline.
func awaitLinks(t *testing.T, nodes []*waggleNode, want int) {
	t.Helper()
	for end := time.Now().Add(waggleSettle); ; {
		ok := true
		for _, n := range nodes {
			ok = ok && len(n.n.Peers()) == want
		}
		if ok {
			return
		}
		if time.Now().After(end) {
			for i, n := range nodes {
				t.Logf("node %d: %d links", i, len(n.n.Peers()))
			}
			t.Fatalf("the nodes' links did not come up to %d each", want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waggleGroup is a real envelope's coded group, as the publisher cuts it.
func waggleGroup(t *testing.T) []*segments.SegmentMessage {
	t.Helper()
	segs, err := segmentauth.SegmentMessagesForEnvelope(pathEnvelope(t, 128, 4096), segmentauth.DefaultParams())
	require.NoError(t, err)
	require.Equal(t, segments.VersionCoded, segs[0].Descriptor.Version)
	return segs
}

// publishWaggle publishes segs from src as the p2p service does: the group noted in the source's
// payload type, then every segment to its node.
func publishWaggle(t *testing.T, src *waggleNode, segs []*segments.SegmentMessage, corrupt func(*ethpb.ExecutionPayloadSegment)) seacast.PublishResult {
	t.Helper()
	d := segs[0].Descriptor
	src.typ.NoteGroup(string(segs[0].Group), "waggle", int(d.Count), int(d.Required())) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	pbs := make([]*ethpb.ExecutionPayloadSegment, len(segs))
	for i, s := range segs {
		pb, err := s.ToProto()
		require.NoError(t, err)
		if corrupt != nil {
			corrupt(pb)
		}
		pbs[i] = pb
	}
	res, err := src.n.Publish(pbs)
	require.NoError(t, err)
	require.Equal(t, false, res.Refused)
	require.Equal(t, true, res.PeersAdmitted > 0, "the source pushed to no peer")
	return res
}

// awaitCompleted waits until every node but the source completed the group, and fails after a
// deadline.
func awaitCompleted(t *testing.T, nodes []*waggleNode) {
	t.Helper()
	for end := time.Now().Add(waggleSettle); ; {
		done := 0
		for _, n := range nodes[1:] {
			if c, _, _, _ := n.state(); c > 0 {
				done++
			}
		}
		if done == len(nodes)-1 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d of %d nodes completed the group", done, len(nodes)-1)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestWagglePayloadPath: five nodes on Waggle, fully connected, each with four links before the
// publish. A source publishes a real envelope's coded group, and every other node's
// level 1 completes it once and runs on no index twice. Once the nodes, Waggle and the hosts stop,
// the goroutines are back to what they were before.
func TestWagglePayloadPath(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	before := runtime.NumGoroutine()
	nodes, stop := waggleNetwork(t, waggleNodes)
	awaitLinks(t, nodes, waggleNodes-1)

	segs := waggleGroup(t)
	d := segs[0].Descriptor
	t.Logf("a group of %d segments, K %d, on %d nodes", d.Count, d.Required(), len(nodes))
	publishWaggle(t, nodes[0], segs, nil)
	awaitCompleted(t, nodes)
	time.Sleep(time.Second) // what still flows after the last completion
	for i, n := range nodes[1:] {
		completed, maxCalls, rejected, accepted := n.state()
		t.Logf("node %d: completed %d, indices accepted %d, most runs on one index %d, rejected %d, faults %d",
			i+1, completed, len(accepted), maxCalls, len(rejected), n.faults.Load())
		require.Equal(t, 1, completed, "node %d", i+1)
		require.Equal(t, 1, maxCalls, "node %d ran level 1 twice on an index", i+1)
		require.Equal(t, 0, len(rejected), "node %d", i+1)
		require.Equal(t, int64(0), n.faults.Load(), "node %d", i+1)
	}

	stop()
	var after int
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if after = runtime.NumGoroutine(); after <= before {
			break
		}
	}
	t.Logf("goroutines: %d before, %d after the stop", before, after)
	require.Equal(t, true, after <= before, "%d goroutines before, %d after the stop", before, after)
}

// TestWaggleBadChunk: the source's segment 7 carries a broken proof. Every node that gets
// it rejects it, each rejection is one fault, no node accepts it, and every node still completes
// the group from the others.
func TestWaggleBadChunk(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	nodes, stop := waggleNetwork(t, waggleNodes)
	defer stop()
	awaitLinks(t, nodes, waggleNodes-1)

	publishWaggle(t, nodes[0], waggleGroup(t), func(pb *ethpb.ExecutionPayloadSegment) {
		if pb.Index == waggleBadSeg {
			pb.Proof[0] = append([]byte(nil), pb.Proof[0]...)
			pb.Proof[0][0] ^= 0xff
		}
	})
	awaitCompleted(t, nodes)
	time.Sleep(time.Second)
	rejections := 0
	for i, n := range nodes[1:] {
		completed, _, rejected, accepted := n.state()
		t.Logf("node %d: completed %d, rejected %v, faults %d", i+1, completed, rejected, n.faults.Load())
		require.Equal(t, 1, completed, "node %d", i+1)
		require.Equal(t, false, accepted[waggleBadSeg], "node %d accepted the broken segment", i+1)
		for idx, c := range rejected {
			require.Equal(t, uint32(waggleBadSeg), idx, "node %d rejected segment %d", i+1, idx)
			rejections += c
		}
		require.Equal(t, int64(len(rejected)), n.faults.Load(), "node %d: faults and rejections differ", i+1)
	}
	require.Equal(t, true, rejections > 0, "no node got the broken segment")
}

// TestWaggleLinks: a node at another fork digest, connected to the others, has a link
// with each of them all the same. Waggle's outbound option opens a node's send stream for its own
// topic when a peer connects, whatever the peer subscribes to, so the link comes up; the peer then
// sends no JOIN on the topic, and the source's pushes, which go to the peers it has relations with,
// skip it. A peer that disconnects loses its link at the binding's next look.
func TestWaggleLinks(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	other := [4]byte{0x01, 0x02, 0x03, 0x04}
	nodes, stop := waggleNetwork(t, waggleNodes+1, waggleDigest, waggleDigest, waggleDigest, waggleDigest, waggleDigest, other)
	defer stop()
	awaitLinks(t, nodes, waggleNodes)
	time.Sleep(2 * pathHeartbeat) // the relations' upkeep

	res := publishWaggle(t, nodes[0], waggleGroup(t), nil)
	t.Logf("the source pushed to %d peers of its %d links", res.PeersAdmitted, len(nodes[0].n.Peers()))
	require.Equal(t, waggleNodes-1, res.PeersAdmitted, "the source pushed to the node at another digest")
	awaitCompleted(t, nodes[:waggleNodes])

	a, b := nodes[1], nodes[2]
	start := time.Now()
	require.NoError(t, a.h.Network().ClosePeer(b.h.ID()))
	for {
		gone := true
		for _, p := range a.n.Peers() {
			gone = gone && p != b.h.ID()
		}
		if gone {
			break
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("the disconnected peer's link stayed up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	took := time.Since(start)
	t.Logf("the link went down %v after the disconnect (Poll %v)", took, wagglePoll)
	require.Equal(t, true, took <= wagglePoll+20*time.Millisecond, "the link went down after %v", took)
}
