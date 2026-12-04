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
	// counted is the rules the node and its writer applied, by name (seacast.CounterName).
	counted map[string]int64
	// What the node told: its faults, and those of them for a chunk level 1 rejected.
	faults, rejectedFaults atomic.Int64
	// slow is level 1's delay on each segment, in nanoseconds.
	slow atomic.Int64
}

func (n *waggleNode) verify(pb *ethpb.ExecutionPayloadSegment) segmentgossip.ChunkVerdict {
	seg, h, err := segments.FromProto(pb)
	if err != nil {
		return segmentgossip.ChunkReject
	}
	time.Sleep(time.Duration(n.slow.Load()))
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
// digests is shorter), all connected to each other. stop ends the nodes, then Waggle and the hosts;
// the test's cleanup calls it too, so a test that fails early leaves nothing running.
func waggleNetwork(t *testing.T, count int, digests ...[4]byte) ([]*waggleNode, func()) {
	t.Helper()
	return waggleNetworkWith(t, count, nil, digests...)
}

// waggleNetworkWith is waggleNetwork with set, where not nil, changing each node's WaggleConfig
// before the node starts.
func waggleNetworkWith(t *testing.T, count int, set func(*segmentgossip.WaggleConfig), digests ...[4]byte) ([]*waggleNode, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	nodes := make([]*waggleNode, count)
	stop := sync.OnceFunc(func() {
		cancel()
		wg.Wait()
		for _, n := range nodes {
			if n != nil {
				n.stop()
				n.w.Close()
				_ = n.h.Close()
			}
		}
	})
	t.Cleanup(stop)
	for i := range nodes {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		require.NoError(t, err)
		w := gw.NewWaggle(gw.WithOutboundSendStreams())
		unhook, err := wlibp2p.ConfigureHost(w, h)
		require.NoError(t, err)
		typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
			CurrentSlot: func() uint64 { return waggleSlot },
			UplinkMbps:  pathUpMbps,
		})
		reasm, err := segments.NewReassembler(segments.ReassemblerConfig{AllowUnauthenticated: true})
		require.NoError(t, err)
		wn := &waggleNode{h: h, w: w, stop: unhook, typ: typ, reasm: reasm,
			calls: map[uint32]int{}, accepted: map[uint32]bool{}, rejected: map[uint32]int{}, counted: map[string]int64{}}
		digest := waggleDigest
		if i < len(digests) {
			digest = digests[i]
		}
		cfg := segmentgossip.WaggleConfig{
			Digest:     digest,
			TopicName:  string(digest[:]) + waggleTopicID,
			Gossip:     waggleGossip(),
			Limits:     seacast.DefaultLimits,
			UplinkMbps: pathUpMbps,
			Verify:     wn.verify,
			Counted: func(c seacast.Counter) {
				wn.mu.Lock()
				defer wn.mu.Unlock()
				wn.counted[seacast.CounterName(c)]++
			},
			Events: func(e seacast.NodeEvent) {
				if e.Kind == seacast.EventFault {
					wn.faults.Add(1)
					if e.Fault == seacast.FaultChunkRejected {
						wn.rejectedFaults.Add(1)
					}
				}
			},
		}
		if set != nil {
			set(&cfg)
		}
		wn.n, err = segmentgossip.NewWaggleNode(h, w, typ, cfg)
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
	return nodes, stop
}

// waggleGossip is gossipsub's parameters as the p2p service sets them, at the path's heartbeat.
func waggleGossip() pubsub.GossipSubParams {
	g := pubsub.DefaultGossipSubParams()
	g.D, g.Dlo, g.Dhi = 8, 6, 12
	g.HeartbeatInterval, g.HistoryLength, g.HistoryGossip = pathHeartbeat, 6, 3
	return g
}

// awaitUpkeep gives the relations' upkeep two heartbeats before a publish. It is a delay: no
// relation is checked.
func awaitUpkeep() { time.Sleep(2 * pathHeartbeat) }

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
	res, err := src.n.Publish(context.Background(), pbs)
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

// TestWagglePayloadPath: five nodes on Waggle, fully connected, each with four links, and a setup
// delay of two heartbeats before the publish. A source publishes a real envelope's coded group, and
// every other node's level 1 completes it once; in the second after the last completion no node has
// run level 1 twice on an index. Once the nodes, Waggle and the hosts stop, the process's goroutines
// are back to what they were before.
func TestWagglePayloadPath(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	before := runtime.NumGoroutine()
	nodes, stop := waggleNetwork(t, waggleNodes)
	awaitLinks(t, nodes, waggleNodes-1)
	awaitUpkeep()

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

// TestWaggleBadChunk: the source's segment 7 carries a broken proof. A node that gets it rejects it,
// each copy it rejects is one FaultChunkRejected, no node accepts it, and every node still completes
// the group from the others. Whether a node forwards the copy it rejected is not checked here.
func TestWaggleBadChunk(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	nodes, stop := waggleNetwork(t, waggleNodes)
	defer stop()
	awaitLinks(t, nodes, waggleNodes-1)
	awaitUpkeep()

	publishWaggle(t, nodes[0], waggleGroup(t), func(pb *ethpb.ExecutionPayloadSegment) {
		if pb.Index == waggleBadSeg {
			pb.Proof[0] = append([]byte(nil), pb.Proof[0]...)
			pb.Proof[0][0] ^= 0xff
		}
	})
	awaitCompleted(t, nodes)
	time.Sleep(time.Second)
	stop() // the counts below are final
	rejections := 0
	for i, n := range nodes[1:] {
		completed, _, rejected, accepted := n.state()
		t.Logf("node %d: completed %d, rejected %v, faults %d, of them for a rejected chunk %d",
			i+1, completed, rejected, n.faults.Load(), n.rejectedFaults.Load())
		require.Equal(t, 1, completed, "node %d", i+1)
		require.Equal(t, false, accepted[waggleBadSeg], "node %d accepted the broken segment", i+1)
		mine := 0
		for idx, c := range rejected {
			require.Equal(t, uint32(waggleBadSeg), idx, "node %d rejected segment %d", i+1, idx)
			mine += c
		}
		require.Equal(t, int64(mine), n.rejectedFaults.Load(), "node %d: rejected copies and their faults differ", i+1)
		require.Equal(t, n.rejectedFaults.Load(), n.faults.Load(), "node %d: a fault of another kind", i+1)
		rejections += mine
	}
	require.Equal(t, true, rejections > 0, "no node got the broken segment")
}

// TestWaggleRepair: the source publishes only K of a coded group's segments, as a builder that
// withholds the rest would, and one node's level 1 takes 30 ms a segment, as on a slow link or a busy
// CPU, so that it is still short of K when the others decode. With RepairPush (--seacast-repair-push)
// every other node completes the group, the nodes that decoded push what they rebuilt (seacast.md
// §4.6's push_rebuilt), and segments the source never published reach a node's level 1: only a node
// that decoded the group has them. No node rejects a segment or reports a fault.
func TestWaggleRepair(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	nodes, stop := waggleNetworkWith(t, waggleNodes, func(c *segmentgossip.WaggleConfig) { c.RepairPush = true })
	defer stop()
	awaitLinks(t, nodes, waggleNodes-1)
	awaitUpkeep()
	nodes[len(nodes)-1].slow.Store(int64(30 * time.Millisecond))

	segs := waggleGroup(t)
	k := int(segs[0].Descriptor.Required()) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	require.Equal(t, true, k < len(segs), "the group is not coded")
	published := map[uint32]bool{}
	for _, s := range segs[:k] {
		published[s.Index] = true
	}
	publishWaggle(t, nodes[0], segs[:k], nil)
	awaitCompleted(t, nodes)
	time.Sleep(time.Second) // the repair pushes after the decodes
	stop()                  // the counts below are final
	withheld, pushes := 0, int64(0)
	for i, n := range nodes[1:] {
		completed, _, rejected, accepted := n.state()
		mine := 0
		for idx := range accepted {
			if !published[idx] {
				mine++
			}
		}
		dc := n.typ.Counts()
		n.mu.Lock()
		c := n.counted
		t.Logf("node %d: completed %d, indices accepted %d, of them withheld by the source %d, rejected %d, faults %d; decodes %d, failed %d; rebuilt %d, repaired groups %d, repair pushes %d, peers not short %d",
			i+1, completed, len(accepted), mine, len(rejected), n.faults.Load(), dc.Decodes.Load(), dc.Failed.Load(),
			c["CellRebuilt"], c["RepairGroup"], c["RepairPush"], c["RepairNotShort"])
		pushes += c["RepairPush"]
		n.mu.Unlock()
		require.Equal(t, 1, completed, "node %d", i+1)
		require.Equal(t, 0, len(rejected), "node %d", i+1)
		require.Equal(t, int64(0), n.faults.Load(), "node %d", i+1)
		withheld += mine
	}
	t.Logf("a group of %d segments, K %d: %d repair pushes, and %d of the withheld segments reached the nodes' level 1", len(segs), k, pushes, withheld)
	require.Equal(t, true, pushes > 0, "no node pushed what it rebuilt")
	require.Equal(t, true, withheld > 0, "no segment the source withheld reached a node")
}

// TestWaggleRepairOffered: TestWaggleRepair's withheld group with the nodes' default, the push of
// rebuilt chunks off. The nodes still decode and complete the group, none pushes what it rebuilt, and
// none rejects a segment or reports a fault. Every node here gets the K segments the source published,
// so none needs to ask for a rebuilt one; the log says how many withheld segments a node took all the
// same.
func TestWaggleRepairOffered(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	nodes, stop := waggleNetwork(t, waggleNodes)
	defer stop()
	awaitLinks(t, nodes, waggleNodes-1)
	awaitUpkeep()
	nodes[len(nodes)-1].slow.Store(int64(30 * time.Millisecond))

	segs := waggleGroup(t)
	k := int(segs[0].Descriptor.Required()) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	require.Equal(t, true, k < len(segs), "the group is not coded")
	published := map[uint32]bool{}
	for _, s := range segs[:k] {
		published[s.Index] = true
	}
	publishWaggle(t, nodes[0], segs[:k], nil)
	awaitCompleted(t, nodes)
	time.Sleep(time.Second) // a push would follow the decodes
	stop()                  // the counts below are final
	withheld, decodes := 0, int64(0)
	for i, n := range nodes[1:] {
		completed, _, rejected, accepted := n.state()
		mine := 0
		for idx := range accepted {
			if !published[idx] {
				mine++
			}
		}
		dc := n.typ.Counts()
		n.mu.Lock()
		c := n.counted
		t.Logf("node %d: completed %d, indices accepted %d, of them withheld by the source %d, rejected %d, faults %d; decodes %d, failed %d; repaired groups %d, repair pushes %d",
			i+1, completed, len(accepted), mine, len(rejected), n.faults.Load(), dc.Decodes.Load(), dc.Failed.Load(),
			c["RepairGroup"], c["RepairPush"])
		require.Equal(t, int64(0), c["RepairGroup"], "node %d counted a repaired group", i+1)
		require.Equal(t, int64(0), c["RepairPush"], "node %d pushed what it rebuilt", i+1)
		n.mu.Unlock()
		decodes += dc.Decodes.Load()
		require.Equal(t, 1, completed, "node %d", i+1)
		require.Equal(t, 0, len(rejected), "node %d", i+1)
		require.Equal(t, int64(0), n.faults.Load(), "node %d", i+1)
		withheld += mine
	}
	t.Logf("a group of %d segments, K %d: %d decodes, and %d of the withheld segments reached the nodes' level 1", len(segs), k, decodes, withheld)
	require.Equal(t, true, decodes > 0, "no node decoded the group")
}

// TestWaggleLinks: a node at another fork digest, connected to the others, has a link
// with each of them all the same. Waggle's outbound option opens a node's send stream for its own
// topic when a peer connects, whatever the peer subscribes to, so the link comes up; the peer then
// sends no JOIN on the topic, and the source, which pushes to the peers it has relations with, pushes
// to four of its five links. Which link it leaves out is not observed. A peer that disconnects loses
// its link soon after (the binding looks every Poll).
func TestWaggleLinks(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	other := [4]byte{0x01, 0x02, 0x03, 0x04}
	nodes, stop := waggleNetwork(t, waggleNodes+1, waggleDigest, waggleDigest, waggleDigest, waggleDigest, waggleDigest, other)
	defer stop()
	awaitLinks(t, nodes, waggleNodes)
	awaitUpkeep()

	res := publishWaggle(t, nodes[0], waggleGroup(t), nil)
	t.Logf("the source pushed to %d peers of its %d links", res.PeersAdmitted, len(nodes[0].n.Peers()))
	require.Equal(t, waggleNodes-1, res.PeersAdmitted, "the source pushed to more or fewer than its four relations")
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
}
