package segmentintegrationtest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/encoder"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	gw "github.com/sukunrt/go-waggle/waggle"
)

// The payload on seacast-go's path: each node runs seacast-go's node through its gossipsub binding, attached to the
// node's router with the router hooks, and the binding claims the payload's topic. The phase matcher excludes the
// topic, so the phase path never runs it, and the fork's own SEACAST is not installed. The type sits at the fork's
// v2 setting (payload_seacast_test.go's seacastPayloadType), and the node at the same settings where seacast-go has
// them, at the gossipsub path's of payload-repair's production node where it has no counterpart in the fork.

// seacastGoKnob is SEGMENT_SEACASTGO_PAYLOAD, read once: 1 puts the payload on seacast-go's path; unset, the payload
// runs as before. Any other value is an error.
var seacastGoKnob = sync.OnceValues(func() (bool, error) {
	switch v := os.Getenv("SEGMENT_SEACASTGO_PAYLOAD"); v {
	case "":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("bad SEGMENT_SEACASTGO_PAYLOAD %q (want 1 or unset)", v)
	}
})

// seacastGoPayloadOn is the arm's knobs, the cell failing on a bad value: SEGMENT_SEACASTGO_PAYLOAD=1, or
// SEGMENT_SEACASTGO_WAGGLE=1, which runs the arm on the Waggle binding (payload_seacastgo_waggle_test.go).
func seacastGoPayloadOn(t *testing.T) bool {
	t.Helper()
	on, err := seacastGoKnob()
	if err != nil {
		t.Fatal(err)
	}
	onW, err := seacastGoWaggleKnob()
	if err != nil {
		t.Fatal(err)
	}
	return on || onW
}

// seacastGoPayloadSet is the knobs where nothing can fail: a bad value reads as unset here, and fails the cell where
// seacastGoPayloadOn reads it.
func seacastGoPayloadSet() bool {
	on, err := seacastGoKnob()
	onW, errW := seacastGoWaggleKnob()
	return (on || onW) && err == nil && errW == nil
}

// errSeacastGoUnattached is a node whose driver is not the router's hooks: the payload's topic would be no one's.
var errSeacastGoUnattached = errors.New("SEGMENT_SEACASTGO_PAYLOAD: seacast-go's payload type is not attached to the router")

// seacastGoTestUnattached is SEGMENT_TEST_SEACASTGO_UNATTACHED=1, test only: every node's driver is made and left
// unattached, so that a cell shows the arm fails with errSeacastGoUnattached rather than running the payload on
// another path.
func seacastGoTestUnattached() bool { return os.Getenv("SEGMENT_TEST_SEACASTGO_UNATTACHED") == "1" }

// seacastGoRefused is the knobs the arm cannot run with. The fork's SEACAST payload is the other path for the same
// topic. Some act on every RPC in a node's queue, the hooks' included: v0.5's E, the IDONTWANT prune, the control
// coalescing, the dispatch credits. The rest need the HAVE options, which the arm leaves out (structuredIDOpts),
// or replace the publish, which the arm does through the binding.
var seacastGoRefused = []string{
	"SEGMENT_SEACAST_PAYLOAD", "SEGMENT_V05", "SEGMENT_IDW_PRUNE", "SEGMENT_CONTROL_COALESCE",
	"SEGMENT_DISPATCH_CREDITS", "SEGMENT_DISPATCH_CREDITS_SOURCE", "SEGMENT_RARITY_DRAIN",
	"SEGMENT_ORIGIN_HAVE", "SEGMENT_SRC_HAVE", "SEGMENT_LINK_DISCLOSE", "SEGMENT_GROUP_PUSH", "SEGMENT_HAVE_PROJECT",
	"SEGMENT_HAVE_PAIR_ORDER", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_REBUILT", "SEGMENT_GOSSIP_PACE_HOSE",
	"SEGMENT_WARMUP", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER", "SEGMENT_PUBLISH_REPLAY",
	"SEGMENT_SRC_ADMIT", "SEGMENT_PUBLISH_MODE", "SEGMENT_SRC_PER_PEER",
}

// seacastGoCheckCell refuses a cell the arm cannot run: not the phase arm's base, the column proxy, a pair, a
// knob of seacastGoRefused, a fault injection (SEGMENT_FAIL_*, the queue size apart), or signed messages, which the
// binding does not carry.
func seacastGoCheckCell(t *testing.T, armName string, das, pair bool) {
	t.Helper()
	if armName != "phase" {
		t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD runs on the phase arm's base only (SEGMENT_ARMS=phase), not the %s arm", armName)
	}
	if das {
		t.Fatal("SEGMENT_SEACASTGO_PAYLOAD: the payload-only cell (run/pay.sh), not beside the columns")
	}
	if pair {
		t.Fatal("SEGMENT_SEACASTGO_PAYLOAD cannot run with SEGMENT_PAIR")
	}
	for _, k := range seacastGoRefused {
		if os.Getenv(k) != "" {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD cannot run with %s", k)
		}
	}
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "SEGMENT_FAIL_") && k != "SEGMENT_FAIL_QUEUE_SIZE" {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD cannot run with %s: no fault runs on seacast-go's node", k)
		}
	}
	if os.Getenv("SEGMENT_NO_SIGN") == "" {
		t.Fatal("SEGMENT_SEACASTGO_PAYLOAD needs SEGMENT_NO_SIGN: the binding's chunks carry no signature (StrictNoSign, no author)")
	}
}

// The binding's chunk form for the harness's segments: the descriptor's content encoding (production's
// SegmentDescriptor.Encoding) and the data of one chunk of the writers' window (production's CHUNK_BYTES), its
// window in bytes the uplink's RTT_REF + TARGET, and WINDOW_TIMEOUT; the fork's retry slack past the ask window
// (phaseforward.go's offer table); the pace's default ticks per heartbeat.
const (
	seacastGoEncodingRaw    = 0
	seacastGoEncodingSnappy = 1
	seacastGoChunkBytes     = 12000
	seacastGoWindowRTT      = 112*time.Millisecond + 20*time.Millisecond
	seacastGoRoomTimeout    = 500 * time.Millisecond
	seacastGoRetrySlack     = 5 * time.Millisecond
)

// seacastGoBeat is the node's heartbeat on gossipsub, as payload-repair's gossipsub node runs it: Waggle's without the
// relations' upkeep, since the router keeps the mesh.
var seacastGoBeat = []seacast.HeartbeatPhase{seacast.BeatLimits, seacast.BeatAge, seacast.BeatSweep, seacast.BeatGossip}

// seacastGoPath is the cell's state for the payload on seacast-go's path: each message's group with its chunks as
// the binding carries them, every node's driver, the rules it counted, the chunks it wrote, and its completions.
type seacastGoPath struct {
	n    int
	hb   time.Duration
	pace int // paced gossip's ticks per heartbeat (SEGMENT_GOSSIP_PACE); 0 for none
	// stripe makes every node a striping source (the binding's Stripe) under SEGMENT_A_PHASE_SRC_CONNS, as the
	// fork's v2 path widens a publisher's push candidates to every connected topic peer under it.
	stripe bool
	// stripeIgnored says SEGMENT_A_PHASE_SRC_CONNS was set on the Waggle arm, which has no stripe.
	stripeIgnored bool
	// waggle runs the arm on the Waggle binding (SEGMENT_SEACASTGO_WAGGLE), whose state w is.
	waggle bool
	w      *seacastGoWaggle
	// encoding is the descriptor's content encoding: snappy under SEGMENT_COMPRESS_FIRST.
	encoding byte
	// ctx ends the nodes' beats and the subscriptions' drains at the cell's end (stop). It is made on its first use,
	// inside the cell's bubble, as every channel a cell's goroutines wait on must be.
	ctxOnce sync.Once
	ctx     context.Context
	cancel  context.CancelFunc
	drivers []seacastGoDriver
	// offersOnly marks the nodes whose publish pushes nothing and offers every chunk (a source push degree of 0
	// with Config.SourceOffersPublish): their publish admits no peer, and publish doesn't count that a failure.
	offersOnly []bool
	paceOnce   []sync.Once
	ctrs       []seacastGoCounters
	// routerPath counts the payload's messages a subscription delivered: the router's own path ran them, which a
	// claimed topic never does.
	routerPath atomic.Int64
	// receipts is the hooks' RPCs' receipts at the horizon (takeReceipts).
	receipts seacastGoReceipts

	mu     sync.Mutex
	groups map[seacast.GroupID]*seacastGoGroup
	byMsg  map[int]seacast.GroupID
	// written is, per node and peer, the chunks written to the peer since the current message's publish.
	written []map[peer.ID]*seacastGoWritten
	// writtenTo is, per receiving peer, the chunks any node wrote to it since the current message's publish; again
	// counts the writes of a chunk the peer had been written before, and their data bytes. Every write is read on both
	// bindings (the hooks' receipts; Waggle's read count), so this is the chunks a node read again, on either.
	writtenTo         map[peer.ID]map[seacastGoChunkKey]bool
	again, againBytes int64
	// The current message's publisher and publish, from publish; srcWrites is the publisher's chunks written since,
	// by kind (seacastGoWriteKind) and by whether the peer had been written the chunk before (1) or not (0), and
	// srcLast each kind's last write.
	pubNode   int
	pubAt     time.Time
	srcWrites [seacastGoWriteKinds][2]int64
	srcLast   [seacastGoWriteKinds]time.Time
}

// The kinds of a chunk written, by its marks: a push (the node's own or a forward), an answer to an ask, a rebuilt
// chunk pushed as repair, anything else.
const (
	seacastGoWritePush = iota
	seacastGoWriteAnswer
	seacastGoWriteRepair
	seacastGoWriteOther
	seacastGoWriteKinds
)

// seacastGoWriteKind is the kind of a chunk written with marks.
func seacastGoWriteKind(marks seacast.ChunkMarks) int {
	switch {
	case marks&seacast.MarkRepair != 0:
		return seacastGoWriteRepair
	case marks&seacast.MarkSolicited != 0:
		return seacastGoWriteAnswer
	case marks&seacast.MarkPush != 0:
		return seacastGoWritePush
	}
	return seacastGoWriteOther
}

// seacastGoDriver is a node's driver on either binding.
type seacastGoDriver interface {
	Do(ctx context.Context, f func(n *seacast.Node[peer.ID], now time.Time)) error
	Publish(ctx context.Context, in seacast.PublishInput) (seacast.PublishResult, error)
}

// seacastGoWrite is one chunk a node wrote to a peer, as either binding tells of it: its item's marks and its data
// bytes.
type seacastGoWrite struct {
	key   seacastGoChunkKey
	marks seacast.ChunkMarks
	bytes int
}

// seacastGoReceipts is the RPCs the hooks queued with a receipt over every node's peers (OutboundStat's
// HookSends, HookReceipts, HookPending), the RPCs that left a queue with neither a write nor a receipt
// (sends - receipts - pending), and the nodes where some did.
type seacastGoReceipts struct {
	taken                          bool
	sends, receipts, pending, lost int64
	lostNodes                      int
}

// seacastGoCounters is one node's count of each rule its node and its writer applied (Config.Counted).
type seacastGoCounters [seacast.Counters]atomic.Int64

// seacastGoWritten is the chunks written to one peer and their data bytes, all and the rebuilt ones (MarkRepair).
type seacastGoWritten struct {
	chunks, bytes, repair, repairBytes int64
}

// seacastGoGroup is message m's group: its chunks by index, K, the chunks' data on gossipsub summed and the v2
// path's frames summed, and when each node's node completed it (EvCompleted), with a channel closed then. The
// channels are made on their first use, under the path's lock, inside the cell's bubble (doneLocked): the first
// message's group is noted before the bubble starts.
type seacastGoGroup struct {
	m         int
	chunks    []seacast.Chunk
	need      int
	wireBytes int
	v2Bytes   int
	completed []time.Time
	done      []chan struct{}
	pubAt     time.Time // the publish
	pubNode   int       // the publisher
}

func newSeacastGoPath(t *testing.T, n int) *seacastGoPath {
	t.Helper()
	p := &seacastGoPath{n: n, hb: meshParams().HeartbeatInterval, drivers: make([]seacastGoDriver, n),
		offersOnly: make([]bool, n), paceOnce: make([]sync.Once, n), ctrs: make([]seacastGoCounters, n),
		groups: map[seacast.GroupID]*seacastGoGroup{}, byMsg: map[int]seacast.GroupID{}}
	if v := os.Getenv("SEGMENT_GOSSIP_PACE"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_GOSSIP_PACE %q (want ticks per heartbeat >= 1)", v)
		}
		p.pace = k
	}
	if os.Getenv("SEGMENT_COMPRESS_FIRST") != "" {
		p.encoding = seacastGoEncodingSnappy
	}
	p.stripe = os.Getenv("SEGMENT_A_PHASE_SRC_CONNS") != ""
	if on, err := seacastGoWaggleKnob(); err == nil && on {
		// The gossipsub binding's Stripe has no counterpart on Waggle: the source pushes to its out-pushees, as the
		// devnets' Waggle node does, and the cell's stripe line says SEGMENT_A_PHASE_SRC_CONNS went unused.
		p.waggle, p.stripeIgnored, p.stripe = true, p.stripe, false
		p.w = &seacastGoWaggle{cfgs: make([]waggle.Config, n), ws: make([]*gw.Waggle, n), born: make([]time.Time, n), seed: meshGraphSeed(t),
			bindings: make([]*waggle.Binding, n), stops: make([]func(), n), seen: make([]map[seacastGoChunkKey]bool, n),
			reads: map[seacast.GroupID]*seacastGoReads{}}
		for i := range n {
			p.w.seen[i] = map[seacastGoChunkKey]bool{}
		}
	}
	return p
}

// context is the path's context, made on its first use.
func (p *seacastGoPath) context() context.Context {
	p.ctxOnce.Do(func() { p.ctx, p.cancel = context.WithCancel(context.Background()) })
	return p.ctx
}

// stop ends the nodes' beats and the subscriptions' drains, and on Waggle the bindings and go-waggle.
func (p *seacastGoPath) stop() {
	p.context()
	p.cancel()
	if p.waggle {
		p.stopWaggle()
	}
}

// doneLocked is the channel closed when node i completes g, made on its first use; p.mu is held.
func (g *seacastGoGroup) doneLocked(i int) chan struct{} {
	if g.done[i] == nil {
		g.done[i] = make(chan struct{})
	}
	return g.done[i]
}

// seacastGoHeader is the harness's descriptor as production's SegmentDescriptor in SSZ, wire.DescriptorLen bytes:
// the version, the hash, the content encoding (which the harness's canonical form leaves out), the count, the
// segment size, the total length and the root.
func seacastGoHeader(d *segments.Descriptor, encoding byte) ([]byte, error) {
	if len(d.Root) != 32 {
		return nil, fmt.Errorf("a descriptor root of %d bytes, want 32", len(d.Root))
	}
	h := make([]byte, 0, wire.DescriptorLen)
	h = append(h, d.Version, byte(d.HashID), encoding)
	h = binary.LittleEndian.AppendUint32(h, d.Count)
	h = binary.LittleEndian.AppendUint32(h, d.SegmentSize)
	h = binary.LittleEndian.AppendUint64(h, d.TotalLength)
	return append(h, d.Root...), nil
}

// seacastGoChunk is one of the arm's messages as seacast-go's payload chunk, as payload-repair's ChunkOfSegment makes
// it: the group the payload's with the structured prefix's group root for key, the slot (little-endian) and the
// block root for context, the descriptor for header, and the segment's proof, its steps in order, and data.
func seacastGoChunk(msg []byte, encoding byte) (seacast.Chunk, error) {
	seg := &ethpb.ExecutionPayloadSegment{}
	if err := (encoder.SszNetworkEncoder{}).DecodeGossip(msg, seg); err != nil {
		return seacast.Chunk{}, err
	}
	k, ok := parseSegPrefix(seg.Segment)
	if !ok {
		return seacast.Chunk{}, errors.New("no structured prefix: the chunk's group, slot and block root come from it (SEGMENT_STRUCTURED_IDS)")
	}
	sm, _, err := segments.UnmarshalSegmentMessage(seg.Segment[segIDPrefixLen:])
	if err != nil {
		return seacast.Chunk{}, err
	}
	if sm.Index != k.index {
		return seacast.Chunk{}, fmt.Errorf("the prefix names index %d, the segment %d", k.index, sm.Index)
	}
	header, err := seacastGoHeader(sm.Descriptor, encoding)
	if err != nil {
		return seacast.Chunk{}, err
	}
	var proof []byte
	for _, step := range sm.Proof {
		proof = append(proof, step...)
	}
	return seacast.Chunk{
		Group:   seacast.NewGroupID(seacast.TypePayload, k.group, 0),
		Index:   sm.Index,
		Context: append(binary.LittleEndian.AppendUint64(nil, k.slot), k.blockRoot[:]...),
		Header:  header,
		Proof:   proof,
		Data:    sm.Data,
	}, nil
}

// note records message m's group from its arm, chunk i at place i as the binding's publish takes them, and starts the
// writes' record afresh: the horizon reads the message's own.
func (p *seacastGoPath) note(t *testing.T, m int, arm wireArm) {
	t.Helper()
	g := &seacastGoGroup{m: m, need: arm.completeAt(), v2Bytes: arm.total,
		completed: make([]time.Time, p.n), done: make([]chan struct{}, p.n)}
	for i, b := range arm.msgs {
		c, err := seacastGoChunk(b, p.encoding)
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunk %d: %v", m, i, err)
		}
		if c.Index != uint32(i) { // lint:ignore uintcast -- an index below 256.
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunk at place %d has index %d", m, i, c.Index)
		}
		if len(g.chunks) > 0 && c.Group != g.chunks[0].Group {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunks name two groups", m)
		}
		enc, err := wire.Encode(c)
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d's chunk %d does not encode: %v", m, i, err)
		}
		g.wireBytes += len(enc) - 1 // the binding's message data: the encoding less its kind byte
		g.chunks = append(g.chunks, c)
	}
	if len(g.chunks) == 0 {
		t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: message %d has no chunks (the segmented arm)", m)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.groups[g.chunks[0].Group] = g
	p.byMsg[m] = g.chunks[0].Group
	p.written = make([]map[peer.ID]*seacastGoWritten, p.n)
	for i := range p.written {
		p.written[i] = map[peer.ID]*seacastGoWritten{}
	}
	p.writtenTo, p.again, p.againBytes = map[peer.ID]map[seacastGoChunkKey]bool{}, 0, 0
	p.pubAt, p.srcWrites, p.srcLast = time.Time{}, [seacastGoWriteKinds][2]int64{}, [seacastGoWriteKinds]time.Time{}
}

// group is g's record, nil before its message is noted.
func (p *seacastGoPath) group(g seacast.GroupID) *seacastGoGroup {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.groups[g]
}

// windowChunks is seacast-lite.md §7.1's W for an uplink of bps, in chunks of seacastGoChunkBytes: what the uplink
// sends in RTT_REF + TARGET, as payload-repair's Window (69 at 50 Mbps).
func windowChunks(bps int) int {
	return int(math.Ceil(float64(bps) / 8 * seacastGoRoomRTT().Seconds() / seacastGoChunkBytes))
}

// seacastGoRoomRTT is the round trip the writer room is sized for: seacastGoWindowRTT, or SEGMENT_SG_ROOM_RTT_MS=<ms>
// when set, to measure how much data a smaller room keeps in the writer's queue, where the cancel still reaches it.
func seacastGoRoomRTT() time.Duration {
	if ms, err := strconv.Atoi(os.Getenv("SEGMENT_SG_ROOM_RTT_MS")); err == nil && ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return seacastGoWindowRTT
}

// seacastGoRoomLine says the hose is off and what holds the hooks' data back instead: each node's writer room, as the
// hose's static line gives its windows (node 0, then the relays' range).
func seacastGoRoomLine(uplinks []int) string {
	if len(uplinks) == 0 {
		return "hose off (SEGMENT_SEACASTGO_PAYLOAD): no nodes"
	}
	lo, hi := math.MaxInt, 0
	for _, u := range uplinks[1:] {
		lo, hi = min(lo, windowChunks(u)), max(hi, windowChunks(u))
	}
	if lo > hi {
		lo = 0
	}
	return fmt.Sprintf("hose off (SEGMENT_SEACASTGO_PAYLOAD): seacast-go's writer room instead, round trip %v over %d-byte chunks: node 0 %d chunks, relays %d..%d, timeout %v",
		seacastGoRoomRTT(), seacastGoChunkBytes, windowChunks(uplinks[0]), lo, hi, seacastGoRoomTimeout)
}

// nodeConfig is node i's settings at push degree r: the fork's v2 values where seacast-go has the setting, and
// payload-repair's gossipsub node's for the rest (WaggleNodeConfig with JoinPush). The router keeps the mesh, which
// is the node's relations (the binding sets Relations off, JoinedByLink and KeepAsked on). Unlike the fork, a node
// doesn't push the chunks a decode rebuilds unless SEGMENT_SG_REPAIR_PUSH=1 (seacastGoPullKnobs).
func (p *seacastGoPath) nodeConfig(i, r, bps int) seacast.Config {
	pp := meshParams()
	maxIHave := 4096 // phasePubsubOptsMatch's raise, which the fork's v2 cells run with
	if v, err := strconv.Atoi(os.Getenv("SEGMENT_MAX_IHAVE_MESSAGES")); err == nil && v >= 1 {
		maxIHave = v
	}
	window := envDuration("SEGMENT_IWANT_DISCIPLINE_MS", 200*time.Millisecond)
	holdTTL := pp.HistoryLength + 1
	if p.hb > 0 {
		holdTTL = max(int(pubsub.TimeCacheDuration/p.hb)+1, holdTTL)
	}
	ctrs := &p.ctrs[i]
	cfg := seacast.Config{
		Duty:                    seacast.DutyForward,
		RNode:                   r,
		SourceR:                 r,
		JoinPush:                true,
		Paced:                   true,
		AskOnOffer:              true,
		Retry:                   true,
		LastResort:              true,
		IHaveLimits:             true,
		MaxIHaveMessages:        maxIHave,
		MaxIHaveLength:          pp.MaxIHaveLength,
		Retransmissions:         pp.GossipRetransmission,
		Gossip:                  true,
		DLazy:                   pp.Dlazy,
		GossipFactor:            pp.GossipFactor,
		GossipWindows:           pp.HistoryGossip,
		PacedGossip:             p.pace > 0,
		GossipOneEntry:          true,
		PaceSkipHeld:            true,
		PendingPerPeer:          pubsub.DefaultSeacastLimits.PendingPerPeer,
		LiveWindow:              pubsub.DefaultSeacastLimits.LiveWindow,
		HaveTTL:                 pp.IDontWantMessageTTL,
		HoldTTL:                 holdTTL,
		PushTTL:                 pp.HistoryLength,
		HostHeartbeat:           true,
		SenderInForward:         true,
		OwnFirst:                true,
		AckByHolding:            true,
		OutstandingBeforeParked: true,
		DiscardHoldings:         true,
		OfferGroupsPerPeer:      64,
		OfferTTL:                30 * time.Second,
		Window:                  window,
		RetrySlack:              seacastGoRetrySlack,
		Promise:                 envDuration("SEGMENT_IHAVE_PARK_PROMISE_MS", window*3/4),
		ParkTTL:                 envDuration("SEGMENT_IHAVE_PARK_TTL_MS", 30*time.Second),
		Heartbeat:               p.hb,
		DropTombstones:          true,
		Counted:                 func(c seacast.Counter) { ctrs[c].Add(1) },
	}
	seacastGoPullKnobs(&cfg, bps)
	return cfg
}

// seacastGoPullKnobs applies the proposed pull rules, each off unless its variable is set:
// SEGMENT_SG_ONE_ASK=1 keeps one ask of a group open at each peer (Config.OneAskPerPeer, W4's rule);
// SEGMENT_SG_ASK_CAP_H=<h> caps a group's new asks at K + h (Config.AskCap); SEGMENT_SG_SRC_OFFERS_PUBLISH=1 has the
// source offer its unpushed chunks at publish (Config.SourceOffersPublish). A node announces the chunks a decode
// rebuilds and serves them when asked, but doesn't push them (PushRebuilt off, payload-repair's announce-only repair);
// SEGMENT_SG_REPAIR_PUSH=1 pushes them to its peers short of the threshold (Config.PushRebuilt, seacast.md §4.6), and
// SEGMENT_SG_NO_REPAIR_PUSH=1, which earlier cells set when the push was the default, keeps it off over that;
// SEGMENT_SG_WINDOW_REF_MBPS=<ref> stretches the ask window of a node whose uplink bps is below ref Mbps by ref / its
// uplink, the promise left as set (spec §4.13's scaled window); SEGMENT_SG_CANCEL_CLAIMED=1 has the writer cancel every
// chunk queued to a peer whose holding claims the whole group (Config.CancelClaimed); SEGMENT_SG_SOURCE_R=<r> is the
// source's own push degree (Config.SourceR), so a source can push each chunk to r peers while the other nodes push at
// SEGMENT_A_PHASE_R, which may be 0 (announce and pull). A source at r 0 admits its publish to no peer; with
// SEGMENT_SG_SRC_OFFERS_PUBLISH=1 it offers every chunk instead, and publish accepts that (seacastGoPath.offersOnly).
// SEGMENT_SG_SOURCE_POOL_LINKS=1 has a source with its own relations (the Waggle arm) offer to every link, a source's
// choice (Config.SourcePoolLinks), where by default it offers to its out-pushees (seacast.md §4.7's source_pool).
// SEGMENT_SG_OFFER_GROUPS=<n> is the most groups whose offers a node keeps per peer (Config.OfferGroupsPerPeer): unset,
// nodeConfig's 64; 0, no bound. seacast-go counts every group a peer's offers named within OfferTTL, where the spec's
// MAX_PENDING_GROUPS counts only the groups not yet bound to an installed block (seacast-lite.md §8.2).
func seacastGoPullKnobs(cfg *seacast.Config, bps int) {
	if n, err := strconv.Atoi(os.Getenv("SEGMENT_SG_OFFER_GROUPS")); err == nil && n >= 0 {
		cfg.OfferGroupsPerPeer = n
	}
	if r, err := strconv.Atoi(os.Getenv("SEGMENT_SG_SOURCE_R")); err == nil && r > 0 {
		cfg.SourceR = r
	}
	cfg.OneAskPerPeer = os.Getenv("SEGMENT_SG_ONE_ASK") == "1"
	if h, err := strconv.Atoi(os.Getenv("SEGMENT_SG_ASK_CAP_H")); err == nil && h >= 0 {
		cfg.AskCap, cfg.AskCapH = true, h
	}
	cfg.SourceOffersPublish = os.Getenv("SEGMENT_SG_SRC_OFFERS_PUBLISH") == "1"
	cfg.CancelClaimed = os.Getenv("SEGMENT_SG_CANCEL_CLAIMED") == "1"
	cfg.SourcePoolLinks = os.Getenv("SEGMENT_SG_SOURCE_POOL_LINKS") == "1"
	cfg.PushRebuilt = os.Getenv("SEGMENT_SG_REPAIR_PUSH") == "1" && os.Getenv("SEGMENT_SG_NO_REPAIR_PUSH") != "1"
	if ref, err := strconv.Atoi(os.Getenv("SEGMENT_SG_WINDOW_REF_MBPS")); err == nil && ref > 0 && bps > 0 {
		if refBps := ref * simlibp2p.OneMbps; bps < refBps {
			cfg.Window = time.Duration(int64(cfg.Window) * int64(refBps) / int64(bps))
		}
	}
}

// pullLine says which of seacastGoPullKnobs' rules ran and what they counted over the run.
func (p *seacastGoPath) pullLine(t *testing.T) string {
	t.Helper()
	var cfg seacast.Config
	seacastGoPullKnobs(&cfg, 0)
	cfg.Window = envDuration("SEGMENT_IWANT_DISCIPLINE_MS", 200*time.Millisecond) // as nodeConfig, before any stretch
	cfg.Promise = envDuration("SEGMENT_IHAVE_PARK_PROMISE_MS", cfg.Window*3/4)
	groups := "" // said only when set, so that a run without it keeps its line
	if os.Getenv("SEGMENT_SG_OFFER_GROUPS") != "" {
		groups = fmt.Sprintf("offer groups per peer %d (SEGMENT_SG_OFFER_GROUPS, 0 no bound); ", cfg.OfferGroupsPerPeer)
	}
	return groups + fmt.Sprintf("seacast-go pull rules: one ask per peer %v, ask cap %v (h %d), source offers at publish %v, "+
		"push rebuilt %v, window reference %q Mbps, cancel claimed %v, source r %d, ask window %v, promise %v, source pool links %v; one-ask held %d, freed %d; "+
		"ask cap held %d, refilled %d; retries %d, promises broken %d, last resorts %d",
		cfg.OneAskPerPeer, cfg.AskCap, cfg.AskCapH, cfg.SourceOffersPublish, cfg.PushRebuilt, os.Getenv("SEGMENT_SG_WINDOW_REF_MBPS"),
		cfg.CancelClaimed, cfg.SourceR, cfg.Window, cfg.Promise, cfg.SourcePoolLinks, p.total(t, "OneAskHeld"), p.total(t, "OneAskFreed"), p.total(t, "AskCapHeld"), p.total(t, "AskCapRefill"),
		p.total(t, "Retry"), p.total(t, "PromiseBroken"), p.total(t, "LastResort"))
}

// opts makes node i's driver at push degree r, with uplink bps, and attaches it to the router as its hooks.
func (p *seacastGoPath) opts(i, r, bps int) []pubsub.Option {
	T := &seacastGoType{p: p}
	ctrs := &p.ctrs[i]
	var popped func(seacast.End, seacast.EntryItem, seacast.PopFate, time.Duration)
	if repairLateOn() {
		popped = func(_ seacast.End, it seacast.EntryItem, fate seacast.PopFate, waited time.Duration) {
			if it.Marks&seacast.MarkRepair != 0 {
				noteRepairPop(armPopFate(fate), 1, waited)
			}
		}
	}
	cfg := p.nodeConfig(i, r, bps)
	p.offersOnly[i] = cfg.SourceOffersPublish && cfg.SourceR == 0 && cfg.RNode == 0 // Publish's r: SourceR, else RNode
	// The writer as payload-repair's gossipsub node sets it, the projection at the fork's v2 fan-in: the fork reads the
	// type's ProjectFanIn of zero as one (seacast_project.go).
	wc := seacast.WriterConfig{Cancel: true, Rarest: true, Project: true, FanIn: 1, Need: T.Threshold,
		Counted: func(c seacast.Counter) { ctrs[c].Add(1) }, Popped: popped}
	if p.waggle {
		// SEGMENT_SEACASTGO_WAGGLE: the router runs no hooks; setup starts the binding on the host. The router is made
		// now, and its heartbeat's grid starts here (waggleFirstBeat).
		p.w.born[i] = time.Now()
		p.waggleOpts(i, cfg, wc, bps)
		return nil
	}
	d := gossipsub.New(gossipsub.Config{
		Node:        cfg,
		Writer:      wc,
		Registry:    seacastGoRegistry{T},
		Topics:      map[seacast.TypeID]string{seacast.TypePayload: segmentTopic()},
		KeyType:     seacast.TypePayload,
		RoomBytes:   windowChunks(bps) * seacastGoChunkBytes,
		RoomTimeout: seacastGoRoomTimeout,
		Events:      func(e seacast.NodeEvent) { p.event(i, e) },
		Written: func(to peer.ID, cs []gossipsub.WrittenChunk) {
			ws := make([]seacastGoWrite, len(cs))
			for k, c := range cs {
				ws[k] = seacastGoWrite{key: seacastGoChunkKey{c.Group, c.Index}, marks: c.Marks, bytes: c.Bytes}
			}
			p.wrote(i, to, ws)
		},
		Decode: true,
		Stripe: p.stripe,
	})
	p.drivers[i] = d
	if seacastGoTestUnattached() {
		return nil
	}
	return []pubsub.Option{pubsub.WithRouterHooks(&seacastGoHooks{Driver: d, p: p, i: i})}
}

// event records a node's completion of a group (check_completion's EvCompleted), on its router's loop.
func (p *seacastGoPath) event(i int, e seacast.NodeEvent) {
	if e.Kind != seacast.EventGroup || e.Event != seacast.EvCompleted {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.groups[e.Group]
	if g == nil || !g.completed[i].IsZero() {
		return
	}
	g.completed[i] = time.Now()
	close(g.doneLocked(i))
}

// wrote records the chunks a write of node i to peer to carried, on node i's router's loop, or on Waggle on its link's
// writer.
func (p *seacastGoPath) wrote(i int, to peer.ID, cs []seacastGoWrite) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.written == nil {
		return
	}
	w := p.written[i][to]
	if w == nil {
		w = &seacastGoWritten{}
		p.written[i][to] = w
	}
	seen := p.writtenTo[to]
	if seen == nil {
		seen = map[seacastGoChunkKey]bool{}
		p.writtenTo[to] = seen
	}
	src, now := i == p.pubNode && !p.pubAt.IsZero(), time.Now()
	rebuilt := 0
	for _, c := range cs {
		w.chunks++
		w.bytes += int64(c.bytes)
		again := seen[c.key]
		if again {
			p.again++
			p.againBytes += int64(c.bytes)
		}
		seen[c.key] = true
		if src {
			k, a := seacastGoWriteKind(c.marks), 0
			if again {
				a = 1
			}
			p.srcWrites[k][a]++
			p.srcLast[k] = now
		}
		if c.marks&seacast.MarkRepair != 0 {
			w.repair++
			w.repairBytes += int64(c.bytes)
			rebuilt++
		}
	}
	if rebuilt > 0 && repairLateOn() {
		noteRepairWrite(to, rebuilt, time.Now())
	}
}

// repairTo is the rebuilt chunks node i wrote to each peer since the message's publish, and their data bytes: the
// horizon's repair line reads them beside the fork's (OutboundStat.RepairFrames, RepairBytes).
func (p *seacastGoPath) repairTo(i int) map[peer.ID][2]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.written == nil {
		return nil
	}
	out := make(map[peer.ID][2]int64, len(p.written[i]))
	for to, w := range p.written[i] {
		if w.repair > 0 {
			out[to] = [2]int64{w.repair, w.repairBytes}
		}
	}
	return out
}

// beat runs node i's heartbeat on its router's: called from the router's heartbeat, on its loop, where Do must not be
// called, so the node's beat goes through Do from a goroutine of its own. From the first beat, paced gossip ticks
// every heartbeat over the pace, as the router's own does.
func (p *seacastGoPath) beat(i int, d *gossipsub.Driver) {
	go func() {
		_ = d.Do(p.context(), func(n *seacast.Node[peer.ID], now time.Time) {
			for _, phase := range seacastGoBeat {
				n.Heartbeat(now, phase)
			}
		})
	}()
	if p.pace > 0 {
		p.paceOnce[i].Do(func() { go p.paceLoop(d) })
	}
}

// paceLoop is the paced gossip's tick (BeatPace) until the cell ends or the router stops.
func (p *seacastGoPath) paceLoop(d *gossipsub.Driver) {
	ctx := p.context()
	tick := time.NewTicker(p.hb / time.Duration(p.pace))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		err := d.Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.Heartbeat(now, seacast.BeatPace) })
		if err != nil {
			return
		}
	}
}

// setup checks that every node's driver is its router's hooks, and drains every node's subscription to the topic,
// counting what it delivers: a claimed topic's messages go to the hooks, never to a subscription. The subscriptions
// stay, so that the binding takes each peer's subscription as its JOIN.
func (p *seacastGoPath) setup(t *testing.T, nw *simNetwork, subs []*pubsub.Subscription) {
	t.Helper()
	ctx := p.context()
	if p.waggle {
		// SEGMENT_SEACASTGO_WAGGLE: the bindings start here, on the hosts, with their links up both ways.
		p.setupWaggle(t, nw)
	}
	for i, d := range p.drivers {
		if d == nil {
			t.Fatalf("%v (node %d has no driver)", errSeacastGoUnattached, i)
		}
		err := d.Do(ctx, func(*seacast.Node[peer.ID], time.Time) {})
		if errors.Is(err, gossipsub.ErrNotAttached) {
			t.Fatalf("%v (node %d)", errSeacastGoUnattached, i)
		}
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_PAYLOAD: node %d's driver: %v", i, err)
		}
	}
	for _, sub := range subs {
		go func() {
			for {
				if _, err := sub.Next(ctx); err != nil {
					return
				}
				p.routerPath.Add(1)
			}
		}()
	}
}

// watch signals each node but the publisher once its node completes message m's group, at the completion's time.
func (p *seacastGoPath) watch(ctx context.Context, wg *sync.WaitGroup, m, pub int, start time.Time, signal func(int, time.Duration)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.groups[p.byMsg[m]]
	if g == nil {
		return // publish fails the cell
	}
	for i := range p.n {
		if i == pub {
			continue
		}
		done := g.doneLocked(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-done:
				p.mu.Lock()
				at := g.completed[i]
				p.mu.Unlock()
				signal(i, at.Sub(start))
			case <-ctx.Done():
			}
		}()
	}
}

// publish advances every node's slot to message m, as the driver advances the fork's routers (SeacastAdvanceSlot),
// and publishes the message's group at node pub through its driver.
func (p *seacastGoPath) publish(ctx context.Context, m, pub int) error {
	for i, d := range p.drivers {
		err := d.Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.AdvanceSlot(now, uint64(m)) }) // lint:ignore uintcast -- a small positive message number.
		if errors.Is(err, gossipsub.ErrNotAttached) {
			return fmt.Errorf("%w (node %d)", errSeacastGoUnattached, i)
		}
		if err != nil {
			return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: node %d's slot: %w", i, err)
		}
	}
	p.mu.Lock()
	g := p.groups[p.byMsg[m]]
	p.mu.Unlock()
	if g == nil {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d was never noted", m)
	}
	p.mu.Lock()
	p.pubNode, p.pubAt = pub, time.Now()
	g.pubNode, g.pubAt = pub, p.pubAt
	p.mu.Unlock()
	res, err := p.drivers[pub].Publish(ctx, seacast.PublishInput{Shards: g.chunks})
	if errors.Is(err, gossipsub.ErrNotAttached) {
		return fmt.Errorf("%w (the publisher, node %d)", errSeacastGoUnattached, pub)
	}
	if err != nil {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d's publish: %w", m, err)
	}
	if res.Refused {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d's publish refused (not one group's chunks by index)", m)
	}
	if res.PeersAdmitted == 0 && !p.offersOnly[pub] {
		return fmt.Errorf("SEGMENT_SEACASTGO_PAYLOAD: message %d's publish admitted to no peer", m)
	}
	return nil
}

// takeReceipts reads the hooks' RPCs' receipts from every node's queues, at the horizon: inside the cell, with every
// router up. The counts are the queues' own since the cell began; a peer's queue that went away takes its counts
// with it.
func (p *seacastGoPath) takeReceipts(nw *simNetwork) {
	r := seacastGoReceipts{taken: true}
	for _, ps := range nw.Pubsubs {
		var lost int64
		for _, s := range ps.OutboundStats() {
			r.sends += s.HookSends
			r.receipts += s.HookReceipts
			r.pending += s.HookPending
			lost += s.HookSends - s.HookReceipts - s.HookPending
		}
		r.lost += lost
		if lost != 0 {
			r.lostNodes++
		}
	}
	p.mu.Lock()
	p.receipts = r
	p.mu.Unlock()
	if p.waggle {
		p.takeWaggle()
	}
}

// seacastGoCounterIndex is each counter's index by its name.
var seacastGoCounterIndex = sync.OnceValue(func() map[string]int {
	m := make(map[string]int, seacast.Counters)
	for c := range seacast.Counters {
		m[seacast.CounterName(seacast.Counter(c))] = c
	}
	return m
})

// total is the counter named name summed over every node.
func (p *seacastGoPath) total(t *testing.T, name string) int64 {
	t.Helper()
	c, ok := seacastGoCounterIndex()[name]
	if !ok {
		t.Fatalf("seacast-go counts no %q", name)
	}
	var sum int64
	for i := range p.ctrs {
		sum += p.ctrs[i][c].Load()
	}
	return sum
}

// lines are the path's counters over the run, the check that the payload ran on the path, and message m's chunks on
// the wire. The check: chunks accepted on the path, and no payload message delivered by the router's own path (the
// refused JOINs of the fork's v2 line, a topic some other path still claims); a decode at K rebuilds the N - K
// chunks not received meanwhile, so far fewer means something marked them held before the decode installed.
func (p *seacastGoPath) lines(t *testing.T, m int) []string {
	t.Helper()
	accepted, refused := p.total(t, "Accept"), p.routerPath.Load()
	if accepted == 0 || refused != 0 {
		t.Errorf("SEGMENT_SEACASTGO_PAYLOAD: accepted on the path %d (want some), refused JOINs %d (want 0): the payload did not run on seacast-go's path",
			accepted, refused)
	}
	p.mu.Lock()
	g := p.groups[p.byMsg[m]]
	rc := p.receipts
	completed := 0
	for _, grp := range p.groups {
		for _, at := range grp.completed {
			if !at.IsZero() {
				completed++
			}
		}
	}
	again, againBytes := p.again, p.againBytes
	srcW, srcLast, pubNode, pubAt := p.srcWrites, p.srcLast, p.pubNode, p.pubAt
	var chunks, bytes, repair, repairBytes int64
	for _, per := range p.written {
		for _, w := range per {
			chunks += w.chunks
			bytes += w.bytes
			repair += w.repair
			repairBytes += w.repairBytes
		}
	}
	p.mu.Unlock()
	n, k := 128, 64
	if g != nil {
		n, k = len(g.chunks), g.need
	}
	decodes, rebuilt := p.total(t, "Decoded"), p.total(t, "CellRebuilt")
	if decodes > 0 && 2*rebuilt < decodes*int64(n-k) {
		t.Errorf("SEGMENT_SEACASTGO_PAYLOAD: %d cells rebuilt over %d decodes (want at least half of %d each): the decodes were pre-empted",
			rebuilt, decodes, n-k)
	}
	// Every RPC the hooks queue with a receipt gets it, at its write or as its queue closes: a queue step that drops one
	// leaves the binding's link to the peer busy for good. On Waggle no hook runs.
	if !p.waggle && (!rc.taken || rc.lost != 0 || rc.sends == 0) {
		t.Errorf("SEGMENT_SEACASTGO_PAYLOAD: the hooks' receipts at the horizon: taken %v, sends %d, receipts %d, pending %d, lost %d at %d nodes (want taken, sends above 0, none lost)",
			rc.taken, rc.sends, rc.receipts, rc.pending, rc.lost, rc.lostNodes)
	}
	out := []string{fmt.Sprintf("payload on seacast-go's path (SEGMENT_SEACASTGO_PAYLOAD=1): accepted %d, rejected %d, ignored %d, "+
		"refused JOINs %d (payload messages the router's own path delivered); JOINs by subscription %d, relations opened %d, "+
		"join pushes %d; forwards %d, offers %d, served %d (from store %d), holdings %d, duplicates acked %d, cancelled %d; "+
		"groups completed %d, decodes done %d failed %d, cells rebuilt %d, repair pushes %d; "+
		"the hooks' sends with a receipt at the horizon %d, receipts %d, pending %d, lost %d (at %d nodes)",
		accepted, p.total(t, "Rejected"), p.total(t, "Ignored"), refused, p.total(t, "Subscribed"), p.total(t, "RelationOpened"),
		p.total(t, "JoinPush"), p.total(t, "Forward"), p.total(t, "Offer"), p.total(t, "Serve"), p.total(t, "ServeStore"),
		p.total(t, "Holding"), p.total(t, "DupAcked"), p.total(t, "Cancelled"), completed, decodes, p.total(t, "DecodeFailed"),
		rebuilt, p.total(t, "RepairPush"), rc.sends, rc.receipts, rc.pending, rc.lost, rc.lostNodes)}
	out = append(out, p.pullLine(t))
	if p.waggle {
		out = append(out, p.waggleLines(t)...)
	}
	if g != nil {
		per := func(total, count int64) float64 {
			if count == 0 {
				return 0
			}
			return float64(total) / float64(count)
		}
		out = append(out, fmt.Sprintf("payload wire on seacast-go's path: chunks=%d need=%d data total=%d (%.1f a chunk), the v2 path's frames total=%d (%.1f a frame); "+
			"written since the publish %d chunks, %d data bytes (%.1f a chunk), of them rebuilt %d chunks, %d bytes",
			n, k, g.wireBytes, per(int64(g.wireBytes), int64(n)), g.v2Bytes, per(int64(g.v2Bytes), int64(n)),
			chunks, bytes, per(bytes, chunks), repair, repairBytes))
		out = append(out, fmt.Sprintf("seacast-go copies since the publish: written %d chunks, of them to a node written that chunk before %d (%d data bytes)",
			chunks, again, againBytes))
		after := func(at time.Time) string {
			if at.IsZero() || pubAt.IsZero() {
				return "-"
			}
			return at.Sub(pubAt).Round(time.Millisecond).String()
		}
		out = append(out, fmt.Sprintf("seacast-go source writes since the publish (node %d): pushes %d (to a node written it before %d), "+
			"answers %d (%d), repair %d (%d), other %d (%d); the last push %s, answer %s, repair %s after the publish",
			pubNode, srcW[seacastGoWritePush][0]+srcW[seacastGoWritePush][1], srcW[seacastGoWritePush][1],
			srcW[seacastGoWriteAnswer][0]+srcW[seacastGoWriteAnswer][1], srcW[seacastGoWriteAnswer][1],
			srcW[seacastGoWriteRepair][0]+srcW[seacastGoWriteRepair][1], srcW[seacastGoWriteRepair][1],
			srcW[seacastGoWriteOther][0]+srcW[seacastGoWriteOther][1], srcW[seacastGoWriteOther][1],
			after(srcLast[seacastGoWritePush]), after(srcLast[seacastGoWriteAnswer]), after(srcLast[seacastGoWriteRepair])))
		if p.waggle {
			out = append(out, p.waggleTimeline(m, g))
		}
	}
	return out
}

// seacastGoHooks is node i's driver as its router's hooks, the node's heartbeat on the router's.
type seacastGoHooks struct {
	*gossipsub.Driver
	p *seacastGoPath
	i int
}

// Heartbeat runs the node's heartbeat at the router's, at the node's own phase (gossipPaceOpts' initial delay).
func (h *seacastGoHooks) Heartbeat() {
	h.Driver.Heartbeat()
	h.p.beat(h.i, h.Driver)
}

// seacastGoRegistry is the node's one type, the payload's.
type seacastGoRegistry struct{ t *seacastGoType }

func (r seacastGoRegistry) Type(id seacast.TypeID) (seacast.ObjectType, bool) {
	if id != seacast.TypePayload {
		return nil, false
	}
	return r.t, true
}

// seacastGoType is the payload at the fork's v2 setting (payload_seacast_test.go's seacastPayloadType): N and K the
// arm's (128 and 64), level 1 accepting, its gate always open, its slot the message's number, and its decode an
// oracle that rebuilds the missing chunks from the published ones, at K and not later.
type seacastGoType struct{ p *seacastGoPath }

var (
	_ seacast.ObjectType   = (*seacastGoType)(nil)
	_ seacast.Decoder      = (*seacastGoType)(nil)
	_ seacast.DecodePolicy = (*seacastGoType)(nil)
	_ seacast.Slotted      = (*seacastGoType)(nil)
)

// IndexCount is the group's N, Threshold its K; before the group is known, the arm's.
func (s *seacastGoType) IndexCount(g seacast.GroupID) int {
	if grp := s.p.group(g); grp != nil {
		return len(grp.chunks)
	}
	return 128
}

func (s *seacastGoType) Threshold(g seacast.GroupID) int {
	if grp := s.p.group(g); grp != nil {
		return grp.need
	}
	return 64
}

func (*seacastGoType) Verify(seacast.Chunk) seacast.Verdict { return seacast.VerdictAccept }

func (*seacastGoType) Authenticable(seacast.GroupID) bool { return true }

// SlotOf is the group's message number, the slot every node advances to at the message's publish.
func (s *seacastGoType) SlotOf(g seacast.GroupID) (uint64, bool) {
	grp := s.p.group(g)
	if grp == nil {
		return 0, false
	}
	return uint64(grp.m), true // lint:ignore uintcast -- a small positive message number.
}

// Decode rebuilds the group's chunks the node does not hold, as published: the oracle's decode needs K of them held,
// and its object is the message's number.
func (s *seacastGoType) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	grp := s.p.group(g)
	have := make(map[uint32]bool, len(held))
	for _, c := range held {
		have[c.Index] = true
	}
	return func() seacast.DecodeResult {
		if grp == nil || len(have) < grp.need {
			return seacast.DecodeResult{Status: seacast.DecodeFailed}
		}
		var cells []seacast.IndexedChunk
		for i, c := range grp.chunks {
			if !have[uint32(i)] { // lint:ignore uintcast -- an index below 256.
				cells = append(cells, seacast.IndexedChunk{Index: uint32(i), Chunk: c}) // lint:ignore uintcast -- an index below 256.
			}
		}
		return seacast.DecodeResult{Status: seacast.DecodeDone, Cells: cells, Payload: grp.m}
	}
}

func (*seacastGoType) DecodeAtK(seacast.GroupID) bool { return true }

func (*seacastGoType) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }
