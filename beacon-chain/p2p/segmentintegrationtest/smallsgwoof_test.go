package segmentintegrationtest

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/libp2p/go-libp2p/core/peer"
)

// SMSG_SG_WOOF=1 runs the aggregates on seacast-go configured as WOOF: seacast-rs's preset for a type disseminated as
// EIP-8529 recommends (TypeParams::woof at seacast-rs 93308e55c1), with pq-silver's claim and rule as the aggregates
// have them on seacast-go (smallsgagg_test.go). It is dn2's network 3, "SEACAST configured as WOOF (seacast-rs's
// preset, as Silver runs it)". It needs SMSG_SG_KINDS=aggregates alone,
// so every other kind keeps its own path, and the aggregates' shape 64+0 in SMSG_SEG_SHAPES (EIP-8529's
// TOTAL_PROOF_CHUNKS, no code). Each node's binding runs the aggregates alone without relations, so that every topic
// peer is joined and in the relation (seacast.Config.LoneType), with smallSGWoofConfig's node settings and the
// writer's SendOnce; the rest is the Waggle arm's. The arm checks its own rules as it runs (smallSGWoofDiag).
//
// SMSG_SG_WOOF_PUSH_PHASE_MS=<ms> and SMSG_SG_WOOF_REQUEST_DELAY_MS=<ms> make it dn2's network 2 (KW1's timings, 250
// and 100): EIP-8529's PUSH_PHASE, within which a relay pushes each chunk it forwards to 2 peers (R_NODE 2), counted
// from its first chunk of the group, and REQUEST_DELAY, before which a node asks for no chunk of a group it learned of
// (seacast.Config.PushPhase and StartDelay). Each is a whole number of milliseconds >= 0,
// zero unset (network 3's), and needs SMSG_SG_WOOF=1 (smallSGWoofTimings).

// smallSGWoofChunks is EIP-8529's TOTAL_PROOF_CHUNKS, and smallSGWoofShape the aggregates' shape under SMSG_SG_WOOF:
// those chunks, no parity.
const smallSGWoofChunks = 64

var smallSGWoofShape = groupShape{k: smallSGWoofChunks}

// smallSGWoofRefused is the knobs a WOOF cell refuses: each is an opt-in that sets what the arm fixes (the writer's
// fan-in, the source's striping, and the Q6 arm's pull rules), or, SEGMENT_SG_ROOM_RTT_MS, the writer room, which the
// arm keeps at the Waggle arm's (seacastGoWindowRTT). It holds every SEGMENT_SG_ knob the package reads
// (TestSmallSGWoofRefusesEverySGKnob). The variables the kit sets on every line of the arm it runs, for the fork's
// router too (SEGMENT_IWANT_DISCIPLINE_MS, SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS and
// SEGMENT_MAX_IHAVE_MESSAGES), are not refused: smallSGWoofConfig sets over what they give seacast-go's nodes.
var smallSGWoofRefused = []string{"SMSG_SG_FANIN", "SMSG_SG_STRIPE_MBPS", "SEGMENT_SG_OFFER_GROUPS", "SEGMENT_SG_SOURCE_R",
	"SEGMENT_SG_ONE_ASK", "SEGMENT_SG_ASK_CAP_H", "SEGMENT_SG_SRC_OFFERS_PUBLISH", "SEGMENT_SG_CANCEL_CLAIMED",
	"SEGMENT_SG_SOURCE_POOL_LINKS", "SEGMENT_SG_REPAIR_PUSH", "SEGMENT_SG_NO_REPAIR_PUSH", "SEGMENT_SG_WINDOW_REF_MBPS",
	"SEGMENT_SG_ROOM_RTT_MS"}

// smallSGWoofTimeout and smallSGWoofPerByte are EIP-8529's REQUEST_TIMEOUT and REQUEST_TIMEOUT_PER_BYTE.
// smallSGWoofChunkCeiling is the chunk size pq-silver gives seacast-rs's TypeParams::woof for the aggregates: its
// plain chunking's longest chunk, MAX_STARK_PROOF_SIZE (2^20 B, consensus-specs pq) / 64 (pq-silver ccd79d8873,
// crates/gossip/src/handler/seacast/mod.rs:501 and woof.rs:70-73).
const (
	smallSGWoofTimeout      = 500 * time.Millisecond
	smallSGWoofPerByte      = 16 * time.Microsecond
	smallSGWoofChunkCeiling = (1 << 20) / smallSGWoofChunks
)

// smallSGWoofFromEnv reads SMSG_SG_WOOF into cfg.sgWoof once SMSG_SG_KINDS (names) is read, the timings into
// cfg.sgWoofPush and cfg.sgWoofDelay, and SMSG_WOOF_ENGINE into cfg.sgSukun, and refuses a WOOF cell that
// smallSGWoofCheck, smallSGWoofTimings or smallSGSukunCheck refuses.
func smallSGWoofFromEnv(t *testing.T, cfg *smallConfig, names string) {
	t.Helper()
	on, err := smallSGWoofCheck(os.Getenv, cfg.sgKinds, names)
	if err != nil {
		t.Fatal(err)
	}
	times, err := smallSGWoofTimings(os.Getenv, on)
	if err != nil {
		t.Fatal(err)
	}
	sukun, err := smallSGSukunCheck(os.Getenv, on)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := smallSGSukunStopCheck(os.Getenv, sukun)
	if err != nil {
		t.Fatal(err)
	}
	cfg.sgWoof, cfg.sgWoofPush, cfg.sgWoofDelay, cfg.sgSukun, cfg.sgSukunStop = on, times.push, times.delay, sukun, stop
}

// smallSGWoofTimes is network 2's timings: EIP-8529's PUSH_PHASE (push) and REQUEST_DELAY (delay). Zero is network 3's.
type smallSGWoofTimes struct{ push, delay time.Duration }

// set says whether either timing is set.
func (w smallSGWoofTimes) set() bool { return w.push > 0 || w.delay > 0 }

// smallSGWoofTimings reads SMSG_SG_WOOF_PUSH_PHASE_MS and SMSG_SG_WOOF_REQUEST_DELAY_MS through getenv, with woof
// whether SMSG_SG_WOOF is on: each a whole number of milliseconds >= 0, zero unset. Either set without the WOOF arm is
// refused.
func smallSGWoofTimings(getenv func(string) string, woof bool) (smallSGWoofTimes, error) {
	var w smallSGWoofTimes
	for _, s := range []struct {
		name string
		to   *time.Duration
	}{{"SMSG_SG_WOOF_PUSH_PHASE_MS", &w.push}, {"SMSG_SG_WOOF_REQUEST_DELAY_MS", &w.delay}} {
		v := getenv(s.name)
		if v == "" {
			continue
		}
		if !woof {
			return smallSGWoofTimes{}, fmt.Errorf("%s is a setting of the WOOF arm, and needs SMSG_SG_WOOF=1", s.name)
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return smallSGWoofTimes{}, fmt.Errorf("bad %s %q (want milliseconds, a whole number >= 0)", s.name, v)
		}
		*s.to = time.Duration(n) * time.Millisecond
	}
	return w, nil
}

// smallSGWoofCheck reads SMSG_SG_WOOF through getenv, with kinds the cell's seacast-go kinds (SMSG_SG_KINDS, names):
// whether it is on, or why the cell can't run with it: a value other than 1, a kind other than the aggregates, or a
// knob of smallSGWoofRefused.
func smallSGWoofCheck(getenv func(string) string, kinds map[string]bool, names string) (bool, error) {
	switch v := getenv("SMSG_SG_WOOF"); v {
	case "":
		return false, nil
	case "1":
	default:
		return false, fmt.Errorf("bad SMSG_SG_WOOF %q (want 1, or unset)", v)
	}
	if len(kinds) != 1 || !kinds["aggregates"] {
		return false, fmt.Errorf("SMSG_SG_WOOF runs the aggregates alone on seacast-go; SMSG_SG_KINDS is %q", names)
	}
	for _, k := range smallSGWoofRefused {
		if getenv(k) != "" {
			return false, fmt.Errorf("SMSG_SG_WOOF cannot run with %s: the WOOF arm fixes what it sets", k)
		}
	}
	return true, nil
}

// smallSGWoofWindow is the WOOF preset's ask window and promise for chunks of at most chunkBytes data bytes:
// REQUEST_TIMEOUT and REQUEST_TIMEOUT_PER_BYTE for each byte (seacast-rs's ask_window). The arm takes it at
// smallSGWoofChunkCeiling, as pq-silver does, not at the chunk sent, which EIP-8529's text reads as ("for every byte
// of the chunk"): a difference network 3's footnote names. It stays at the ceiling's 762.144 ms even for a workload
// whose chunks are larger.
func smallSGWoofWindow(chunkBytes int) time.Duration {
	return smallSGWoofTimeout + time.Duration(chunkBytes)*smallSGWoofPerByte
}

// smallSGWoofConfig sets nc and wc, the Waggle arm's node and writer settings, to the WOOF preset's, for a node whose
// one type is the aggregates, with ask window and promise window, and network 2's timings (times; zero, network 3's):
//   - no relations of its own: the binding takes every link as joined on the one type, so every topic peer is in the
//     relation and is told of each chunk a node takes (host_relations, AllJoined announce);
//   - the source pushes each chunk to 2 peers (PUSH_PEERS) and offers every other peer the rest at publish (Paced,
//     SourceOffersPublish), without striping; no other node pushes (PUSH_PHASE 0: the aggregates' R_NODE 0), or, with
//     a push phase, a relay pushes each chunk it forwards to 2 peers (R_NODE 2) until the phase has run since its first
//     chunk of the group, and offers it after (seacast.Config.PushPhase);
//   - with a request delay, a node asks for no chunk of a group before the delay has run since it learned of the group
//     (seacast.Config.StartDelay);
//   - a node asks a peer for one index of a group at a time and the next when a chunk comes (MAX_REQUESTS_PER_PEER 1
//     with refill: OneAskPerPeer, no AskCap), the rarest first (RarestAsks); an ask's window and the peer's promise
//     are the request timeout (REQUEST_TIMEOUT), and a peer that misses it is not parked (ParkTTL 0);
//   - choose_push's ties go by a hash of the chunk and the peer (HashRank);
//   - gossip retransmission 1, no serve limit, and no IHAVE limits;
//   - the writer writes a chunk to a peer once, pushed or served (send_once: WriterConfig.SendOnce).
func smallSGWoofConfig(nc *seacast.Config, wc *seacast.WriterConfig, window time.Duration, times smallSGWoofTimes) {
	wc.SendOnce = true
	nc.Relations = false
	nc.RNodes = map[seacast.TypeID]int{smallSGTypeAggregate: 0}
	if times.push > 0 {
		nc.RNodes[smallSGTypeAggregate] = 2 // PUSH_PEERS, within the push phase
	}
	nc.PushPhase, nc.StartDelay = times.push, times.delay
	nc.SourceR = 2
	nc.Paced = true
	nc.SourceOffersPublish = true
	nc.Stripe = false
	nc.OneAskPerPeer = true
	nc.AskCap, nc.AskCapH = false, 0
	nc.RarestAsks = true
	nc.HashRank = true
	nc.Window, nc.Promise = window, window
	nc.ParkTTL = 0
	nc.Retransmissions = 1
	nc.ServeLimit = 0
	nc.IHaveLimits = false
}

// smallSGWoofDiag is a WOOF cell's checks of its rules as it runs, over every node:
//   - the chunks a node wrote to a peer it had written them to before, whatever the link. EIP-8529's send_once is per
//     peer and seacast-go's record per link, so a relink may write one again: a known difference, which the relinks
//     count. A batch that failed reports none of its chunks, so a first copy can go unseen. A failed send breaks its
//     link, and the relinks count it once the link comes back, but not a failure at the cell's end (a failed enqueue
//     can also raise a link notice at once, before any reconnect);
//   - the asks (WANTs) a node read that named more than one index of a group, each a break of MAX_REQUESTS_PER_PEER 1
//     on its own. When a node made an ask is not seen (the binding reports no control message sent), so the rule's
//     timing, one ask open per peer and group, is left to seacast-go's tests (oneask_test.go);
//   - each publisher's pushes of its message's chunks, by index (its writes with the push mark), and the messages
//     published, so that a published group with no push still counts;
//   - the fates of those pushes at the writer's pop (kept, cancelled, sent once, projected: WriterConfig.Popped). With
//     seacast-go's Unpushed (a push refused at the driver's queue to the peer, or retired with its link), they account
//     for every planned push not written, but only when nothing is left at the slot's snapshot: no planned push still
//     queued (or discarded with an expired group), and none popped as kept and not reported written (Written fires
//     only once the whole batch is written, owed offers included). woofLine prints both;
//   - the chunk and ask indices of a cell group at or past the shape's 64, which smallSGShapes rules out.
//
// Each node's record of writes is under its own lock.
type smallSGWoofDiag struct {
	window time.Duration
	times  smallSGWoofTimes // network 2's timings, which the setup and slot lines name when set
	mu     []sync.Mutex
	// written is each node's chunks written, by message and peer, a bit for each index.
	written []map[smallSGWoofPair]uint64
	// pushes is each message's pushes by its publisher, by index; published says the message was published.
	pushes                []smallSGWoofPushes
	published             []atomic.Bool
	again, multi, outside atomic.Int64
	// pops is the publishers' pushes dropped at the pop, by fate (seacast.PopCancelled and the others).
	pops [smallSGWoofPopFates]atomic.Int64
}

// smallSGWoofPopFates bounds the pop fates the diag counts: seacast.PopKept to seacast.PopSentOnce.
const smallSGWoofPopFates = int(seacast.PopSentOnce) + 1

// smallSGWoofPushes is a message's pushes by its publisher, by index.
type smallSGWoofPushes [smallSGWoofChunks]atomic.Int32

// smallSGWoofPair is a message and a peer.
type smallSGWoofPair struct {
	k int
	p peer.ID
}

// newSmallSGWoofDiag is the checks of n nodes over msgs messages, with the arm's ask window at the chunk ceiling.
func newSmallSGWoofDiag(n, msgs int) *smallSGWoofDiag {
	d := &smallSGWoofDiag{window: smallSGWoofWindow(smallSGWoofChunkCeiling), mu: make([]sync.Mutex, n), written: make([]map[smallSGWoofPair]uint64, n),
		pushes: make([]smallSGWoofPushes, msgs), published: make([]atomic.Bool, msgs)}
	for i := range n {
		d.written[i] = map[smallSGWoofPair]uint64{}
	}
	return d
}

// read checks an ask a node read: one index, inside the shape. groupOf says whether its group is a cell message's.
func (d *smallSGWoofDiag) read(m wire.Message, groupOf map[seacast.GroupID]int) {
	w, ok := m.(wire.Want)
	if !ok {
		return
	}
	if _, ok := groupOf[w.Group]; !ok {
		return
	}
	idx := w.Bits.Indices()
	if len(idx) > 1 {
		d.multi.Add(1)
	}
	for _, x := range idx {
		if x >= smallSGWoofChunks {
			d.outside.Add(1)
		}
	}
}

// wrote records the chunks node i wrote to p (cs; k is a chunk's message, -1 for none, and pub a message's
// publisher): a chunk written to p before counts again, one outside the shape counts there, and a push by the
// message's publisher counts at its index.
func (d *smallSGWoofDiag) wrote(i int, p peer.ID, cs []driver.WrittenChunk, k func(seacast.GroupID) int, pub func(int) int) {
	d.mu[i].Lock()
	defer d.mu[i].Unlock()
	for _, c := range cs {
		m := k(c.Group)
		if m < 0 {
			continue
		}
		if c.Index >= smallSGWoofChunks {
			d.outside.Add(1)
			continue
		}
		pair := smallSGWoofPair{m, p}
		bit := uint64(1) << c.Index
		if d.written[i][pair]&bit != 0 {
			d.again.Add(1)
		}
		d.written[i][pair] |= bit
		if pub(m) == i && seacastGoWriteKind(c.Marks) == seacastGoWritePush {
			d.pushes[m][c.Index].Add(1)
		}
	}
}

// popHook is node i's WriterConfig.Popped: it counts the fate of each push of the node's own message's chunk (k is a
// chunk's message, -1 for none, and pub a message's publisher). It runs under the writer's lock, so it only counts.
func (d *smallSGWoofDiag) popHook(i int, k func(seacast.GroupID) int, pub func(int) int) func(seacast.End, seacast.EntryItem,
	seacast.PopFate, time.Duration) {
	return func(_ seacast.End, it seacast.EntryItem, fate seacast.PopFate, _ time.Duration) {
		c, ok := it.Msg.(seacast.Chunk)
		if !ok || seacastGoWriteKind(it.Marks) != seacastGoWritePush {
			return
		}
		if m := k(c.Group); m >= 0 && pub(m) == i && fate >= 0 && int(fate) < smallSGWoofPopFates {
			d.pops[fate].Add(1)
		}
	}
}

// smallSGWoofPushTally is the published messages' pushes by their publishers: the messages, their chunks, the pushes,
// and the chunks by their pushes, none, one, two and more than two; and the chunks pushed fewer than twice, the
// fewest and the most in a message, and by index over the messages.
type smallSGWoofPushTally struct {
	msgs, chunks, pushes int
	by                   [4]int
	shortMin, shortMax   int
	shortAt              [smallSGWoofChunks]int
}

// pushCounts is the published messages' push tally.
func (d *smallSGWoofDiag) pushCounts() smallSGWoofPushTally {
	var t smallSGWoofPushTally
	for k := range d.published {
		if !d.published[k].Load() {
			continue
		}
		short := 0
		for x := range d.pushes[k] {
			c := int(d.pushes[k][x].Load())
			t.chunks++
			t.pushes += c
			t.by[min(c, 3)]++
			if c < 2 {
				short++
				t.shortAt[x]++
			}
		}
		if t.msgs == 0 || short < t.shortMin {
			t.shortMin = short
		}
		t.shortMax = max(t.shortMax, short)
		t.msgs++
	}
	return t
}

// shortIndices is the indices pushed fewer than twice, each with the messages it was so in, the most first (then by
// index), at most eight, and how many more.
func (t smallSGWoofPushTally) shortIndices() string {
	var xs []int
	for x, n := range t.shortAt {
		if n > 0 {
			xs = append(xs, x)
		}
	}
	slices.SortStableFunc(xs, func(a, b int) int { return t.shortAt[b] - t.shortAt[a] })
	var parts []string
	for _, x := range xs[:min(len(xs), 8)] {
		parts = append(parts, fmt.Sprintf("%d in %d", x, t.shortAt[x]))
	}
	if len(parts) == 0 {
		return "none"
	}
	if len(xs) > 8 {
		parts = append(parts, fmt.Sprintf("%d more indices", len(xs)-8))
	}
	return strings.Join(parts, ", ")
}

// messageOf is group g's message, -1 for a group of none.
func (sg *smallSG) messageOf(g seacast.GroupID) int {
	if k, ok := sg.groupOf[g]; ok {
		return k
	}
	return -1
}

// woofSetup is the WOOF arm's settings for the cell's setup lines; "" without SMSG_SG_WOOF. Without the timings it is
// network 3's line, word for word (TestSmallSGWoofSetup).
func (sg *smallSG) woofSetup() string {
	if sg.sk != nil {
		return sg.sk.setupLine()
	}
	if sg.woof == nil {
		return ""
	}
	push, delay := "no other node pushing (R_NODE 0)", ""
	if p := sg.woof.times.push; p > 0 {
		push = fmt.Sprintf("each relay's push of a chunk it forwards to 2 peers (R_NODE 2) within %v of its first chunk of "+
			"the group, and offers after (PUSH_PHASE, SMSG_SG_WOOF_PUSH_PHASE_MS)", p)
	}
	if d := sg.woof.times.delay; d > 0 {
		delay = fmt.Sprintf(", no ask before %v from when the node learned of the group (REQUEST_DELAY, "+
			"SMSG_SG_WOOF_REQUEST_DELAY_MS)", d)
	}
	return fmt.Sprintf("seacast-go configured as WOOF (SMSG_SG_WOOF; seacast-rs's TypeParams::woof, EIP-8529): the aggregates alone "+
		"on the binding, no relations (every topic peer joined and told of each chunk), the source's push to 2 peers with "+
		"offers at publish, %s, one ask per peer and group with refill, rarest first%s, ask window = "+
		"promise %v (500 ms + 16 us x %d B: MAX_STARK_PROOF_SIZE / 64, the chunk ceiling pq-silver gives TypeParams::woof; the "+
		"cell's largest chunk carries %d B), no parking, gossip retransmission 1, no serve limit, no IHAVE limits, push ties by "+
		"a hash of chunk and peer, the writer's send_once; pq-silver's claim and rule as on the aggregates' arm; "+
		"SEGMENT_IWANT_DISCIPLINE_MS, SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS and SEGMENT_MAX_IHAVE_MESSAGES "+
		"don't act on seacast-go's nodes", push, delay, sg.woof.window, smallSGWoofChunkCeiling, sg.woofChunkBytes)
}

// woofCounts is the WOOF arm's counts since setup, over every node, for the slot's seacast-go line: its node counters,
// its own checks (smallSGWoofDiag), the publishers' pushes by chunk, with the chunks short of two by group and index,
// the pushes dropped at the pop or unpushed, and the drops over every write, and the relinks.
func (sg *smallSG) woofCounts(t *testing.T) string {
	t.Helper()
	relinks, most := sg.woofRelinks()
	return woofLine(sg.woof, func(name string) int64 { return sg.cp.total(t, name) }, relinks, most)
}

// woofLine is woofCounts' line from the arm's checks d, the node counters by name (total), and the relinks. With
// network 2's timings (d.times) it ends with their counts: the forwards past a relay's push phase, which push nothing
// (PushPhaseOver), the offers kept unasked within the request delay (StartDeferred), and the delays ended with an ask of
// the group's ledger (StartEnded). With a push phase the relays push too, and seacast-go's Unpushed counts every node's
// pushes taken back, theirs included: the line says so, and doesn't count the sources' pushes left planned, which it
// would take from Unpushed.
func woofLine(d *smallSGWoofDiag, total func(string) int64, relinks, most int) string {
	pt := d.pushCounts()
	kept, cancelled := d.pops[seacast.PopKept].Load(), d.pops[seacast.PopCancelled].Load()
	sentOnce, projected := d.pops[seacast.PopSentOnce].Load(), d.pops[seacast.PopProjected].Load()
	plan, unpushed := total("SourcePlan"), total("Unpushed")
	unpushedText, leftText := fmt.Sprint(unpushed), fmt.Sprint(plan-kept-cancelled-sentOnce-projected-unpushed)
	if d.times.push > 0 {
		unpushedText += ", the relays' pushes included"
		leftText = "not counted with the relays pushing"
	}
	outside, timed := "", ""
	if n := d.outside.Load(); n > 0 {
		outside = fmt.Sprintf("; chunk or ask indices outside the shape %d", n)
	}
	if d.times.set() {
		timed = fmt.Sprintf("; network 2's timings: forwards past the push phase %d; offers deferred within the request "+
			"delay %d, delays ended %d", total("PushPhaseOver"), total("StartDeferred"), total("StartEnded"))
	}
	return fmt.Sprintf("WOOF counts: one-ask held %d, freed %d; retries %d, deferred %d; promises broken %d; last resorts %d; "+
		"send_once drops %d; chunks written again to a peer %d; asks naming more than one index %d%s; "+
		"the sources' pushes %d (the plan's %d; 2 x 64 x the published groups %d) over %d chunks of %d published groups, "+
		"the chunks pushed twice %d, once %d, "+
		"never %d, more than twice %d; the chunks pushed fewer than twice, a group's fewest %d and most %d, by index (index "+
		"in groups) %s; the sources' pushes at the writer's pop: kept %d, cancelled %d, sent once %d, projected %d; taken "+
		"back unwritten (refused at the driver's queue to the peer, or retired with its link: seacast-go's Unpushed) %s; "+
		"left at the snapshot (exact accounting needs both 0): planned and neither popped nor taken back (still queued, "+
		"or discarded with an expired group) %s, popped as kept and not reported written %d; drops over every write: the writer's "+
		"Cancel %d, send_once %d, expired %d; relinks at most %d (link notices past each peer's first; most at a node %d)%s",
		total("OneAskHeld"), total("OneAskFreed"), total("Retry"), total("RetryDeferred"), total("PromiseBroken"),
		total("LastResort"), total("SentOnce"), d.again.Load(), d.multi.Load(), outside, pt.pushes, plan,
		smallSGWoofChunks*2*pt.msgs, pt.chunks, pt.msgs, pt.by[2], pt.by[1], pt.by[0], pt.by[3], pt.shortMin, pt.shortMax,
		pt.shortIndices(), kept, cancelled, sentOnce, projected, unpushedText, leftText, kept-int64(pt.pushes), total("Cancelled"), total("SentOnce"), total("ExpiredDiscard"), relinks, most, timed)
}

// smallSGWoofCounters is the node counters woofCounts reads by name.
var smallSGWoofCounters = []string{"OneAskHeld", "OneAskFreed", "Retry", "RetryDeferred", "PromiseBroken", "LastResort",
	"SentOnce", "SourcePlan", "Cancelled", "ExpiredDiscard", "Unpushed", "PushPhaseOver", "StartDeferred", "StartEnded"}

// woofRelinks is the relinks over every node, as their aggregates' types count them (smallSGAggregate.relinks), and
// the most at one node.
func (sg *smallSG) woofRelinks() (sum, most int) {
	for _, a := range sg.aggs {
		r := a.relinks()
		sum, most = sum+r, max(most, r)
	}
	return sum, most
}

// TestSmallSGWoofCounters: every counter woofCounts reads is one seacast-go counts, so that a cell's slot line doesn't
// stop at its end on a name.
func TestSmallSGWoofCounters(t *testing.T) {
	idx := seacastGoCounterIndex()
	for _, name := range smallSGWoofCounters {
		if _, ok := idx[name]; !ok {
			t.Errorf("seacast-go counts no %q", name)
		}
	}
	src, err := os.ReadFile("smallsgwoof_test.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`\btotal\("([A-Za-z]+)"\)`).FindAllStringSubmatch(string(src), -1) {
		if !slices.Contains(smallSGWoofCounters, m[1]) {
			t.Errorf("woofCounts reads %q, which smallSGWoofCounters doesn't list", m[1])
		}
	}
}

// TestSmallSGWoofCheck: SMSG_SG_WOOF unset is off and 1 is on with the aggregates alone; any other value, any other
// kinds, and each refused knob are refused; the variables the kit sets on every line are not.
func TestSmallSGWoofCheck(t *testing.T) {
	agg := map[string]bool{"aggregates": true}
	env := func(kv ...string) func(string) string {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) string { return m[k] }
	}
	for _, c := range []struct {
		name   string
		getenv func(string) string
		kinds  map[string]bool
		on     bool
		refuse bool
	}{
		{"unset", env(), agg, false, false},
		{"unset, other kinds", env(), map[string]bool{"payload": true}, false, false},
		{"1, the aggregates alone", env("SMSG_SG_WOOF", "1"), agg, true, false},
		{"1, the kit's variables", env("SMSG_SG_WOOF", "1", "SEGMENT_IWANT_DISCIPLINE_MS", "200",
			"SEGMENT_IHAVE_PARK_PROMISE_MS", "400", "SEGMENT_IHAVE_PARK_TTL_MS", "30000", "SEGMENT_MAX_IHAVE_MESSAGES",
			"16830"), agg, true, false},
		{"2", env("SMSG_SG_WOOF", "2"), agg, false, true},
		{"1, with the payload", env("SMSG_SG_WOOF", "1"), map[string]bool{"aggregates": true, "payload": true}, false, true},
		{"1, the payload alone", env("SMSG_SG_WOOF", "1"), map[string]bool{"payload": true}, false, true},
	} {
		on, err := smallSGWoofCheck(c.getenv, c.kinds, "x")
		if on != c.on || (err != nil) != c.refuse {
			t.Errorf("%s: on %v, error %v; want on %v, refused %v", c.name, on, err, c.on, c.refuse)
		}
	}
	// The knobs named here, not read from smallSGWoofRefused, so that a knob dropped from it fails.
	for _, k := range []string{"SEGMENT_SG_ASK_CAP_H", "SEGMENT_SG_CANCEL_CLAIMED", "SEGMENT_SG_NO_REPAIR_PUSH",
		"SEGMENT_SG_OFFER_GROUPS", "SEGMENT_SG_ONE_ASK", "SEGMENT_SG_REPAIR_PUSH", "SEGMENT_SG_SOURCE_POOL_LINKS",
		"SEGMENT_SG_SOURCE_R", "SEGMENT_SG_SRC_OFFERS_PUBLISH", "SEGMENT_SG_WINDOW_REF_MBPS", "SMSG_SG_FANIN",
		"SMSG_SG_STRIPE_MBPS", "SEGMENT_SG_ROOM_RTT_MS"} {
		if on, err := smallSGWoofCheck(env("SMSG_SG_WOOF", "1", k, "1"), agg, "aggregates"); on || err == nil {
			t.Errorf("with %s: on %v, error %v; want refused", k, on, err)
		}
	}
}

// TestSmallSGWoofRefusesEverySGKnob: every SEGMENT_SG_ knob the package's sources name in a string literal of its own
// is one smallSGWoofRefused refuses, so that a knob added to seacast-go's settings is refused by the WOOF arm, or the
// test fails until it is decided. It sees quoted names only: a name the code builds, such as "SEGMENT_SG_" + x, goes
// unseen.
func TestSmallSGWoofRefusesEverySGKnob(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("the package's sources: %v, %v", files, err)
	}
	knob := regexp.MustCompile(`"(SEGMENT_SG_[A-Z0-9_]+)"`)
	seen := 0
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range knob.FindAllStringSubmatch(string(src), -1) {
			seen++
			if !slices.Contains(smallSGWoofRefused, m[1]) {
				t.Errorf("%s names %s, which smallSGWoofRefused doesn't refuse", f, m[1])
			}
		}
	}
	if seen == 0 {
		t.Fatal("no SEGMENT_SG_ knob found in the package's sources")
	}
}

// TestSmallSGWoofConfig: the WOOF arm's node and writer settings over the Waggle arm's, from a base where each differs,
// and the ask window at pq-silver's chunk ceiling: 500 ms + 16 us x 16,384 B (2^20 / 64) = 762.144 ms. The settings
// WOOF leaves alone stay the Waggle arm's.
func TestSmallSGWoofConfig(t *testing.T) {
	if smallSGWoofChunkCeiling != 16384 {
		t.Errorf("the chunk ceiling is %d B, want 16,384 (2^20 / 64)", smallSGWoofChunkCeiling)
	}
	window := smallSGWoofWindow(smallSGWoofChunkCeiling)
	if want := 762144 * time.Microsecond; window != want || newSmallSGWoofDiag(1, 1).window != want {
		t.Errorf("the ask window at the chunk ceiling is %v, the diag's %v, want %v", window, newSmallSGWoofDiag(1, 1).window, want)
	}
	base := seacast.Config{RNode: 8, SourceR: 8, Paced: false, Stripe: true, AskCap: true, AskCapH: 4, Window: 200 * time.Millisecond,
		Promise: 150 * time.Millisecond, ParkTTL: 30 * time.Second, Retransmissions: 3, ServeLimit: 5, IHaveLimits: true,
		AskOnOffer: true, Retry: true, LastResort: true, Gossip: true}
	nc := waggleNodeConfig(base)
	wc := seacast.WriterConfig{Cancel: true, Rarest: true, Project: true, FanIn: 3}
	smallSGWoofConfig(&nc, &wc, window, smallSGWoofTimes{})
	r3, has3 := nc.RNodes[smallSGTypeAggregate]
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"Relations", nc.Relations, false},
		{"the aggregates' type in RNodes", has3, true},
		{"R_NODE of the aggregates", r3, 0},
		{"RNodes' types", len(nc.RNodes), 1},
		{"SourceR", nc.SourceR, 2},
		{"Paced", nc.Paced, true},
		{"SourceOffersPublish", nc.SourceOffersPublish, true},
		{"Stripe", nc.Stripe, false},
		{"OneAskPerPeer", nc.OneAskPerPeer, true},
		{"AskCap", nc.AskCap, false},
		{"AskCapH", nc.AskCapH, 0},
		{"RarestAsks", nc.RarestAsks, true},
		{"HashRank", nc.HashRank, true},
		{"Window", nc.Window, window},
		{"Promise", nc.Promise, window},
		{"ParkTTL", nc.ParkTTL, time.Duration(0)},
		{"Retransmissions", nc.Retransmissions, 1},
		{"ServeLimit", nc.ServeLimit, 0},
		{"IHaveLimits", nc.IHaveLimits, false},
		{"the writer's SendOnce", wc.SendOnce, true},
		{"PushPhase", nc.PushPhase, time.Duration(0)},
		{"StartDelay", nc.StartDelay, time.Duration(0)},
		// The Waggle arm's, kept.
		{"RNode", nc.RNode, 8},
		{"AskOnOffer", nc.AskOnOffer, true},
		{"Retry", nc.Retry, true},
		{"LastResort", nc.LastResort, true},
		{"Gossip", nc.Gossip, true},
		{"JoinPush", nc.JoinPush, false},
		{"the writer's Cancel", wc.Cancel, true},
		{"the writer's Rarest", wc.Rarest, true},
		{"the writer's Project", wc.Project, true},
		{"the writer's FanIn", wc.FanIn, 3},
	} {
		if c.got != c.want {
			t.Errorf("%s is %v, want %v", c.name, c.got, c.want)
		}
	}

	// Network 2's timings: with a push phase the aggregates' R_NODE is 2 (PUSH_PEERS) and the phase PushPhase, and the
	// delay is StartDelay; a delay alone leaves R_NODE 0. Everything else is network 3's, as above.
	for _, c := range []struct {
		times  smallSGWoofTimes
		rNode3 int
	}{{smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}, 2}, {smallSGWoofTimes{0, 100 * time.Millisecond}, 0},
		{smallSGWoofTimes{250 * time.Millisecond, 0}, 2}} {
		nc2, wc2 := waggleNodeConfig(base), seacast.WriterConfig{Cancel: true, Rarest: true, Project: true, FanIn: 3}
		smallSGWoofConfig(&nc2, &wc2, window, c.times)
		if r := nc2.RNodes[smallSGTypeAggregate]; r != c.rNode3 || len(nc2.RNodes) != 1 || nc2.PushPhase != c.times.push ||
			nc2.StartDelay != c.times.delay {
			t.Errorf("timings %+v: R_NODE %d of %d types, PushPhase %v, StartDelay %v; want %d of 1, %v, %v", c.times, r,
				len(nc2.RNodes), nc2.PushPhase, nc2.StartDelay, c.rNode3, c.times.push, c.times.delay)
		}
		nc2.RNodes, nc2.PushPhase, nc2.StartDelay = nc.RNodes, 0, 0
		if !reflect.DeepEqual(nc2, nc) || !reflect.DeepEqual(wc2, wc) {
			t.Errorf("timings %+v: another setting differs from network 3's", c.times)
		}
	}
}

// TestSmallSGWoofTimings: the timings unset are zero; each is a whole number of milliseconds >= 0; any other value is
// refused, and either set without SMSG_SG_WOOF.
func TestSmallSGWoofTimings(t *testing.T) {
	const push, delay = "SMSG_SG_WOOF_PUSH_PHASE_MS", "SMSG_SG_WOOF_REQUEST_DELAY_MS"
	for _, c := range []struct {
		name   string
		env    map[string]string
		woof   bool
		want   smallSGWoofTimes
		refuse string
	}{
		{"unset", nil, true, smallSGWoofTimes{}, ""},
		{"unset, no WOOF", nil, false, smallSGWoofTimes{}, ""},
		{"KW1's", map[string]string{push: "250", delay: "100"}, true, smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}, ""},
		{"zeros", map[string]string{push: "0", delay: "0"}, true, smallSGWoofTimes{}, ""},
		{"delay alone", map[string]string{delay: "100"}, true, smallSGWoofTimes{0, 100 * time.Millisecond}, ""},
		{"push without WOOF", map[string]string{push: "250"}, false, smallSGWoofTimes{}, push + " is a setting of the WOOF arm"},
		{"delay without WOOF", map[string]string{delay: "100"}, false, smallSGWoofTimes{}, delay + " is a setting of the WOOF arm"},
		{"negative push", map[string]string{push: "-1"}, true, smallSGWoofTimes{}, "bad " + push},
		{"fractional delay", map[string]string{delay: "1.5"}, true, smallSGWoofTimes{}, "bad " + delay},
		{"a unit", map[string]string{push: "250ms"}, true, smallSGWoofTimes{}, "bad " + push},
	} {
		got, err := smallSGWoofTimings(func(k string) string { return c.env[k] }, c.woof)
		switch {
		case c.refuse == "" && (err != nil || got != c.want):
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, c.want)
		case c.refuse != "" && (err == nil || !strings.Contains(err.Error(), c.refuse) || got != smallSGWoofTimes{}):
			t.Errorf("%s: %+v, %v; want refused with %q", c.name, got, err, c.refuse)
		}
	}
}

// TestSmallSGWoofDiag: the arm's checks, over three nodes and three messages, message k published by node k.
//   - The asks: of index 3 of message 0's group, nothing; of 4 and 5, more than one index; of 64, outside the shape; of
//     1 and 64, both; of a group of no message, or a HAVE, nothing.
//   - The writes: node 0's pushes of message 0's chunk 4 to P, Q and R count three pushes at index 4, its pushes of
//     chunk 8 to P and Q two at 8, and of chunk 7 to Q one at 7. Its answer of chunk 5, node 1's push of message 0's
//     chunk 6, and node 2's push of message 2's chunk 0 (unpublished) count no push of a published message.
//   - Written again: chunk 4 to P once more, now as an answer, counts once, whatever the mark or the link (the record
//     is per peer); chunk 4 by node 1 to P, or chunk 6 by node 0 to P (an answer), doesn't. Chunk 64 counts outside the shape, and a
//     group of no message counts nothing, twice.
//   - Published: none, then messages 0 and 1: 128 chunks, 6 pushes, 125 chunks never pushed (61 of message 0's and all
//     of message 1's), and one each pushed once, twice and three times.
func TestSmallSGWoofDiag(t *testing.T) {
	gs := []seacast.GroupID{aggGroup(1), aggGroup(2), aggGroup(3)}
	other := aggGroup(9)
	groupOf := map[seacast.GroupID]int{gs[0]: 0, gs[1]: 1, gs[2]: 2}
	msg := func(gr seacast.GroupID) int {
		if k, ok := groupOf[gr]; ok {
			return k
		}
		return -1
	}
	pub := func(k int) int { return k }
	want := func(gr seacast.GroupID, idx ...uint32) wire.Want {
		var b wire.Bits
		for _, i := range idx {
			b.Set(i)
		}
		return wire.Want{Group: gr, Bits: b}
	}
	push, answer := seacast.MarkPush, seacast.MarkSolicited
	write := func(gr seacast.GroupID, idx uint32, marks seacast.ChunkMarks) []driver.WrittenChunk {
		return []driver.WrittenChunk{{Group: gr, Index: idx, Marks: marks, Bytes: 10}}
	}
	check := func(d *smallSGWoofDiag, step string, again, multi, outside int64) {
		t.Helper()
		if d.again.Load() != again || d.multi.Load() != multi || d.outside.Load() != outside {
			t.Errorf("%s: written again %d, more than one index %d, outside the shape %d; want %d, %d, %d", step,
				d.again.Load(), d.multi.Load(), d.outside.Load(), again, multi, outside)
		}
	}
	d := newSmallSGWoofDiag(3, 3)
	d.read(want(gs[0], 3), groupOf)
	check(d, "one index", 0, 0, 0)
	d.read(want(gs[0], 4, 5), groupOf)
	check(d, "two indices", 0, 1, 0)
	d.read(want(gs[0], 64), groupOf)
	check(d, "index 64", 0, 1, 1)
	d.read(want(gs[0], 1, 64), groupOf)
	check(d, "1 and 64", 0, 2, 2)
	d.read(want(other, 1, 64), groupOf)
	d.read(wire.Have{Group: gs[0]}, groupOf)
	check(d, "a group of no message, a HAVE", 0, 2, 2)

	for _, p := range []peer.ID{"P", "Q", "R"} {
		d.wrote(0, p, write(gs[0], 4, push), msg, pub)
	}
	d.wrote(0, "P", write(gs[0], 8, push), msg, pub)
	d.wrote(0, "Q", write(gs[0], 8, push), msg, pub)
	d.wrote(0, "Q", write(gs[0], 7, push), msg, pub)
	d.wrote(0, "P", write(gs[0], 5, answer), msg, pub)
	d.wrote(1, "P", write(gs[0], 6, push), msg, pub)
	d.wrote(2, "P", write(gs[2], 0, push), msg, pub)
	check(d, "the pushes", 0, 2, 2)
	d.wrote(0, "P", write(gs[0], 4, answer), msg, pub)
	check(d, "chunk 4 to P again", 1, 2, 2)
	d.wrote(1, "P", write(gs[0], 4, push), msg, pub)
	d.wrote(0, "P", write(gs[0], 6, answer), msg, pub)
	check(d, "chunk 4 by node 1, chunk 6 by node 0", 1, 2, 2)
	d.wrote(0, "P", write(gs[0], 64, push), msg, pub)
	check(d, "chunk 64", 1, 2, 3)
	d.wrote(0, "P", write(other, 4, push), msg, pub)
	d.wrote(0, "P", write(other, 4, push), msg, pub)
	check(d, "a group of no message, twice", 1, 2, 3)

	if pt := d.pushCounts(); pt.msgs != 0 || pt.chunks != 0 || pt.pushes != 0 || pt.by != [4]int{} || pt.shortMin != 0 || pt.shortMax != 0 {
		t.Errorf("none published: %+v; want none", pt)
	}
	d.published[0].Store(true)
	d.published[1].Store(true)
	pt := d.pushCounts()
	if pt.msgs != 2 || pt.chunks != 128 || pt.pushes != 6 || pt.by != [4]int{125, 1, 1, 1} {
		t.Errorf("messages 0 and 1 published: %d messages, %d chunks, %d pushes, by %v; want 2, 128, 6, [125 1 1 1]",
			pt.msgs, pt.chunks, pt.pushes, pt.by)
	}
	// Short of two: message 0 all but 4 and 8 (62), message 1 all 64; by index, 4 and 8 in one, the rest in two.
	if pt.shortMin != 62 || pt.shortMax != 64 || pt.shortAt[4] != 1 || pt.shortAt[8] != 1 || pt.shortAt[7] != 2 || pt.shortAt[0] != 2 {
		t.Errorf("short of two: fewest %d, most %d, at 4 %d, 8 %d, 7 %d, 0 %d; want 62, 64, 1, 1, 2, 2", pt.shortMin,
			pt.shortMax, pt.shortAt[4], pt.shortAt[8], pt.shortAt[7], pt.shortAt[0])
	}
	if got, want := pt.shortIndices(), "0 in 2, 1 in 2, 2 in 2, 3 in 2, 5 in 2, 6 in 2, 7 in 2, 9 in 2, 56 more indices"; got != want {
		t.Errorf("short indices %q, want %q", got, want)
	}
}

// TestSmallSGWoofShortIndices: the indices short of two, the most first and then by index, at most eight.
func TestSmallSGWoofShortIndices(t *testing.T) {
	var pt smallSGWoofPushTally
	if got := pt.shortIndices(); got != "none" {
		t.Errorf("none short: %q, want none", got)
	}
	pt.shortAt[63], pt.shortAt[5], pt.shortAt[1] = 28, 2, 2
	if got, want := pt.shortIndices(), "63 in 28, 1 in 2, 5 in 2"; got != want {
		t.Errorf("three short: %q, want %q", got, want)
	}
}

// TestSmallSGWoofPopHook: node 0's pops of its message 0's pushes count by fate; an answer, a HAVE, another node's
// message, and a group of no message count nothing.
func TestSmallSGWoofPopHook(t *testing.T) {
	g, g1, other := aggGroup(1), aggGroup(2), aggGroup(9)
	msg := func(gr seacast.GroupID) int {
		switch gr {
		case g:
			return 0
		case g1:
			return 1
		}
		return -1
	}
	pub := func(k int) int { return k }
	d := newSmallSGWoofDiag(2, 2)
	hook := d.popHook(0, msg, pub)
	item := func(gr seacast.GroupID, marks seacast.ChunkMarks) seacast.EntryItem {
		return seacast.EntryItem{Msg: seacast.Chunk{Group: gr, Index: 3}, Marks: marks}
	}
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopSentOnce, 0)
	hook(seacast.End{}, item(g, seacast.MarkPush), seacast.PopProjected, 0)
	hook(seacast.End{}, item(g, seacast.MarkSolicited), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(g1, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, item(other, seacast.MarkPush), seacast.PopCancelled, 0)
	hook(seacast.End{}, seacast.EntryItem{Msg: wire.Have{Group: g}, Marks: seacast.MarkPush}, seacast.PopCancelled, 0)
	if c, s, p := d.pops[seacast.PopCancelled].Load(), d.pops[seacast.PopSentOnce].Load(), d.pops[seacast.PopProjected].Load(); c != 2 ||
		s != 1 || p != 1 {
		t.Errorf("cancelled %d, sent once %d, projected %d; want 2, 1, 1", c, s, p)
	}
}

// TestSmallSGWoofLine: each count lands in its place on the slot line, from distinct values, with the snapshot's
// left counts: planned 151 less kept 130, cancelled 3, sent once 2, projected 1 and unpushed 11 leaves 4; kept 130
// less the 127 pushes written leaves 3.
func TestSmallSGWoofLine(t *testing.T) {
	d := newSmallSGWoofDiag(1, 1)
	d.published[0].Store(true)
	for x := range d.pushes[0] {
		d.pushes[0][x].Store(2)
	}
	d.pushes[0][5].Store(1)
	d.again.Store(7)
	d.multi.Store(8)
	d.pops[seacast.PopKept].Store(130)
	d.pops[seacast.PopCancelled].Store(3)
	d.pops[seacast.PopSentOnce].Store(2)
	d.pops[seacast.PopProjected].Store(1)
	ctr := map[string]int64{"OneAskHeld": 101, "OneAskFreed": 102, "Retry": 103, "RetryDeferred": 104, "PromiseBroken": 105,
		"LastResort": 106, "SentOnce": 107, "SourcePlan": 151, "Cancelled": 108, "ExpiredDiscard": 109, "Unpushed": 11}
	total := func(name string) int64 {
		v, ok := ctr[name]
		if !ok {
			t.Fatalf("woofLine reads %q, which the test doesn't set", name)
		}
		return v
	}
	line := woofLine(d, total, 12, 13)
	for _, want := range []string{"one-ask held 101, freed 102;", "retries 103, deferred 104;", "promises broken 105;",
		"last resorts 106;", "send_once drops 107;", "chunks written again to a peer 7;", "asks naming more than one index 8;",
		"the sources' pushes 127 (the plan's 151; 2 x 64 x the published groups 128) over 64 chunks of 1 published groups,",
		"the chunks pushed twice 63, once 1, never 0, more than twice 0;", "a group's fewest 1 and most 1, by index (index in groups) 5 in 1;",
		"kept 130, cancelled 3, sent once 2, projected 1;", "seacast-go's Unpushed) 11;",
		"discarded with an expired group) 4, popped as kept and not reported written 3;", "Cancel 108, send_once 107, expired 109;",
		"relinks at most 12 (", "most at a node 13)"} {
		if !strings.Contains(line, want) {
			t.Errorf("the line lacks %q:\n%s", want, line)
		}
	}
	if strings.Contains(line, "outside the shape") {
		t.Errorf("the line names indices outside the shape at 0:\n%s", line)
	}
	// Network 3's line reads no timing counter (total fails on one the map lacks) and names none; network 2's ends with
	// them.
	if strings.Contains(line, "timings") {
		t.Errorf("network 3's line names the timings:\n%s", line)
	}
	// With a push phase, Unpushed has the relays' pushes too: the line says so and leaves the sources' planned pushes
	// uncounted; the rest is as above. A delay alone changes neither.
	d.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	ctr["PushPhaseOver"], ctr["StartDeferred"], ctr["StartEnded"] = 14, 15, 16
	line2 := woofLine(d, total, 12, 13)
	if want := "most at a node 13); network 2's timings: forwards past the push phase 14; offers deferred within the " +
		"request delay 15, delays ended 16"; !strings.HasSuffix(line2, want) {
		t.Errorf("network 2's line doesn't end with %q:\n%s", want, line2)
	}
	for _, want := range []string{"seacast-go's Unpushed) 11, the relays' pushes included;", "discarded with an expired group) " +
		"not counted with the relays pushing, popped as kept and not reported written 3;", "kept 130, cancelled 3, sent once 2, projected 1;"} {
		if !strings.Contains(line2, want) {
			t.Errorf("network 2's line lacks %q:\n%s", want, line2)
		}
	}
	d.times = smallSGWoofTimes{0, 100 * time.Millisecond}
	if l := woofLine(d, total, 12, 13); !strings.Contains(l, "discarded with an expired group) 4, popped as kept") ||
		strings.Contains(l, "relays") || !strings.Contains(l, "network 2's timings") {
		t.Errorf("a delay alone: the line's snapshot or timings differ:\n%s", l)
	}
}

// smallSGWoofSetupNet3 is network 3's WOOF setup line at a largest chunk of 4,161 B, word for word as a
// 24-node trial of seacast-go printed it (seed 1024).
const smallSGWoofSetupNet3 = "seacast-go configured as WOOF (SMSG_SG_WOOF; seacast-rs's TypeParams::woof, EIP-8529): the aggregates " +
	"alone on the binding, no relations (every topic peer joined and told of each chunk), the source's push to 2 peers with " +
	"offers at publish, no other node pushing (R_NODE 0), one ask per peer and group with refill, rarest first, ask window = " +
	"promise 762.144ms (500 ms + 16 us x 16384 B: MAX_STARK_PROOF_SIZE / 64, the chunk ceiling pq-silver gives " +
	"TypeParams::woof; the cell's largest chunk carries 4161 B), no parking, gossip retransmission 1, no serve limit, no " +
	"IHAVE limits, push ties by a hash of chunk and peer, the writer's send_once; pq-silver's claim and rule as on the " +
	"aggregates' arm; SEGMENT_IWANT_DISCIPLINE_MS, SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS and " +
	"SEGMENT_MAX_IHAVE_MESSAGES don't act on seacast-go's nodes"

// TestSmallSGWoofSetup: without the timings, the setup line is network 3's, word for word. With KW1's, it names the
// relays' push within the phase in place of R_NODE 0, and the request delay after "rarest first", and is otherwise the
// same.
func TestSmallSGWoofSetup(t *testing.T) {
	sg := &smallSG{woof: newSmallSGWoofDiag(1, 1), woofChunkBytes: 4161}
	if got := sg.woofSetup(); got != smallSGWoofSetupNet3 {
		t.Errorf("network 3's setup line:\n%s\nwant\n%s", got, smallSGWoofSetupNet3)
	}
	sg.woof.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	pushed := "each relay's push of a chunk it forwards to 2 peers (R_NODE 2) within 250ms of its first chunk of the group, " +
		"and offers after (PUSH_PHASE, SMSG_SG_WOOF_PUSH_PHASE_MS)"
	delayed := "rarest first, no ask before 100ms from when the node learned of the group (REQUEST_DELAY, " +
		"SMSG_SG_WOOF_REQUEST_DELAY_MS), ask window"
	want := strings.Replace(strings.Replace(smallSGWoofSetupNet3, "no other node pushing (R_NODE 0)", pushed, 1),
		"rarest first, ask window", delayed, 1)
	if got := sg.woofSetup(); got != want {
		t.Errorf("network 2's setup line:\n%s\nwant\n%s", got, want)
	}
}

// TestSmallSGWoofOpts: opts gives a WOOF node the arm's settings, the window at the chunk ceiling, and the writer's
// Popped, which counts node 0's pushes of its own message 0 and not node 1's pops of it.
func TestSmallSGWoofOpts(t *testing.T) {
	const n = 2
	g := aggGroup(1)
	sg := &smallSG{cp: newSeacastGoPath(t, n), born: make([]time.Time, n), offersOnly: make([]bool, n),
		cfgs: make([]waggle.Config, n), stripe: -1, fanIn: 1, groupOf: map[seacast.GroupID]int{g: 0},
		w: &smallWorkload{pub: []int{0}, need: []int{smallSGWoofChunks}}, woof: newSmallSGWoofDiag(n, 1)}
	sg.opts(0, 8, 1000*1000*1000)
	sg.opts(1, 8, 1000*1000*1000)
	nc, wc := sg.cfgs[0].Driver.Node, sg.cfgs[0].Driver.Writer
	if want := 762144 * time.Microsecond; nc.Window != want || nc.Promise != want || !nc.OneAskPerPeer || nc.Relations ||
		!wc.SendOnce {
		t.Errorf("node 0: window %v, promise %v, one ask %v, relations %v, send_once %v; want %v, %v, true, false, true",
			nc.Window, nc.Promise, nc.OneAskPerPeer, nc.Relations, wc.SendOnce, want, want)
	}
	if wc.Popped == nil || sg.cfgs[1].Driver.Writer.Popped == nil {
		t.Fatal("a WOOF node's writer has no Popped")
	}
	push := seacast.EntryItem{Msg: seacast.Chunk{Group: g, Index: 1}, Marks: seacast.MarkPush}
	wc.Popped(seacast.End{}, push, seacast.PopKept, 0)
	if got := sg.woof.pops[seacast.PopKept].Load(); got != 1 {
		t.Errorf("after node 0's pop of its own push: kept pops %d, want 1", got)
	}
	sg.cfgs[1].Driver.Writer.Popped(seacast.End{}, push, seacast.PopKept, 0)
	if got := sg.woof.pops[seacast.PopKept].Load(); got != 1 {
		t.Errorf("after node 1's pop of node 0's push: kept pops %d, want 1", got)
	}
	if nc.PushPhase != 0 || nc.StartDelay != 0 || nc.RNodes[smallSGTypeAggregate] != 0 {
		t.Errorf("network 3's node 0: PushPhase %v, StartDelay %v, R_NODE %d; want 0, 0, 0", nc.PushPhase, nc.StartDelay,
			nc.RNodes[smallSGTypeAggregate])
	}
	// Network 2's timings reach the node's settings.
	sg.woof.times = smallSGWoofTimes{250 * time.Millisecond, 100 * time.Millisecond}
	sg.opts(0, 8, 1000*1000*1000)
	if nc := sg.cfgs[0].Driver.Node; nc.PushPhase != 250*time.Millisecond || nc.StartDelay != 100*time.Millisecond ||
		nc.RNodes[smallSGTypeAggregate] != 2 {
		t.Errorf("network 2's node 0: PushPhase %v, StartDelay %v, R_NODE %d; want 250ms, 100ms, 2", nc.PushPhase,
			nc.StartDelay, nc.RNodes[smallSGTypeAggregate])
	}
}

// TestSmallSGWoofPublishResult: a refused publish is an error and leaves the message unpublished; an admitted one is
// published; one admitted to no peer is published and an error.
func TestSmallSGWoofPublishResult(t *testing.T) {
	sg := &smallSG{woof: newSmallSGWoofDiag(1, 3), offersOnly: make([]bool, 1)}
	if err := sg.publishResult(0, 0, seacast.PublishResult{Refused: true}); err == nil || sg.woof.published[0].Load() {
		t.Errorf("refused: error %v, published %v; want an error, unpublished", err, sg.woof.published[0].Load())
	}
	if err := sg.publishResult(1, 0, seacast.PublishResult{PeersAdmitted: 2}); err != nil || !sg.woof.published[1].Load() {
		t.Errorf("admitted: error %v, published %v; want none, published", err, sg.woof.published[1].Load())
	}
	if err := sg.publishResult(2, 0, seacast.PublishResult{}); err == nil || !sg.woof.published[2].Load() {
		t.Errorf("admitted to none: error %v, published %v; want an error, published", err, sg.woof.published[2].Load())
	}
	if a, b, c := sg.published.Load(), sg.refused.Load(), sg.admitted.Load(); a != 3 || b != 1 || c != 1 {
		t.Errorf("published %d, refused %d, admitted %d; want 3, 1, 1", a, b, c)
	}
}

// TestSmallSGAggregateRelinks: the link notices past each peer's first. P's first and Q's count nothing; P's second
// and third count one each.
func TestSmallSGAggregateRelinks(t *testing.T) {
	a := newSmallSGAggregate(newSmallSGAggRule(func(int) int { return 0 }, &smallSGAggStats{}), nil, nil)
	for _, c := range []struct {
		p    peer.ID
		want int
	}{{"P", 0}, {"Q", 0}, {"P", 1}, {"P", 2}} {
		a.Linked(c.p)
		if got := a.relinks(); got != c.want {
			t.Errorf("after a notice of %s: relinks %d, want %d", c.p, got, c.want)
		}
	}
}

// TestSmallSGWoofPopFate: the writer's sent-once fate has its own place in the repair-late log, named only when it
// happened. No arm writes it to the repair-late log yet: SEGMENT_REPAIR_LATE logs pops, and a WOOF cell, the one arm
// with send_once, refuses it (SMSG_SG_KINDS). The WOOF arm's slot line counts its sources' sent-once pops instead.
func TestSmallSGWoofPopFate(t *testing.T) {
	if got := armPopFate(seacast.PopSentOnce); got != repairPopSentOnce {
		t.Errorf("PopSentOnce maps to %d, want %d", got, repairPopSentOnce)
	}
	if got := armPopFate(seacast.PopKept); got != repairPopKept {
		t.Errorf("PopKept maps to %d, want %d", got, repairPopKept)
	}
	before := repairPopLine([]repairPop{{fate: repairPopKept, n: 2, waited: time.Millisecond}})
	if strings.Contains(before, "sent once") {
		t.Errorf("a line without sent-once pops names them: %s", before)
	}
	after := repairPopLine([]repairPop{{fate: repairPopKept, n: 2, waited: time.Millisecond}, {fate: repairPopSentOnce, n: 1}})
	if !strings.Contains(after, "; sent once 1") {
		t.Errorf("a line with one sent-once pop doesn't say so: %s", after)
	}
}
