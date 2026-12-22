package segmentintegrationtest

// SMSG_ORDER=<kind>[,<kind>...] records, at every node, each frame or chunk of the named kinds' messages as the node
// reads it, on either arm: on the fork, each frame pubsub delivers (DeliverMessage) or sees again (DuplicateMessage);
// on seacast-go, each chunk its binding reads, with the kind of write that sent it (a push, an answer, a repair). Each
// slot's line reads the record per kind: how many arrivals a node took to hold a message's K distinct frames, how
// many of them were copies of what it held, from how many senders the K came, when its 1st, 2nd, 4th, 9th and K-th
// distinct frames came after the release, by what kind of write the K came (seacast-go), and how alike the nodes'
// first arrivals were.

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// smallArrival is one frame or chunk a node read.
type smallArrival struct {
	at    int64   // virtual UnixNano
	from  peer.ID // the sender
	index int32   // the frame's index in its message, which is the chunk's index on seacast-go
	dup   bool    // the node had read this index of this message before
	// mark is the sender's kind of write on seacast-go (seacastGoWritePush, ...Answer, ...Repair, ...Other),
	// orderUnmatched when the record holds no write of it, and orderNoMark on the fork, whose frames carry none. A
	// seacast-go read records orderPending, which the slot's line resolves: the driver reports a batch's writes only
	// once the whole batch is sent, which can be after the reader read its first chunks.
	mark int8
}

const (
	orderNoMark    int8 = -1
	orderUnmatched int8 = -2
	orderPending   int8 = -3
)

// smallOrderWrite is one chunk seacast-go's writer wrote: its writer, its reader, its message and its index.
type smallOrderWrite struct {
	from, to   int
	msg, index int32
}

// smallOrder is SMSG_ORDER's record.
type smallOrder struct {
	on  map[int]bool       // the kinds recorded, by kind number; read only once made
	mu  []sync.Mutex       // each node's, over its rows of log and held
	log [][][]smallArrival // [node][message]: the node's arrivals in the order it read them
	// held is each (node, message) pair's indices read, a bit each (an index is below 256).
	held [][][4]uint64
	// marks is seacast-go's writes of the recorded kinds' chunks, oldest first for each writer, reader and chunk: the
	// reader's reads of the chunk from the writer take them in the order it read them.
	marksMu sync.Mutex
	marks   map[smallOrderWrite][]int8
}

// smallOrderFromEnv reads SMSG_ORDER, SMSG_BG's kinds, each once, and SMSG_ORDER_DUMP, a file the record's arrivals
// are appended to each slot (dump), which needs SMSG_ORDER. It returns nil and "" without them.
func smallOrderFromEnv(t *testing.T, cfg smallConfig) (map[string]bool, string) {
	t.Helper()
	names, dump := os.Getenv("SMSG_ORDER"), os.Getenv("SMSG_ORDER_DUMP")
	if names == "" {
		if dump != "" {
			t.Fatal("SMSG_ORDER_DUMP is SMSG_ORDER's record, and needs it")
		}
		return nil, ""
	}
	smallKindMatch(t, cfg, names, "SMSG_ORDER") // each one of SMSG_BG's kinds, once
	on := map[string]bool{}
	for _, name := range strings.Split(names, ",") {
		on[name] = true
	}
	return on, dump
}

// newSmallOrder makes the record for the kinds named, over n nodes; nil when none is named.
func newSmallOrder(w *smallWorkload, names map[string]bool, n int) *smallOrder {
	if len(names) == 0 {
		return nil
	}
	o := &smallOrder{on: map[int]bool{}, mu: make([]sync.Mutex, n), log: make([][][]smallArrival, n),
		held: make([][][4]uint64, n), marks: map[smallOrderWrite][]int8{}}
	for c, kd := range w.kinds {
		if c > 0 && names[kd.spec.name] {
			o.on[c] = true
		}
	}
	for i := range n {
		o.log[i] = make([][]smallArrival, len(w.msgs))
		o.held[i] = make([][4]uint64, len(w.msgs))
	}
	return o
}

// add records that node i read index of message k from the sender.
func (o *smallOrder) add(i int, k int32, index int32, from peer.ID, mark int8) {
	o.mu[i].Lock()
	defer o.mu[i].Unlock()
	h := &o.held[i][k]
	w, b := index/64, uint64(1)<<(index%64)
	dup := h[w]&b != 0
	h[w] |= b
	o.log[i][k] = append(o.log[i][k], smallArrival{at: time.Now().UnixNano(), from: from, index: index, dup: dup, mark: mark})
}

// wrote records seacast-go's write of index of message k from node from to node to, of kind kind.
func (o *smallOrder) wrote(from, to int, k, index int32, kind int8) {
	key := smallOrderWrite{from, to, k, index}
	o.marksMu.Lock()
	o.marks[key] = append(o.marks[key], kind)
	o.marksMu.Unlock()
}

// markOf takes the oldest write of index of message k from node from to node to, orderUnmatched when the record
// holds none.
func (o *smallOrder) markOf(from, to int, k, index int32) int8 {
	key := smallOrderWrite{from, to, k, index}
	o.marksMu.Lock()
	defer o.marksMu.Unlock()
	q := o.marks[key]
	if len(q) == 0 {
		return orderUnmatched
	}
	if len(q) == 1 {
		delete(o.marks, key)
	} else {
		o.marks[key] = q[1:]
	}
	return q[0]
}

// smallOrderSteps is the distinct frames at which a pair's times are read: the 1st, 2nd, 4th and 9th, and the K-th
// (the last place); a step at or past K is left out.
var smallOrderSteps = []int{1, 2, 4, 9}

// smallOrderPair is one (node, message) pair's reading of its log.
type smallOrderPair struct {
	got      bool // the node read the message's K-th distinct frame
	arrivals int  // the arrivals to the K-th distinct one, it included (all of them when the pair has no K-th)
	dups     int  // of them, copies of an index the node held
	senders  int  // the senders of the K distinct ones (of the distinct ones, when fewer)
	// at is the time from the release to each step's distinct frame and, last, to the K-th; -1 when not reached.
	at [5]time.Duration
	// toArr is the arrival record's instant (rec.arr) minus the K-th's; valid when got and the record has an arrival.
	toArr  time.Duration
	hasArr bool
	// marks counts the K distinct ones by the kind of write that sent them: seacastGoWriteKinds kinds, then
	// orderUnmatched's; the fork's frames count nowhere. lastMarks counts the last smallOrderLast of the K the same
	// way, and markAt holds each of the K's time from the release by the same kinds.
	marks, lastMarks [seacastGoWriteKinds + 1]int
	markAt           [seacastGoWriteKinds + 1][]time.Duration
	topFrom          int   // the most of the K distinct ones that came from one sender
	firstIndex       int32 // the index of the pair's first arrival, -1 when it has none
}

// smallOrderLast is the last distinct frames of the K that lastMarks counts: where a node's fill ends.
const smallOrderLast = 4

// smallOrderMark is a mark's place in smallOrderPair's counts, -1 for the fork's (none).
func smallOrderMark(m int8) int {
	switch {
	case m >= 0 && int(m) < seacastGoWriteKinds:
		return int(m)
	case m == orderUnmatched || m == orderPending:
		return seacastGoWriteKinds
	}
	return -1
}

// smallOrderRead reads one pair's log: rel is the message's release and arr the pair's arrival record (0 = none),
// both virtual UnixNano, and need is K.
func smallOrderRead(log []smallArrival, rel, arr int64, need int) smallOrderPair {
	p := smallOrderPair{firstIndex: -1}
	for j := range p.at {
		p.at[j] = -1
	}
	if len(log) > 0 {
		p.firstIndex = log[0].index
	}
	from := map[peer.ID]int{}
	distinct := 0
	for _, a := range log {
		p.arrivals++
		if a.dup {
			p.dups++
			continue
		}
		distinct++
		from[a.from]++
		p.topFrom = max(p.topFrom, from[a.from])
		if m := smallOrderMark(a.mark); m >= 0 {
			p.marks[m]++
			p.markAt[m] = append(p.markAt[m], time.Duration(a.at-rel))
			if distinct > need-smallOrderLast {
				p.lastMarks[m]++
			}
		}
		for j, s := range smallOrderSteps {
			if distinct == s && s < need {
				p.at[j] = time.Duration(a.at - rel)
			}
		}
		if distinct == need {
			p.got = true
			p.at[len(p.at)-1] = time.Duration(a.at - rel)
			if arr != 0 {
				p.toArr, p.hasArr = time.Duration(arr-a.at), true
			}
			break
		}
	}
	p.senders = len(from)
	return p
}

// resolve gives node i's pending arrivals of message k their writes, in the order the node read them; idx is a
// sender's node number (-1 when unknown).
func (o *smallOrder) resolve(i, k int, idx func(peer.ID) int) {
	for j := range o.log[i][k] {
		if a := &o.log[i][k][j]; a.mark == orderPending {
			a.mark = o.markOf(idx(a.from), i, int32(k), a.index) // lint:ignore uintcast -- k is below the cell's message count.
		}
	}
}

// line is slot s's reading of each recorded kind, over every pair of a released message of the slot and one of its
// members but its publisher. arm names the kind's arm ("seacast-go" or "the fork"), and idx a sender's node number (-1 when
// unknown), for seacast-go's writes. Read in the slot's global step.
func (o *smallOrder) line(w *smallWorkload, rec *smallRecords, s int, arm func(c int) string, idx func(peer.ID) int) string {
	q := func(ds []time.Duration) string {
		if len(ds) == 0 {
			return "none"
		}
		p50, p90, _, _ := smallQuantiles(ds, 0)
		return fmt.Sprintf("p50 %s p90 %s", smallMs(p50), smallMs(p90))
	}
	qi := func(vs []int) string {
		if len(vs) == 0 {
			return "none"
		}
		sort.Ints(vs)
		r := func(p float64) int { return vs[max(int(math.Ceil(p*float64(len(vs))))-1, 0)] }
		return fmt.Sprintf("p50 %d p90 %d max %d", r(0.5), r(0.9), vs[len(vs)-1])
	}
	var parts []string
	cs := make([]int, 0, len(o.on))
	for c := range o.on {
		cs = append(cs, c)
	}
	sort.Ints(cs)
	for _, c := range cs {
		var pairs []smallOrderPair
		need, noK := 0, 0
		for k := s * w.perSlot; k < (s+1)*w.perSlot && k < len(w.msgs); k++ {
			rel := rec.pub[k].Load()
			if w.kind[k] != c || rel == 0 || rec.skipped[k].Load() {
				continue
			}
			need = w.need[k]
			for i := range o.log {
				if i == w.pub[k] || !w.isMember(i, k) { // a kind's members only: a column's topic has a subset
					continue
				}
				o.mu[i].Lock()
				if arm(c) == "seacast-go" {
					o.resolve(i, k, idx)
				}
				p := smallOrderRead(o.log[i][k], rel, rec.arr[i][k].Load(), w.need[k])
				o.mu[i].Unlock()
				if !p.got {
					noK++
				}
				pairs = append(pairs, p)
			}
		}
		var arrivals, dups, senders, topFrom []int
		steps := make([][]time.Duration, 5)
		var toArr []time.Duration
		var marks, lastMarks [seacastGoWriteKinds + 1]int
		var markAt [seacastGoWriteKinds + 1][]time.Duration
		early, firstAt := 0, map[int32]int{}
		for _, p := range pairs {
			if p.firstIndex >= 0 {
				firstAt[p.firstIndex]++
			}
			if !p.got {
				continue
			}
			arrivals, dups, senders = append(arrivals, p.arrivals), append(dups, p.dups), append(senders, p.senders)
			topFrom = append(topFrom, p.topFrom)
			for j, d := range p.at {
				if d >= 0 {
					steps[j] = append(steps[j], d)
				}
			}
			switch {
			case p.hasArr && p.toArr < 0:
				early++
			case p.hasArr:
				toArr = append(toArr, p.toArr)
			}
			for j := range p.marks {
				marks[j] += p.marks[j]
				lastMarks[j] += p.lastMarks[j]
				markAt[j] = append(markAt[j], p.markAt[j]...)
			}
		}
		var at []string
		for j, st := range smallOrderSteps {
			if st < need {
				at = append(at, fmt.Sprintf("%d: %s", st, q(steps[j])))
			}
		}
		at = append(at, fmt.Sprintf("K-th: %s", q(steps[len(steps)-1])))
		by := "none (the fork's frames carry no mark)"
		if arm(c) == "seacast-go" {
			kinds := func(ms [seacastGoWriteKinds + 1]int) string {
				return fmt.Sprintf("push %d, answer %d, repair %d, other %d, unmatched %d", ms[seacastGoWritePush],
					ms[seacastGoWriteAnswer], ms[seacastGoWriteRepair], ms[seacastGoWriteOther], ms[seacastGoWriteKinds])
			}
			by = fmt.Sprintf("%s; the last %d of the K: %s; the K's times from the release, pushes %s, answers %s, "+
				"repairs %s", kinds(marks), smallOrderLast, kinds(lastMarks), q(markAt[seacastGoWritePush]),
				q(markAt[seacastGoWriteAnswer]), q(markAt[seacastGoWriteRepair]))
		}
		top, topN, data := int32(-1), 0, 0
		for j, m := range firstAt {
			if m > topN || (m == topN && j < top) {
				top, topN = j, m
			}
			if int(j) < need {
				data += m
			}
		}
		parts = append(parts, fmt.Sprintf("kind %s (%s): %d pairs, %d without the K-th (K = %d); to the K-th distinct, "+
			"arrivals %s, of them duplicates %s; senders of the K %s, the most of the K from one sender %s; the distinct "+
			"frames from the release, %s; the arrival record after the K-th %s (%d pairs before it); the K by write: %s; "+
			"first arrivals: %d distinct indices, index %d at %d pairs, data indices (below K) at %d of %d",
			w.kinds[c].spec.name, arm(c), len(pairs), noK, need, qi(arrivals), qi(dups), qi(senders), qi(topFrom),
			strings.Join(at, ", "), q(toArr), early, by, len(firstAt), top, topN, data, len(pairs)))
	}
	return fmt.Sprintf("arrival order, slot %d: %s", s+1, strings.Join(parts, " | "))
}

// dump appends slot s's arrivals of each recorded kind to path (SMSG_ORDER_DUMP), one line an arrival, tab-separated:
// the slot, the message, its kind, the node, the arrival's place in the node's log, its time from the release in
// microseconds, the index, the sender's node number (-1 unknown), 1 for a duplicate, the write's kind (push, answer,
// repair, other, unmatched, or - on the fork), 1 when the node is the message's publisher, 1 when it is a member, and
// the message's K. Called after line, which resolves seacast-go's writes.
func (o *smallOrder) dump(path string, w *smallWorkload, rec *smallRecords, s int, idx func(peer.ID) int) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	var b strings.Builder
	names := map[int]string{seacastGoWritePush: "push", seacastGoWriteAnswer: "answer", seacastGoWriteRepair: "repair",
		seacastGoWriteOther: "other", seacastGoWriteKinds: "unmatched"}
	for k := s * w.perSlot; k < (s+1)*w.perSlot && k < len(w.msgs); k++ {
		rel := rec.pub[k].Load()
		if !o.on[w.kind[k]] || rel == 0 {
			continue
		}
		flag := func(b bool) int {
			if b {
				return 1
			}
			return 0
		}
		for i := range o.log {
			pub, member := flag(i == w.pub[k]), flag(w.isMember(i, k))
			o.mu[i].Lock()
			for j, a := range o.log[i][k] {
				mark := "-"
				if m := smallOrderMark(a.mark); m >= 0 {
					mark = names[m]
				}
				fmt.Fprintf(&b, "%d\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%d\t%d\t%d\n", s+1, k, w.kinds[w.kind[k]].spec.name, i,
					j, (a.at-rel)/1000, a.index, idx(a.from), flag(a.dup), mark, pub, member, w.need[k])
			}
			o.mu[i].Unlock()
		}
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// TestSmallOrder is Addendum 3g's KA-S3g-1 for SMSG_ORDER's record: add marks a copy of an index the node read before
// as a duplicate; markOf hands a writer's writes of a chunk to its reader oldest first, then none; smallOrderRead
// counts a pair's arrivals, duplicates, senders and writes to the K-th distinct frame and no further, its times from
// the release at the 1st, 2nd and K-th, and the arrival record's lag; and line and dump read a slot's pairs of a
// message and a member but the publisher.
func TestSmallOrder(t *testing.T) {
	w := &smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "votes"}},
		{spec: smallKindSpec{name: "block"}, member: [][]bool{{true, true, true}}}},
		msgs: make([][][]byte, 1), kind: []int{1}, subnet: []int{0}, need: []int{3}, pub: []int{0}, perSlot: 1}
	o := newSmallOrder(w, map[string]bool{"block": true}, 3)
	if !o.on[1] || o.on[0] {
		t.Fatalf("on %v, want the block (kind 1) only", o.on)
	}
	o.add(1, 0, 3, "a", orderPending)
	o.add(1, 0, 3, "b", orderPending)
	o.add(1, 0, 70, "b", orderPending) // an index in the second word of the bits
	if l := o.log[1][0]; len(l) != 3 || l[0].dup || !l[1].dup || l[2].dup {
		t.Errorf("node 1's log %+v: want the second read of index 3 a duplicate, the others not", l)
	}
	o.wrote(2, 1, 0, 3, seacastGoWritePush)
	o.wrote(2, 1, 0, 3, seacastGoWriteAnswer)
	if a, b, c := o.markOf(2, 1, 0, 3), o.markOf(2, 1, 0, 3), o.markOf(2, 1, 0, 3); a != seacastGoWritePush ||
		b != seacastGoWriteAnswer || c != orderUnmatched {
		t.Errorf("markOf: %d, %d, %d; want push, answer, unmatched", a, b, c)
	}

	log := []smallArrival{
		{at: 1100, from: "A", index: 5, mark: seacastGoWritePush},
		{at: 1200, from: "A", index: 5, dup: true, mark: seacastGoWritePush},
		{at: 1300, from: "B", index: 0, mark: seacastGoWriteAnswer},
		{at: 1500, from: "B", index: 7, mark: orderUnmatched},     // the K-th (K = 3)
		{at: 1600, from: "C", index: 2, mark: seacastGoWritePush}, // after the K-th: not counted
	}
	p := smallOrderRead(log, 1000, 1550, 3)
	want := smallOrderPair{got: true, arrivals: 4, dups: 1, senders: 2, topFrom: 2, at: [5]time.Duration{100, 300, -1, -1, 500},
		toArr: 50, hasArr: true, firstIndex: 5}
	want.marks[seacastGoWritePush], want.marks[seacastGoWriteAnswer], want.marks[seacastGoWriteKinds] = 1, 1, 1
	want.lastMarks = want.marks // the last 4 of 3: all of them
	want.markAt[seacastGoWritePush] = []time.Duration{100}
	want.markAt[seacastGoWriteAnswer] = []time.Duration{300}
	want.markAt[seacastGoWriteKinds] = []time.Duration{500}
	if !reflect.DeepEqual(p, want) {
		t.Errorf("smallOrderRead:\n got %+v\nwant %+v", p, want)
	}
	p = smallOrderRead(log, 1000, 0, 5)
	if p.got || p.arrivals != 5 || p.dups != 1 || p.senders != 3 || p.at[4] != -1 || p.hasArr || p.at[2] != 600 {
		t.Errorf("K = 5, not reached: %+v; want 5 arrivals, 1 duplicate, 3 senders, the 4th at 600, no K-th", p)
	}
	fork := smallOrderRead([]smallArrival{{at: 1100, from: "A", index: 1, mark: orderNoMark}}, 1000, 0, 1)
	if fork.marks != ([seacastGoWriteKinds + 1]int{}) || !fork.got || fork.at[4] != 100 || fork.at[0] != -1 {
		t.Errorf("a fork frame: %+v; want no write counted, the K-th (K = 1) at 100 and no 1st step", fork)
	}

	// line: node 0 published; node 1 reads indices 3, 3 again and 70 (K = 3: no K-th); node 2 reads 0, 1, 2 from
	// node 1, by push, answer, push.
	rec := &smallRecords{arr: make([][]atomic.Int64, 3), pub: make([]atomic.Int64, 1), skipped: make([]atomic.Bool, 1)}
	for i := range rec.arr {
		rec.arr[i] = make([]atomic.Int64, 1)
	}
	ms := func(n int64) int64 { return n * int64(time.Millisecond) }
	o2 := newSmallOrder(w, map[string]bool{"block": true}, 3)
	o2.log[1][0] = []smallArrival{{at: ms(1100), from: "n2", index: 3, mark: orderPending},
		{at: ms(1150), from: "n0", index: 3, dup: true, mark: orderPending}, {at: ms(1200), from: "n0", index: 70, mark: orderPending}}
	o2.log[2][0] = []smallArrival{{at: ms(1100), from: "n1", index: 0, mark: orderPending},
		{at: ms(1200), from: "n1", index: 1, mark: orderPending}, {at: ms(1400), from: "n1", index: 2, mark: orderPending}}
	o2.log[0][0] = []smallArrival{{at: ms(1000), from: "n0", index: 9, mark: orderNoMark}} // the publisher's: left out of line
	for j, m := range []int8{seacastGoWritePush, seacastGoWriteAnswer, seacastGoWritePush} {
		o2.wrote(1, 2, 0, int32(j), m) // lint:ignore uintcast -- j is below 3.
	}
	rec.pub[0].Store(ms(1000))
	rec.arr[2][0].Store(ms(1400))
	ids := map[peer.ID]int{"n0": 0, "n1": 1, "n2": 2}
	idx := func(p peer.ID) int {
		if j, ok := ids[p]; ok {
			return j
		}
		return -1
	}
	got := o2.line(w, rec, 0, func(int) string { return "seacast-go" }, idx)
	for _, s := range []string{"kind block (seacast-go): 2 pairs, 1 without the K-th (K = 3)", "arrivals p50 3 p90 3 max 3",
		"of them duplicates p50 0", "senders of the K p50 1", "the most of the K from one sender p50 3",
		"1: p50 100ms p90 100ms, 2: p50 200ms p90 200ms, K-th: p50 400ms p90 400ms",
		"the arrival record after the K-th p50 0ms p90 0ms (0 pairs before it)",
		"the K by write: push 2, answer 1, repair 0, other 0, unmatched 0; the last 4 of the K: push 2, answer 1",
		"pushes p50 100ms p90 400ms, answers p50 200ms p90 200ms, repairs none",
		"first arrivals: 2 distinct indices, index 0 at 1 pairs, data indices (below K) at 1 of 2"} {
		if !strings.Contains(got, s) {
			t.Errorf("line %q lacks %q", got, s)
		}
	}
	w.kinds[1].member[0][1] = false // node 1 outside the message's topic: its pair is left out
	if got := o2.line(w, rec, 0, func(int) string { return "seacast-go" }, idx); !strings.Contains(got, "1 pairs, 0 without the K-th") {
		t.Errorf("node 1 not a member: line %q, want 1 pair, 0 without the K-th", got)
	}
	w.kinds[1].member[0][1] = true
	path := t.TempDir() + "/order.tsv"
	if err := o2.dump(path, w, rec, 0, idx); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	want7 := []string{"1\t0\tblock\t0\t0\t0\t9\t0\t0\t-\t1\t1\t3", "1\t0\tblock\t1\t0\t100000\t3\t2\t0\tunmatched\t0\t1\t3",
		"1\t0\tblock\t1\t1\t150000\t3\t0\t1\tunmatched\t0\t1\t3", "1\t0\tblock\t1\t2\t200000\t70\t0\t0\tunmatched\t0\t1\t3",
		"1\t0\tblock\t2\t0\t100000\t0\t1\t0\tpush\t0\t1\t3", "1\t0\tblock\t2\t1\t200000\t1\t1\t0\tanswer\t0\t1\t3",
		"1\t0\tblock\t2\t2\t400000\t2\t1\t0\tpush\t0\t1\t3"}
	if !reflect.DeepEqual(lines, want7) {
		t.Errorf("dump:\n got %q\nwant %q", lines, want7)
	}
}
