package segmentintegrationtest

import (
	"context"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The staggered aggregators of consensus-specs' pq branch at b73c6956b0 (validator.md:
// AGGREGATORS_PER_COMMITTEE, the per-position cutoff and broadcast times, should_broadcast_aggregate;
// p2p-interface.md: the aggregate topic's subset rule), for BG=pqspec.
//
// An SMSG_BG kind with stagger=<P>:<collect ms>:<step ms> has P aggregators a committee: its count
// is committees x P, and its m-th message of a slot is committee m / P's aggregate at position
// m % P. The P positions of a committee are distinct nodes, drawn as the kind's pubs says. Position
// p collects the votes of its committee's subnet (the committee mod SMSG_SUBNETS: the committees
// without simulated votes take a simulated committee's votes, each on its own aggregators) that it
// holds at collect + p x step, and releases its aggregate at at + p x step. Each aggregate's vote
// set is kept beside the message (smallRecords.aggSet), where a real node reads the aggregation
// bits.
//
// skip=covered applies should_broadcast_aggregate: at its release, position p sends nothing if an
// aggregate of its committee that it holds covers every vote it collected.
//
// ignore=subset applies the aggregate topic's [IGNORE] rule: a node ignores an aggregate whose votes
// are all in one of the same committee that it has already accepted. On a kind sent whole it is
// gossip validation. Under SEACAST a node forwards an aggregate's chunks before it decodes it, so on
// a kind of SMSG_SEG_KINDS the rule acts only under SMSG_SEG_IGNORE=decode: a node judges the
// aggregate at its decode (level 3, the application's check, seacast-lite.md §3) and drops an
// ignored one's group there as drop_group does (§4.6), through pubsub's ExpireMessages. Without it
// the rule is not applied to a SEACAST kind ("off").
//
// The delivery lines count a pair (node, aggregate) only when that aggregate arrived, so an
// aggregate a node ignored under gossip validation reads as missing there although the node holds
// its votes. smallVoteCover's line reads the votes instead: when each node first held an aggregate
// carrying each vote, the same for every rule.
type smallStagger struct {
	positions     int
	collect, step time.Duration
	skip          bool // skip=covered
	subset        bool // ignore=subset
}

// smallStaggerFromFields reads a kind's stagger=, skip= and ignore= fields, deleting them from kv.
func smallStaggerFromFields(t *testing.T, name string, kv map[string]string) smallStagger {
	t.Helper()
	var st smallStagger
	if v, ok := kv["stagger"]; ok {
		delete(kv, "stagger")
		f := strings.Split(v, ":")
		ok := len(f) == 3
		nums := make([]int, 3)
		for i := range f {
			if !ok {
				break
			}
			n, err := strconv.Atoi(f[i])
			ok = err == nil && n >= 0
			nums[i] = n
		}
		if !ok || nums[0] < 1 {
			t.Fatalf("SMSG_BG kind %s: bad stagger=%q (want <positions>:<collect ms>:<step ms>, positions at least 1)", name, v)
		}
		st = smallStagger{positions: nums[0], collect: time.Duration(nums[1]) * time.Millisecond, step: time.Duration(nums[2]) * time.Millisecond}
	}
	if v, ok := kv["skip"]; ok {
		delete(kv, "skip")
		if v != "covered" {
			t.Fatalf("SMSG_BG kind %s: bad skip=%q (want covered)", name, v)
		}
		st.skip = true
	}
	if v, ok := kv["ignore"]; ok {
		delete(kv, "ignore")
		if v != "subset" {
			t.Fatalf("SMSG_BG kind %s: bad ignore=%q (want subset)", name, v)
		}
		st.subset = true
	}
	if (st.skip || st.subset) && st.positions == 0 {
		t.Fatalf("SMSG_BG kind %s: skip= and ignore= need stagger=", name)
	}
	return st
}

// check refuses a stagger that the kind's other fields contradict.
func (st smallStagger) check(t *testing.T, k smallKindSpec) {
	t.Helper()
	if st.positions == 0 {
		return
	}
	last := k.at + time.Duration(st.positions-1)*st.step
	switch {
	case k.topics != 1:
		t.Fatalf("SMSG_BG kind %s: stagger= needs topics=1 (one aggregate topic)", k.name)
	case k.count%st.positions != 0:
		t.Fatalf("SMSG_BG kind %s: stagger=%d positions, count=%d is not committees x positions", k.name, st.positions, k.count)
	case k.proposer:
		t.Fatalf("SMSG_BG kind %s: stagger= draws its own aggregators: pubs=tier:<name> or uniform, not proposer:", k.name)
	case st.collect >= k.at:
		t.Fatalf("SMSG_BG kind %s: a position collects until %v and releases at %v: the collection must end first", k.name, st.collect, k.at)
	case last >= k.cutoff:
		t.Fatalf("SMSG_BG kind %s: the last position releases at %v, not before the cutoff %v", k.name, last, k.cutoff)
	}
}

// times is position p's collection end and release, from the slot's start.
func (st smallStagger) times(at time.Duration, p int) (collect, release time.Duration) {
	return st.collect + time.Duration(p)*st.step, at + time.Duration(p)*st.step
}

func (st smallStagger) String() string {
	s := fmt.Sprintf("%d aggregators a committee, position p collecting until %v + p x %v and releasing at its release + p x %v",
		st.positions, st.collect, st.step, st.step)
	if st.skip {
		s += "; each skips when an aggregate of its committee that it holds covers its votes (should_broadcast_aggregate)"
	}
	if st.subset {
		s += "; a node ignores an aggregate whose votes are all in one it accepted (the topic's subset rule, on a kind sent whole)"
	}
	return s
}

// smallAggPlace is message k's place among its staggered kind's: its slot's first message, its
// committee, its position, and the message of its committee's position 0.
func (w *smallWorkload) smallAggPlace(k int) (slotFirst, committee, pos, first0 int) {
	c := w.kind[k]
	st := w.kinds[c].spec.stagger
	slotFirst = k / w.perSlot * w.perSlot
	m := k - slotFirst - w.kinds[c].first
	committee, pos = m/st.positions, m%st.positions
	return slotFirst, committee, pos, k - pos
}

// smallVoteSet is the set of the slot's votes (bit j for vote slotFirst + j) of the given subnet
// that node i published or held at until (virtual UnixNano).
func smallVoteSet(w *smallWorkload, rec *smallRecords, i, slotFirst, subnet int, until int64) []uint64 {
	set := make([]uint64, (w.votes+63)/64)
	for j := range w.votes {
		x := slotFirst + j
		if w.subnet[x] != subnet {
			continue
		}
		if at := rec.arr[i][x].Load(); w.pub[x] == i || (at != 0 && at <= until) {
			set[j/64] |= 1 << (j % 64)
		}
	}
	return set
}

// setCovers says whether every vote of b is in a.
func setCovers(a, b []uint64) bool {
	for i := range b {
		if b[i]&^a[i] != 0 {
			return false
		}
	}
	return true
}

func setCount(a []uint64) int {
	n := 0
	for _, x := range a {
		n += bits.OnesCount64(x)
	}
	return n
}

// smallCoveringPosition is should_broadcast_aggregate's test for set at message k's aggregator,
// node i: the first other position of k's committee whose aggregate i holds (a non-zero arrival)
// and whose votes cover set, or -1 when there is none. Only the same committee's aggregates count.
func smallCoveringPosition(w *smallWorkload, rec *smallRecords, k, i int, set []uint64) int {
	_, _, pos, first0 := w.smallAggPlace(k)
	for q := range w.kinds[w.kind[k]].spec.stagger.positions {
		kq := first0 + q
		if q == pos || rec.arr[i][kq].Load() == 0 {
			continue
		}
		if other := rec.aggSet[kq].Load(); other != nil && setCovers(*other, set) {
			return q
		}
	}
	return -1
}

// smallAggregate is aggregate k's aggregator at its release, slotStart its slot's start in the
// aggregator's bubble: it collects its vote set, keeps it beside the message, and says whether to
// send (false: skipped under skip=covered, recorded in rec.skipped and logged with its position).
func smallAggregate(t *testing.T, w *smallWorkload, rec *smallRecords, k int, slotStart time.Time) bool {
	c := w.kind[k]
	st := w.kinds[c].spec.stagger
	slotFirst, committee, pos, _ := w.smallAggPlace(k)
	i := w.pub[k]
	collect, _ := st.times(w.kinds[c].spec.at, pos)
	set := smallVoteSet(w, rec, i, slotFirst, committee%w.kinds[0].spec.topics, slotStart.Add(collect).UnixNano())
	if st.skip {
		if q := smallCoveringPosition(w, rec, k, i, set); q >= 0 {
			rec.skipped[k].Store(true)
			t.Logf("        slot %d: aggregate of committee %d, position %d (node %d, %s): skipped at %v, its %d votes covered by position %d's %d",
				slotFirst/w.perSlot+1, committee, pos, i, w.class[i], w.offset[k], setCount(set), q, setCount(*rec.aggSet[k-pos+q].Load()))
			return false
		}
	}
	rec.aggSet[k].Store(&set)
	return true
}

// smallSubsetRule is one node's subset rule under ignore=subset: its aggregate-topic validator on a
// kind sent whole, its judge at decode under SMSG_SEG_IGNORE=decode.
type smallSubsetRule struct {
	w       *smallWorkload
	rec     *smallRecords
	mu      sync.Mutex
	acc     map[int]bool // the staggered aggregates the node has accepted
	ignored atomic.Int64
	dropped atomic.Int64 // SMSG_SEG_IGNORE=decode: the ignored aggregates whose group the node's ExpireMessages dropped
}

func newSmallSubsetRules(w *smallWorkload, rec *smallRecords, n int) []*smallSubsetRule {
	out := make([]*smallSubsetRule, n)
	for i := range out {
		out[i] = &smallSubsetRule{w: w, rec: rec, acc: map[int]bool{}}
	}
	return out
}

func (r *smallSubsetRule) validate(_ context.Context, _ peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
	f, ok := r.w.index[digestOf(msg.Data)]
	if !ok {
		return pubsub.ValidationAccept
	}
	if r.judge(int(r.w.frameMsg[f])) {
		return pubsub.ValidationIgnore
	}
	return pubsub.ValidationAccept
}

// judge is the rule on message k: true to ignore it (an accepted aggregate of its committee covers
// its votes), else it is accepted. A message that is no staggered aggregate is accepted unrecorded.
func (r *smallSubsetRule) judge(k int) bool {
	set := r.rec.aggSet[k].Load()
	if set == nil || r.w.kinds[r.w.kind[k]].spec.stagger.positions == 0 {
		return false
	}
	_, _, pos, first0 := r.w.smallAggPlace(k)
	r.mu.Lock()
	defer r.mu.Unlock()
	for q := range r.w.kinds[r.w.kind[k]].spec.stagger.positions {
		if kq := first0 + q; q != pos && r.acc[kq] && setCovers(*r.rec.aggSet[kq].Load(), *set) {
			r.ignored.Add(1)
			return true
		}
	}
	r.acc[k] = true
	return false
}

// smallStaggerReport is a staggered kind's line for one slot: by position, the aggregates sent and
// skipped and the votes a sent one carries; and the subset rule's ignores over the nodes since the
// last report.
func smallStaggerReport(t *testing.T, w *smallWorkload, rec *smallRecords, rules []*smallSubsetRule, kFirst, kLast int) {
	t.Helper()
	k := w.kinds[w.kind[kFirst]]
	st := k.spec.stagger
	sent, skipped, votes := make([]int, st.positions), make([]int, st.positions), make([]int, st.positions)
	for x := kFirst; x < kLast; x++ {
		_, _, pos, _ := w.smallAggPlace(x)
		switch {
		case rec.skipped[x].Load():
			skipped[pos]++
		case rec.aggSet[x].Load() != nil:
			sent[pos]++
			votes[pos] += setCount(*rec.aggSet[x].Load())
		}
	}
	parts, all := []string{}, 0
	for p := range st.positions {
		all += sent[p]
		mean := 0.0
		if sent[p] > 0 {
			mean = float64(votes[p]) / float64(sent[p])
		}
		parts = append(parts, fmt.Sprintf("position %d sent %d skipped %d (%.1f votes a sent one)", p, sent[p], skipped[p], mean))
	}
	ign := "not applied"
	if k.seg && !k.decodeRule && !k.holdRule {
		ign = "not applied (a SEACAST kind, without SMSG_SEG_IGNORE)"
	}
	if k.holdRule {
		ign = smallHoldLine(rec.hold, rec.holdFetch)
	}
	if rules != nil && (!k.seg || k.decodeRule) {
		var sum, drops int64
		for _, r := range rules {
			if r != nil {
				sum += r.ignored.Swap(0)
				drops += r.dropped.Swap(0)
			}
		}
		ign = fmt.Sprintf("%d ignores over the nodes", sum)
		if k.decodeRule {
			ign += fmt.Sprintf(", each at the node's decode, its group dropped there (%d drops done)", drops)
		}
	}
	t.Logf("        kind %s, aggregators: %d sent of %d (%d committees x %d positions); %s; the subset rule: %s",
		k.spec.name, all, kLast-kFirst, (kLast-kFirst)/st.positions, st.positions, strings.Join(parts, "; "), ign)
}

// smallVoteCover reads the votes that the sent aggregates of [kFirst, kLast) carry, committee by
// committee: for each node i with in(i) that is a member of the kind's topic, and each vote that an
// aggregate of a committee carries, the first time i held an aggregate of that committee carrying
// it (its own at its release, any other at its arrival there), from the earliest release of such an
// aggregate. A committee's votes are counted by its own aggregates only: a committee without
// simulated votes carries another's (smallAggregate), and its aggregates do not cover that one's.
// It returns the pairs, those held by cutoff, and the line.
func smallVoteCover(w *smallWorkload, rec *smallRecords, kFirst, kLast, n int, cutoff int64, in func(int) bool) (pairs, by int, line string) {
	st := w.kinds[w.kind[kFirst]].spec.stagger
	var ds []time.Duration
	cens, votes := 0, 0
	for c0 := kFirst; c0 < kLast; c0 += st.positions {
		var sent []int
		var union []uint64
		for k := c0; k < c0+st.positions; k++ {
			if s := rec.aggSet[k].Load(); s != nil && !rec.skipped[k].Load() {
				sent = append(sent, k)
				if union == nil {
					union = make([]uint64, len(*s))
				}
				for x := range *s {
					union[x] |= (*s)[x]
				}
			}
		}
		for j := range len(union) * 64 {
			if union[j/64]&(1<<(j%64)) == 0 {
				continue
			}
			votes++
			rel := int64(0)
			for _, k := range sent {
				if at := rec.pub[k].Load(); (*rec.aggSet[k].Load())[j/64]&(1<<(j%64)) != 0 && at != 0 && (rel == 0 || at < rel) {
					rel = at
				}
			}
			for i := range n {
				if !in(i) || !w.isMember(i, c0) {
					continue
				}
				held := int64(0)
				for _, k := range sent {
					if (*rec.aggSet[k].Load())[j/64]&(1<<(j%64)) == 0 {
						continue
					}
					at := rec.arr[i][k].Load()
					if w.pub[k] == i {
						at = rec.pub[k].Load()
					}
					if at != 0 && (held == 0 || at < held) {
						held = at
					}
				}
				if rel == 0 || held == 0 {
					cens++
					continue
				}
				ds = append(ds, time.Duration(held-rel))
				if held <= cutoff {
					by++
				}
			}
		}
	}
	p50, p90, p99, mx := smallQuantiles(ds, cens)
	pairs = len(ds) + cens
	return pairs, by, fmt.Sprintf("%d votes in the sent aggregates, %d (node, vote) pairs; held from the vote's first release p50 %s p90 %s p99 %s max %s; by the cutoff %d/%d (%.4f); not held at the slot's end %d",
		votes, pairs, smallMs(p50), smallMs(p90), smallMs(p99), smallMs(mx), by, pairs, float64(by)/float64(max(pairs, 1)), cens)
}

// newStaggerCase is the constructed case of TestStaggeredAggregators and TestSubsetAtDecode: four
// nodes, one slot of eight one-frame messages. Votes 0 and 2 are on subnet 0 (committee 0's), 1 and
// 3 on subnet 1; aggregates 4 and 5 are committee 0's positions 0 and 1 at nodes 2 and 3, 6 and 7
// committee 1's. Node 3, committee 0's position 1, holds votes 0, 2 and 1 by 3.3 s; it collects
// until 5.4 s. Every node is a member of every topic.
func newStaggerCase(slot time.Time) (*smallWorkload, *smallRecords) {
	ms := time.Millisecond
	at := func(d time.Duration) int64 { return slot.Add(d).UnixNano() }
	st := smallStagger{positions: 2, collect: 4800 * ms, step: 600 * ms, skip: true, subset: true}
	all := [][]bool{{true, true, true, true}, {true, true, true, true}}
	w := &smallWorkload{perSlot: 8, votes: 4, pub: []int{0, 1, 0, 1, 2, 3, 2, 3}, subnet: []int{0, 1, 0, 1, 0, 0, 0, 0},
		kind: []int{0, 0, 0, 0, 1, 1, 1, 1}, offset: make([]time.Duration, 8), class: []string{"x", "x", "x", "x"},
		index: map[digest]int32{}, frameMsg: make([]int32, 8), msgs: make([][][]byte, 8), need: []int{1, 1, 1, 1, 1, 1, 1, 1}, frames: 8,
		kinds: []smallKind{{spec: smallKindSpec{name: "votes", topics: 2, count: 2}, member: all},
			{spec: smallKindSpec{name: "agg", topics: 1, count: 4, at: 7200 * ms, cutoff: 12000 * ms, stagger: st}, first: 4, member: all[:1]}}}
	for k := range 8 {
		f := []byte(fmt.Sprintf("message %d", k))
		w.msgs[k], w.index[digestOf(f)], w.frameMsg[k] = [][]byte{f}, int32(k), int32(k) // lint:ignore uintcast -- k < 8.
	}
	rec := &smallRecords{arr: make([][]atomic.Int64, 4), pub: make([]atomic.Int64, 8), aggSet: make([]atomic.Pointer[[]uint64], 8),
		skipped: make([]atomic.Bool, 8)}
	for i := range rec.arr {
		rec.arr[i] = make([]atomic.Int64, 8)
	}
	rec.arr[3][0].Store(at(3100 * ms))
	rec.arr[3][2].Store(at(3200 * ms))
	rec.arr[3][1].Store(at(3300 * ms))
	return w, rec
}

// voteSet is the vote set of the given votes (bit j for vote j), as smallVoteSet makes one.
func voteSet(votes ...int) *[]uint64 {
	s := make([]uint64, 1)
	for _, j := range votes {
		s[0] |= 1 << j
	}
	return &s
}

// TestSubsetAtDecode is SMSG_SEG_IGNORE=decode's known answer and smallVoteCover's, on
// newStaggerCase. At decode: node 1's tracer judges each aggregate it decodes, once, drops the one
// its rule ignores, and still counts it as held; a vote is not judged; without the rule on its kind
// nothing is judged. The votes: three votes over two committees, one of them unheld at node 1 and one
// past the cutoff at node 2; and a committee's aggregate does not cover another committee's votes.
func TestSubsetAtDecode(t *testing.T) {
	ms := time.Millisecond
	slot := time.Unix(1000, 0)
	at := func(d time.Duration) int64 { return slot.Add(d).UnixNano() }
	msg := func(w *smallWorkload, k int) *pubsub.Message {
		return &pubsub.Message{Message: &pubsubpb.Message{Data: w.msgs[k][0]}}
	}
	decodeAt := func(decodeRule bool) (*smallWorkload, *smallRecords, *smallTracer, *[]int32) {
		w, rec := newStaggerCase(slot)
		w.kinds[1].seg, w.kinds[1].decodeRule = true, decodeRule
		rec.subset = newSmallSubsetRules(w, rec, 4)
		rec.aggSet[4].Store(voteSet(0))
		rec.aggSet[5].Store(voteSet(0, 2))
		rec.aggSet[6].Store(voteSet(1))
		rec.aggSet[7].Store(voteSet(1, 3))
		tr := newSmallTracer(w, rec.arr[1])
		tr.self, tr.rec = 1, rec
		dropped := &[]int32{}
		drop := func(k int32) { *dropped = append(*dropped, k) }
		tr.drop.Store(&drop)
		return w, rec, tr, dropped
	}
	w, rec, tr, dropped := decodeAt(true)
	for _, k := range []int{0, 5, 4, 6, 7, 4} {
		tr.DeliverMessage(msg(w, k))
	}
	if len(*dropped) != 1 || (*dropped)[0] != 4 {
		t.Errorf("at decode: dropped %v, want [4] (position 0's votes, a subset of position 1's accepted ones)", *dropped)
	}
	if got := rec.subset[1].ignored.Load(); got != 1 {
		t.Errorf("at decode: %d ignores, want 1", got)
	}
	for _, k := range []int{4, 5, 6, 7} {
		if rec.arr[1][k].Load() == 0 {
			t.Errorf("at decode: aggregate %d not held at node 1; a dropped one was decoded, so it is held", k)
		}
	}
	w, rec, tr, dropped = decodeAt(false)
	for _, k := range []int{5, 4} {
		tr.DeliverMessage(msg(w, k))
	}
	if len(*dropped) != 0 || rec.subset[1].ignored.Load() != 0 {
		t.Errorf("without the rule on the kind: dropped %v, %d ignores; want none", *dropped, rec.subset[1].ignored.Load())
	}

	// The votes. Sent: 4 (vote 0) by node 2 at 7.2 s, 5 (votes 0 and 2) by node 3 at 7.8 s, 6 (vote
	// 1) by node 2 at 7.2 s; 7 skipped. Node 1 holds 5 only (it ignored 4 under gossip validation).
	w, rec = newStaggerCase(slot)
	rec.aggSet[4].Store(voteSet(0))
	rec.aggSet[5].Store(voteSet(0, 2))
	rec.aggSet[6].Store(voteSet(1))
	rec.skipped[7].Store(true)
	rec.pub[4].Store(at(7200 * ms))
	rec.pub[5].Store(at(7800 * ms))
	rec.pub[6].Store(at(7200 * ms))
	rec.arr[0][4].Store(at(7300 * ms))
	rec.arr[0][5].Store(at(7900 * ms))
	rec.arr[0][6].Store(at(7400 * ms))
	rec.arr[1][5].Store(at(8000 * ms))
	rec.arr[2][5].Store(at(13000 * ms))
	rec.arr[3][6].Store(at(7500 * ms))
	cutoff := at(12000 * ms)
	// Vote 0 (first released 7.2 s): nodes 0-3 at 100, 800, 0 and 600 ms; vote 2 (7.8 s): 100, 200,
	// 5200 (past the cutoff) and 0; vote 1 (7.2 s): 200, unheld, 0 and 300.
	pairs, by, line := smallVoteCover(w, rec, 4, 8, 4, cutoff, func(int) bool { return true })
	want := "3 votes in the sent aggregates, 12 (node, vote) pairs; held from the vote's first release p50 200ms p90 5200ms p99 censored max censored; by the cutoff 10/12 (0.8333); not held at the slot's end 1"
	if pairs != 12 || by != 10 || line != want {
		t.Errorf("votes: %d pairs, %d by the cutoff, line\n  %s\nwant 12, 10 and\n  %s", pairs, by, line, want)
	}
	p01, b01, _ := smallVoteCover(w, rec, 4, 8, 4, cutoff, func(i int) bool { return i < 2 })
	p23, b23, _ := smallVoteCover(w, rec, 4, 8, 4, cutoff, func(i int) bool { return i >= 2 })
	if p01 != 6 || b01 != 5 || p23 != 6 || b23 != 5 {
		t.Errorf("votes by node set: nodes 0-1 %d pairs %d by, nodes 2-3 %d and %d; want 6, 5, 6, 5", p01, b01, p23, b23)
	}
	// Committee 1's aggregate carrying vote 0 (a committee without simulated votes takes another's):
	// node 1 holds vote 0 by committee 0's aggregate 5 only, so committee 1's vote 0 stays unheld there.
	rec.aggSet[6].Store(voteSet(0))
	if _, _, line := smallVoteCover(w, rec, 6, 8, 4, cutoff, func(i int) bool { return i == 1 }); !strings.HasSuffix(line, "not held at the slot's end 1") {
		t.Errorf("a committee's votes by another committee's aggregate: %s; want vote 0 unheld at node 1", line)
	}
}

// TestStaggeredAggregators is the known answer for the staggered aggregators (BG=pqspec):
// the four positions' collection ends and releases under pq's constants, should_broadcast_aggregate
// on constructed cases, and the subset rule. Two committees of two positions over four votes: votes 0
// and 2 on subnet 0 (committee 0's), 1 and 3 on subnet 1; aggregates 4 and 5 are committee 0's
// positions 0 and 1 at nodes 2 and 3, 6 and 7 committee 1's.
func TestStaggeredAggregators(t *testing.T) {
	ms := time.Millisecond
	pq := smallStagger{positions: 4, collect: 4800 * ms, step: 600 * ms}
	for p, want := range [][2]time.Duration{{4800 * ms, 7200 * ms}, {5400 * ms, 7800 * ms}, {6000 * ms, 8400 * ms}, {6600 * ms, 9000 * ms}} {
		if c, r := pq.times(7200*ms, p); c != want[0] || r != want[1] {
			t.Errorf("position %d: collects until %v, releases at %v; want %v and %v", p, c, r, want[0], want[1])
		}
	}

	slot := time.Unix(1000, 0)
	at := func(d time.Duration) int64 { return slot.Add(d).UnixNano() }
	newCase := func() (*smallWorkload, *smallRecords) { return newStaggerCase(slot) }
	set := voteSet
	for _, c := range []struct {
		name  string
		setup func(w *smallWorkload, rec *smallRecords)
		send  bool
		votes int
	}{
		{"position 0's aggregate, held, has the same votes: skip", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[4].Store(set(0, 2))
			rec.arr[3][4].Store(at(7300 * ms))
		}, false, 2},
		{"position 0's has one vote fewer: send", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[4].Store(set(0))
			rec.arr[3][4].Store(at(7300 * ms))
		}, true, 2},
		{"position 0's covers but is not held: send", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[4].Store(set(0, 2))
		}, true, 2},
		{"another committee's covers every vote and is held: send", func(_ *smallWorkload, rec *smallRecords) {
			rec.aggSet[6].Store(set(0, 1, 2, 3))
			rec.arr[3][6].Store(at(7300 * ms))
		}, true, 2},
		{"a vote held after the collection's end is not collected: skip", func(_ *smallWorkload, rec *smallRecords) {
			rec.arr[3][2].Store(at(5401 * ms))
			rec.aggSet[4].Store(set(0))
			rec.arr[3][4].Store(at(7300 * ms))
		}, false, 1},
		{"a vote the aggregator published is collected", func(w *smallWorkload, rec *smallRecords) {
			w.pub[2] = 3
			rec.arr[3][2].Store(0)
			rec.aggSet[4].Store(set(0))
			rec.arr[3][4].Store(at(7300 * ms))
		}, true, 2},
	} {
		w, rec := newCase()
		c.setup(w, rec)
		if got := smallAggregate(t, w, rec, 5, slot); got != c.send || rec.skipped[5].Load() == c.send {
			t.Errorf("%s: send %v (skipped %v), want send %v", c.name, got, rec.skipped[5].Load(), c.send)
		}
		if c.send {
			if s := rec.aggSet[5].Load(); s == nil || setCount(*s) != c.votes {
				t.Errorf("%s: the kept set %v, want %d votes", c.name, s, c.votes)
			}
		} else if s := smallVoteSet(w, rec, 3, 0, 0, at(5400*ms)); setCount(s) != c.votes {
			t.Errorf("%s: %d votes collected, want %d", c.name, setCount(s), c.votes)
		}
	}

	// The subset rule at node 1: it accepts committee 0's position 1 (votes 0 and 2), then ignores
	// position 0 with a subset or the same votes, and accepts committee 1's aggregate.
	w, rec := newCase()
	rec.aggSet[5].Store(set(0, 2))
	rec.aggSet[6].Store(set(1))
	r := newSmallSubsetRules(w, rec, 4)[1]
	msg := func(k int) *pubsub.Message { return &pubsub.Message{Message: &pubsubpb.Message{Data: w.msgs[k][0]}} }
	for _, c := range []struct {
		k    int
		set  *[]uint64
		want pubsub.ValidationResult
	}{
		{5, nil, pubsub.ValidationAccept},
		{4, set(0), pubsub.ValidationIgnore},
		{4, set(0, 2), pubsub.ValidationIgnore},
		{4, set(0, 2, 3), pubsub.ValidationAccept},
		{6, nil, pubsub.ValidationAccept},
	} {
		if c.set != nil {
			rec.aggSet[c.k].Store(c.set)
		}
		if got := r.validate(context.Background(), "", msg(c.k)); got != c.want {
			t.Errorf("subset rule, aggregate %d with %d votes: %v, want %v", c.k, setCount(*rec.aggSet[c.k].Load()), got, c.want)
		}
	}
	if got := r.ignored.Load(); got != 2 {
		t.Errorf("subset rule: %d ignores, want 2", got)
	}
}
