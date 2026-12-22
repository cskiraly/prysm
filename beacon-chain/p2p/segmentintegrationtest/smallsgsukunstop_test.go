package segmentintegrationtest

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukunrt/go-waggle/woof"
)

// SMSG_WOOF_STOPFETCH=1 runs EIP-8529's MAY to stop fetching a covered aggregate on sukunrt's woof package
// (SMSG_WOOF_ENGINE=sukunrt): "A node MAY stop requesting the chunks of an aggregate once it holds a valid aggregate
// with the same attestation data and committee whose attesters include all attesters of the former ... It still
// serves the chunks it holds." The package offers it as Woof.StopFetching, which only marks the aggregate so that the
// node requests no more of its chunks; chunks pushed to the node, and answers to requests already sent, still arrive
// and can still complete it. Without the knob nothing calls it, as in every cell before it.
//
// A node holds an aggregate once its App accepted it (VerifyAggregate), or once it published it. Every aggregate of a
// committee shares the committee's attestation data, so "covered" is a vote set that is a subset of a held one's
// (smallRecords.aggSet, the set at the aggregate's release). The node calls StopFetching at two points, so that the
// order of the two events doesn't matter: when it comes to hold an aggregate, for every aggregate of the committee
// that it covers; and when it accepts the header of an aggregate that a held one covers. The package ignores the
// call for an aggregate it doesn't track yet, and it tracks an aggregate before it checks its header, so the second
// point catches every aggregate that the first one missed. An aggregate not yet released has no set and is never
// stopped at the first point; its header comes after its release.

// smallSGSukunStopper is what StopFetching is called on: the node's woof.Woof.
type smallSGSukunStopper interface {
	StopFetching(id woof.AggregateID)
}

// smallSGSukunStop is the engine's StopFetching rule over every node. Its slices are made before any node starts;
// held and stopped are written by the node's own woof goroutine and by its publisher's partition, so they are atomic.
type smallSGSukunStop struct {
	committeeOf func(int) int       // message k's committee (smallSGAggCommittee)
	aggSet      func(int) *[]uint64 // message k's vote set at its release, nil before it or for an aggregate never sent
	arr         [][]atomic.Int64    // smallRecords.arr: node i's arrival of message k
	ord         []int               // message k's place among the engine's aggregates (sk.msgs), -1 for another kind
	byCommittee map[int][]int       // each committee's aggregates, by message
	held        [][]atomic.Bool     // [node][place]: the node holds the aggregate
	stopped     [][]atomic.Bool     // [node][place]: StopFetching was called for it at the node
	// atHold and atHeader count the (node, aggregate) pairs stopped at each point.
	atHold, atHeader atomic.Int64
}

// newSmallSGSukunStop makes the rule for sk's aggregates over n nodes.
func newSmallSGSukunStop(sk *smallSGSukun, n int, committeeOf func(int) int, aggSet func(int) *[]uint64, arr [][]atomic.Int64) *smallSGSukunStop {
	st := &smallSGSukunStop{committeeOf: committeeOf, aggSet: aggSet, arr: arr, ord: make([]int, len(sk.ids)),
		byCommittee: map[int][]int{}, held: make([][]atomic.Bool, n), stopped: make([][]atomic.Bool, n)}
	for k := range st.ord {
		st.ord[k] = -1
	}
	for o, k := range sk.msgs {
		st.ord[k] = o
		c := committeeOf(k)
		st.byCommittee[c] = append(st.byCommittee[c], k)
	}
	for i := range n {
		st.held[i], st.stopped[i] = make([]atomic.Bool, len(sk.msgs)), make([]atomic.Bool, len(sk.msgs))
	}
	return st
}

// stop calls StopFetching for message k at node i, once, if the node hasn't delivered it.
func (st *smallSGSukunStop) stop(i, k int, ids []woof.AggregateID, res smallSGSukunStopper) bool {
	if st.arr[i][k].Load() != 0 || !st.stopped[i][st.ord[k]].CompareAndSwap(false, true) {
		return false
	}
	res.StopFetching(ids[k])
	return true
}

// hold records that node i holds message k, and stops every aggregate of k's committee that k covers.
func (st *smallSGSukunStop) hold(i, k int, ids []woof.AggregateID, res smallSGSukunStopper) {
	if st.held[i][st.ord[k]].Swap(true) {
		return
	}
	s := st.aggSet(k)
	if s == nil {
		return
	}
	for _, k2 := range st.byCommittee[st.committeeOf(k)] {
		if k2 == k {
			continue
		}
		if s2 := st.aggSet(k2); s2 != nil && setCovers(*s, *s2) && st.stop(i, k2, ids, res) {
			st.atHold.Add(1)
		}
	}
}

// header stops message k at node i, whose header the node accepted, if an aggregate the node holds covers it.
func (st *smallSGSukunStop) header(i, k int, ids []woof.AggregateID, res smallSGSukunStopper) {
	s2 := st.aggSet(k)
	if s2 == nil || st.arr[i][k].Load() != 0 {
		return
	}
	for _, h := range st.byCommittee[st.committeeOf(k)] {
		if h == k || !st.held[i][st.ord[h]].Load() {
			continue
		}
		if s := st.aggSet(h); s != nil && setCovers(*s, *s2) {
			if st.stop(i, k, ids, res) {
				st.atHeader.Add(1)
			}
			return
		}
	}
}

// line is the rule's part of the engine's slot line: the pairs stopped, by point, and those delivered all the same.
func (st *smallSGSukunStop) line(msgs []int) string {
	delivered := 0
	for i := range st.stopped {
		for o, k := range msgs {
			if st.stopped[i][o].Load() && st.arr[i][k].Load() != 0 {
				delivered++
			}
		}
	}
	return fmt.Sprintf("; StopFetching on a covered aggregate (SMSG_WOOF_STOPFETCH): (node, aggregate) pairs stopped %d (when the "+
		"node came to hold a covering aggregate %d, at the covered one's header %d), of them delivered all the same %d",
		st.atHold.Load()+st.atHeader.Load(), st.atHold.Load(), st.atHeader.Load(), delivered)
}

// smallSGSukunStopCheck reads SMSG_WOOF_STOPFETCH through getenv, with sukun the engine's switch: whether the rule
// runs, or why the cell can't run with it.
func smallSGSukunStopCheck(getenv func(string) string, sukun bool) (bool, error) {
	switch v := getenv("SMSG_WOOF_STOPFETCH"); v {
	case "":
		return false, nil
	case "1":
		if !sukun {
			return false, errors.New("SMSG_WOOF_STOPFETCH=1 calls sukunrt's woof package, and needs SMSG_WOOF_ENGINE=sukunrt")
		}
		return true, nil
	default:
		return false, fmt.Errorf("bad SMSG_WOOF_STOPFETCH %q (want 1, or unset)", v)
	}
}

// smallSGSukunStopCalls records the StopFetching calls, as a node's woof.Woof would get them.
type smallSGSukunStopCalls []woof.AggregateID

func (c *smallSGSukunStopCalls) StopFetching(id woof.AggregateID) { *c = append(*c, id) }

// TestSmallSGSukunStopCheck: the knob runs only as 1, and only with the engine.
func TestSmallSGSukunStopCheck(t *testing.T) {
	for _, c := range []struct {
		v      string
		sukun  bool
		on, ok bool
	}{{"", false, false, true}, {"", true, false, true}, {"1", true, true, true}, {"1", false, false, false}, {"yes", true, false, false}} {
		on, err := smallSGSukunStopCheck(func(string) string { return c.v }, c.sukun)
		if on != c.on || (err == nil) != c.ok {
			t.Errorf("%q (engine %v): on %v, error %v", c.v, c.sukun, on, err)
		}
	}
}

// TestSmallSGSukunStop: one committee's four aggregates, {0,1}, {0}, {0,1,2} and {3}, at three nodes:
//   - node 0 holds {0,1}, which stops {0} but not {0,1,2} (a superset) or {3}. Then it holds {0,1,2}, which covers
//     {0,1} and {0}: {0,1} is delivered and {0} already stopped, so neither is stopped again, nor at {0}'s header.
//   - node 1 accepts {0}'s header before it holds anything, which stops nothing. Holding {0,1,2} then stops {0,1}
//     and {0}, and a later header of {0} stops nothing again.
//   - node 2 holds {0,1} before {0} is released, so the hold can't stop {0}; {0}'s header then stops it. An
//     aggregate not yet released ({3}) is never stopped, nor one of another committee whose set is covered.
func TestSmallSGSukunStop(t *testing.T) {
	cut := [][]byte{{1}}
	// Messages 0-3 are committee 0's aggregates, 4 is committee 4's, 5 is another kind.
	sk := newSmallSGSukun([][][]byte{cut, cut, cut, cut, cut, nil}, 3, 6, smallSGWoofTimes{}, time.Second)
	sets := map[int]*[]uint64{0: voteSet(0, 1), 1: voteSet(0), 2: voteSet(0, 1, 2), 3: voteSet(3), 4: voteSet(0)}
	released := map[int]bool{0: true, 1: true, 2: true, 3: true, 4: true}
	arr := make([][]atomic.Int64, 3)
	for i := range arr {
		arr[i] = make([]atomic.Int64, 6)
	}
	committee := func(k int) int {
		if k < 4 {
			return 0
		}
		return k
	}
	st := newSmallSGSukunStop(sk, 3, committee, func(k int) *[]uint64 {
		if !released[k] {
			return nil
		}
		return sets[k]
	}, arr)
	var calls [3]smallSGSukunStopCalls
	deliver := func(i, k int) { arr[i][k].Store(1); st.hold(i, k, sk.ids, &calls[i]) }

	deliver(0, 0)
	deliver(0, 2)
	st.header(0, 1, sk.ids, &calls[0])

	st.header(1, 1, sk.ids, &calls[1])
	if len(calls[1]) != 0 {
		t.Errorf("node 1 stopped %v before it held anything", calls[1])
	}
	deliver(1, 2)
	st.header(1, 1, sk.ids, &calls[1])

	released[1], released[3] = false, false
	deliver(2, 0)
	released[1] = true
	st.header(2, 1, sk.ids, &calls[2])
	st.header(2, 3, sk.ids, &calls[2])
	st.header(2, 4, sk.ids, &calls[2])

	want := [3][]woof.AggregateID{{sk.ids[1]}, {sk.ids[0], sk.ids[1]}, {sk.ids[1]}}
	for i := range calls {
		if fmt.Sprint([]woof.AggregateID(calls[i])) != fmt.Sprint(want[i]) {
			t.Errorf("node %d stopped %v, want %v", i, calls[i], want[i])
		}
	}
	if st.atHold.Load() != 3 || st.atHeader.Load() != 1 {
		t.Errorf("stopped at a hold %d, at a header %d; want 3 and 1", st.atHold.Load(), st.atHeader.Load())
	}
	arr[1][0].Store(1) // node 1's stopped {0,1} arrives all the same
	if got := st.line(sk.msgs); got != "; StopFetching on a covered aggregate (SMSG_WOOF_STOPFETCH): (node, aggregate) pairs stopped 4 "+
		"(when the node came to hold a covering aggregate 3, at the covered one's header 1), of them delivered all the same 1" {
		t.Errorf("line %q", got)
	}
}
