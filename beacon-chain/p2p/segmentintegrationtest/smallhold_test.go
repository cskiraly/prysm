package segmentintegrationtest

import (
	"fmt"
	"sync/atomic"
	"testing"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// SMSG_SEG_IGNORE=hold (rule 3, plan "Rule 3's build"): pq-silver's hold of its aggregates under
// SEACAST, the fork's WithGroupHold. Of the groups of one slot and committee a node forwards one
// before its decode, the first, displaced only by a strict superset of its votes; the others wait
// for their own decode, their writes put off and no offer of them made, and are then let go unless
// a group that passed has all their votes. The claim that ranks them is the harness's: each
// staggered aggregate's vote set as its aggregator kept it at its release (truthful), its slot and
// committee, and K, the frames that decode it. Its bytes are SMSG_SEG_HEADER's in link mode (cell.sh
// adds a kind "claims" of 2,800 B beside the aggregates under SEGIGN=hold).

// smallHoldOpts gives each node the fork's WithGroupHold over the hold kinds' frames, by the message
// ids the nodes give them (structuredIDOpts), and the nodes' counters. Made outside the bubbles.
func smallHoldOpts(w *smallWorkload, rec *smallRecords, n int) ([]*pubsub.GroupHoldStats, func(int) pubsub.Option) {
	claimOf := smallHoldClaims(w, rec)
	stats := make([]*pubsub.GroupHoldStats, n)
	return stats, func(i int) pubsub.Option {
		stats[i] = new(pubsub.GroupHoldStats)
		return pubsub.WithGroupHold(claimOf, stats[i])
	}
}

// smallHoldClaims is the claim of each frame of a hold kind's message, by its message id: its group
// (the message), its slot and committee, its vote set, read from rec at the first call after its
// release, and its need. A frame of any other message, or of an aggregate not released, has none.
func smallHoldClaims(w *smallWorkload, rec *smallRecords) func(mid string) (*pubsub.HoldClaim, bool) {
	var root [32]byte
	id := msgIDFn(root[:])
	byID := make(map[string]int)
	for k := range w.msgs {
		if !w.kinds[w.kind[k]].holdRule {
			continue
		}
		name := w.kindTopic(w.kind[k], w.subnet[k])
		for _, f := range w.msgs[k] {
			byID[id(&pubsubpb.Message{Topic: &name, Data: f})] = k
		}
	}
	claims := make([]atomic.Pointer[pubsub.HoldClaim], len(w.msgs))
	return func(mid string) (*pubsub.HoldClaim, bool) {
		k, ok := byID[mid]
		if !ok {
			return nil, false
		}
		if c := claims[k].Load(); c != nil {
			return c, true
		}
		set := rec.aggSet[k].Load()
		if set == nil {
			return nil, false
		}
		slotFirst, committee, _, _ := w.smallAggPlace(k)
		c := &pubsub.HoldClaim{Group: fmt.Sprint(k), Committee: fmt.Sprintf("%d/%d", slotFirst, committee), Votes: *set, K: w.need[k]}
		claims[k].CompareAndSwap(nil, c)
		return claims[k].Load(), true
	}
}

// smallHoldLine is the hold's counts over the nodes since the last report, the stagger report's
// rule clause under SMSG_SEG_IGNORE=hold.
func smallHoldLine(stats []*pubsub.GroupHoldStats) string {
	var s [16]int64
	for _, x := range stats {
		if x == nil {
			continue
		}
		for j, a := range []*atomic.Int64{&x.Opened, &x.Ours, &x.Unranked, &x.CutThrough, &x.HeldAtOpen, &x.Demoted,
			&x.Passed, &x.LetGo, &x.Covered, &x.Deferred, &x.WriterDeferred, &x.Made, &x.DroppedDeferred,
			&x.OverBound, &x.DroppedCovered, &x.OffersDropped} {
			s[j] += a.Swap(0)
		}
	}
	return fmt.Sprintf("under the hold over the nodes (SMSG_SEG_IGNORE=hold; not built: promote, as no level 2 fails): "+
		"groups opened %d (ours %d, unranked %d), cut through %d, held at their opening %d, demoted %d; "+
		"at their level 2 passed %d (let go %d), covered %d (never forwarded); writes put off %d (at the writer %d), "+
		"made %d, dropped %d at a cover and %d after it, over the bound of 1,024 a group %d; offers taken out %d",
		s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7], s[8], s[9], s[10], s[11], s[12], s[14], s[13], s[15])
}

// TestSmallHoldClaims is smallHoldClaims' known answer on a constructed slot: two committees of two
// positions under a hold kind beside a whole kind. A released aggregate's frames carry its vote set,
// its slot and committee and its need; an unreleased one's and the other kind's carry none; a second
// read returns the claim the first made.
func TestSmallHoldClaims(t *testing.T) {
	w := smallWorkload{votes: 4, perSlot: 4 + 4 + 1}
	w.kinds = []smallKind{
		{spec: smallKindSpec{name: "votes", topics: 1, count: 4}},
		{spec: smallKindSpec{name: "aggregates", topics: 1, count: 4, stagger: smallStagger{positions: 2, subset: true}}, first: 4, seg: true, holdRule: true},
		{spec: smallKindSpec{name: "block", topics: 1, count: 1}, first: 8},
	}
	for k := range w.perSlot {
		c := 0
		switch {
		case k >= 8:
			c = 2
		case k >= 4:
			c = 1
		}
		w.kind = append(w.kind, c)
		w.subnet = append(w.subnet, 0)
		frames := [][]byte{[]byte(fmt.Sprintf("m%d-0", k)), []byte(fmt.Sprintf("m%d-1", k))}
		w.msgs = append(w.msgs, frames)
		w.need = append(w.need, len(frames))
	}
	rec := smallRecords{aggSet: make([]atomic.Pointer[[]uint64], w.perSlot)}
	set := []uint64{0b0101}
	rec.aggSet[6].Store(&set) // committee 1, position 0
	var root [32]byte
	id := msgIDFn(root[:])
	mid := func(k, f int) string {
		name := w.kindTopic(w.kind[k], w.subnet[k])
		return id(&pubsubpb.Message{Topic: &name, Data: w.msgs[k][f]})
	}
	claimOf := smallHoldClaims(&w, &rec)
	c, ok := claimOf(mid(6, 1))
	if !ok || c.Group != "6" || c.Committee != "0/1" || c.K != 2 || len(c.Votes) != 1 || c.Votes[0] != 0b0101 {
		t.Fatalf("message 6's frame 1: claim %+v (%v), want group 6, committee 0/1, K 2, votes 0b0101", c, ok)
	}
	if c2, _ := claimOf(mid(6, 0)); c2 != c {
		t.Errorf("message 6's frame 0: a new claim %p, want the first's %p", c2, c)
	}
	for _, k := range []int{0, 4, 8} {
		if c, ok := claimOf(mid(k, 0)); ok {
			t.Errorf("message %d (kind %d, released %v): claim %+v, want none", k, w.kind[k], rec.aggSet[k].Load() != nil, c)
		}
	}
}
