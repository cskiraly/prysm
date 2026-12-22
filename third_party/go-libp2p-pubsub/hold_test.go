package pubsub

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// holdFixture is a hold over groups named by one letter, each of K frames "<letter><index>" (index
// from 1), all of one slot and committee unless named in other.
type holdFixture struct {
	h      *groupHold
	claims map[string]*HoldClaim
}

func newHoldFixture(k int, votes map[string][]int, other ...string) *holdFixture {
	f := &holdFixture{claims: make(map[string]*HoldClaim)}
	for g, vs := range votes {
		var bits []uint64
		for _, v := range vs {
			for len(bits) <= v/64 {
				bits = append(bits, 0)
			}
			bits[v/64] |= 1 << (v % 64)
		}
		c := &HoldClaim{Group: g, Committee: "s1c0", Votes: bits, K: k}
		for _, o := range other {
			if o == g {
				c.Committee = "s1c1"
			}
		}
		f.claims[g] = c
	}
	f.h = &groupHold{stats: new(GroupHoldStats), groups: make(map[string]*heldGroup),
		byCommittee: make(map[string][]*heldGroup)}
	f.h.claimOf = func(mid string) (*HoldClaim, bool) {
		if len(mid) < 2 {
			return nil, false
		}
		c, ok := f.claims[mid[:1]]
		return c, ok
	}
	return f
}

// frame passes frame i of group g through the router (a peer's), returning the writes let go.
func (f *holdFixture) frame(g string, i int) []deferredWrite {
	return f.h.see(fmt.Sprintf("%s%d", g, i), false)
}

func (f *holdFixture) held(t *testing.T, want map[string]bool) {
	t.Helper()
	for g, w := range want {
		got := f.h.groups[g] != nil && f.h.groups[g].held
		if got != w {
			t.Errorf("group %s: held %v, want %v", g, got, w)
		}
	}
}

func holdMsg(id string) *pb.Message { return &pb.Message{Data: []byte(id)} }
func holdID(m *pb.Message) string   { return string(m.GetData()) }

// Of the aggregates of a slot and committee one is forwarded: the first, until one with strictly
// more of the votes comes (Silver's "the aggregate with the most votes is forwarded").
func TestHoldFirstUntilStrictSuperset(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1, 2}, "C": {1, 2, 3}, "D": {1}, "E": {7}}, "E")
	f.frame("A", 1)
	f.frame("B", 1) // the same votes: not a strict superset
	f.held(t, map[string]bool{"A": false, "B": true})
	f.frame("C", 1) // a strict superset of A's: forwarded, A demoted
	f.frame("D", 1) // a subset of the forwarded one's
	f.frame("E", 1) // another committee: its own first
	f.held(t, map[string]bool{"A": true, "B": true, "C": false, "D": true, "E": false})
	s := f.h.stats
	if s.Opened.Load() != 5 || s.CutThrough.Load() != 3 || s.HeldAtOpen.Load() != 2 || s.Demoted.Load() != 1 {
		t.Errorf("opened %d cut through %d held at open %d demoted %d, want 5 3 2 1", s.Opened.Load(),
			s.CutThrough.Load(), s.HeldAtOpen.Load(), s.Demoted.Load())
	}
}

// When the aggregate forwarded passes level 2 it stands for its slot and committee: no held one is
// forwarded in its place before its own level 2 (Silver's "no aggregate takes the place of one that
// passed"). At its own level 2 a held one with a vote the passed one lacks is let go.
func TestHoldNoneTakesThePlaceOfOneThatPassed(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {3}})
	f.frame("A", 1)
	f.frame("B", 1)
	if d := f.frame("A", 2); d != nil {
		t.Fatalf("A's level 2 let go %v", d)
	}
	f.held(t, map[string]bool{"A": false, "B": true})
	f.frame("B", 2)
	f.held(t, map[string]bool{"B": false})
	if s := f.h.stats; s.Passed.Load() != 2 || s.LetGo.Load() != 1 || s.Covered.Load() != 0 {
		t.Errorf("passed %d let go %d covered %d, want 2 1 0", s.Passed.Load(), s.LetGo.Load(), s.Covered.Load())
	}
}

// A held group's writes are put off and made once it passes level 2; covered, they are never made,
// and its later writes are dropped (Silver's "the writes of a held group wait for its level 2").
func TestHoldWritesWaitForLevel2(t *testing.T) {
	for _, tc := range []struct {
		name    string
		b       []int
		letGo   bool
		covered int64
	}{{"not covered", []int{3}, true, 0}, {"covered", []int{1}, false, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": tc.b})
			f.frame("A", 1)
			f.frame("B", 1)
			f.h.on.Store(true)
			p := peer.ID("P")
			b1 := holdMsg("B1")
			if out := f.h.strip(holdID, p, rpcWithMessages(b1), false); out != nil {
				t.Fatalf("a held group's frame left: %v", out.Publish)
			}
			a1 := holdMsg("A1")
			if out := f.h.strip(holdID, p, rpcWithMessages(a1, b1), false); out == nil || len(out.Publish) != 1 || out.Publish[0] != a1 {
				t.Fatalf("want A1 alone left, got %v", out)
			}
			f.frame("A", 2)
			d := f.frame("B", 2)
			if tc.letGo != (len(d) == 2 && d[0].p == p && d[0].m == b1) {
				t.Fatalf("B's level 2 let go %v, want the two writes: %v", d, tc.letGo)
			}
			s := f.h.stats
			if s.Deferred.Load() != 2 || s.Covered.Load() != tc.covered {
				t.Errorf("deferred %d covered %d, want 2 %d", s.Deferred.Load(), s.Covered.Load(), tc.covered)
			}
			out := f.h.strip(holdID, p, rpcWithMessages(b1), false)
			if tc.letGo != (out != nil) {
				t.Errorf("after B's level 2, its frame left: %v, want %v", out != nil, tc.letGo)
			}
			if !tc.letGo && (s.DroppedDeferred.Load() != 2 || s.DroppedCovered.Load() != 1) {
				t.Errorf("dropped deferred %d, covered %d, want 2 1", s.DroppedDeferred.Load(), s.DroppedCovered.Load())
			}
		})
	}
}

// An aggregate a group that passed covers is held from its opening and never forwarded (Silver's
// "an aggregate a valid one covers is never forwarded"); one with a vote more is forwarded.
func TestHoldCoveredByOneThatPassed(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {2}, "C": {2, 5}})
	f.frame("A", 1)
	f.frame("A", 2)
	f.frame("B", 1)
	f.frame("C", 1)
	f.held(t, map[string]bool{"A": false, "B": true, "C": false})
	f.frame("B", 2)
	f.held(t, map[string]bool{"B": true})
	if s := f.h.stats; s.Covered.Load() != 1 || s.LetGo.Load() != 0 {
		t.Errorf("covered %d let go %d, want 1 0", s.Covered.Load(), s.LetGo.Load())
	}
}

// A group of the node's own passes by construction and goes out whatever its votes (Silver's
// settle_ours); a group that claims no vote is not ranked.
func TestHoldOursAndUnranked(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1}, "Z": nil})
	f.frame("A", 1)
	f.h.see("B1", true)
	f.frame("Z", 1)
	f.held(t, map[string]bool{"A": false, "B": false, "Z": false})
	if s := f.h.stats; s.Ours.Load() != 1 || s.Unranked.Load() != 1 || s.Passed.Load() != 1 {
		t.Errorf("ours %d unranked %d passed %d, want 1 1 1", s.Ours.Load(), s.Unranked.Load(), s.Passed.Load())
	}
}

// The writer takes a held group's IHAVE ids out (a held group is not offered) and leaves the rest;
// a held group keeps at most holdDeferred writes.
func TestHoldWriterOffersAndBound(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1}})
	f.frame("A", 1)
	f.frame("B", 1)
	f.h.on.Store(true)
	rpc := &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Ihave:     []*pb.ControlIHave{{MessageIDs: []string{"A1", "B1", "B2", "X1"}}, {MessageIDs: []string{"B2"}}},
		Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"B1"}}},
	}}}
	out := f.h.strip(holdID, "P", rpc, true)
	if out == nil || len(out.Control.Ihave) != 1 || fmt.Sprint(out.Control.Ihave[0].MessageIDs) != "[A1 X1]" {
		t.Fatalf("want one IHAVE [A1 X1], got %v", out.GetControl().GetIhave())
	}
	if len(out.Control.Idontwant) != 1 || f.h.stats.OffersDropped.Load() != 3 {
		t.Errorf("IDONTWANT %v (want kept), offers dropped %d (want 3)", out.Control.Idontwant, f.h.stats.OffersDropped.Load())
	}
	for i := range holdDeferred + 1 {
		f.h.strip(holdID, peer.ID(fmt.Sprint("P", i)), rpcWithMessages(holdMsg("B1")), true)
	}
	if s := f.h.stats; s.Deferred.Load() != holdDeferred || s.WriterDeferred.Load() != holdDeferred || s.OverBound.Load() != 1 {
		t.Errorf("deferred %d (writer %d) over the bound %d, want %d %d 1", s.Deferred.Load(), s.WriterDeferred.Load(),
			s.OverBound.Load(), holdDeferred, holdDeferred)
	}
}

// Only a group that passed level 2 covers: a held group whose votes the forwarded one has, but
// which reaches its own level 2 first, is let go (Silver's settle reads `passed`, not `primary`).
func TestHoldCoveredOnlyByOneThatPassed(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1}})
	f.frame("A", 1)
	f.frame("B", 1)
	f.held(t, map[string]bool{"A": false, "B": true})
	f.frame("B", 2) // B's level 2 before A's: A has not passed
	f.frame("A", 2)
	f.held(t, map[string]bool{"A": false, "B": false})
	if s := f.h.stats; s.LetGo.Load() != 1 || s.Covered.Load() != 0 || s.Passed.Load() != 2 {
		t.Errorf("let go %d covered %d passed %d, want 1 0 2", s.LetGo.Load(), s.Covered.Load(), s.Passed.Load())
	}
}

// TestGroupHoldLine is WithGroupHold's known answer through the router, on a line A - B - C. A
// publishes the frames of two groups of one committee in the order X1, Y1, X2, Y2 (K = 2): at B, X
// is cut through and Y held until its own level 2, which comes after X passed.
//   - Y's votes not in X's: B lets Y go at Y2, makes its write of Y1 to C then, and forwards Y2; C
//     receives all four, Y1 after X2.
//   - Y's votes all in X's: Y is covered at B, never forwarded or offered; C receives X1 and X2
//     only, its IHAVEs past the heartbeats included.
func TestGroupHoldLine(t *testing.T) {
	run := func(t *testing.T, yVotes []int) ([3]*GroupHoldStats, [3]map[string]bool, []string) {
		var stats [3]*GroupHoldStats
		var got [3]map[string]bool
		var order []string
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := newHoldFixture(2, map[string][]int{"X": {1, 2}, "Y": yVotes})
			hosts := getDefaultHosts(t, 3)
			var mu sync.Mutex
			psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
				stats[i] = new(GroupHoldStats)
				opts := []Option{WithMessageIdFn(holdID), WithGroupHold(f.h.claimOf, stats[i])}
				if i == 2 {
					recv := &mockRawTracer{onRecvRPC: func(rpc *RPC) {
						mu.Lock()
						defer mu.Unlock()
						for _, m := range rpc.Publish {
							order = append(order, string(m.GetData()))
						}
					}}
					opts = append(opts, WithRawTracer(recv))
				}
				return opts
			})
			var subs [3]*Subscription
			for i, ps := range psubs {
				s, err := ps.Subscribe("c")
				if err != nil {
					t.Fatal(err)
				}
				subs[i] = s
			}
			connect(t, hosts[0], hosts[1])
			connect(t, hosts[1], hosts[2])
			time.Sleep(2 * time.Second)
			for _, d := range []string{"X1", "Y1", "X2", "Y2"} {
				if err := psubs[0].Publish("c", []byte(d)); err != nil {
					t.Fatal(err)
				}
				time.Sleep(100 * time.Millisecond)
			}
			time.Sleep(3 * time.Second) // past heartbeats: no gossip brings what was held
			for i := range psubs {
				got[i] = make(map[string]bool)
				for {
					rctx, rcancel := context.WithTimeout(ctx, 10*time.Millisecond)
					msg, err := subs[i].Next(rctx)
					rcancel()
					if err != nil {
						break
					}
					got[i][string(msg.GetData())] = true
				}
			}
		})
		return stats, got, order
	}
	t.Run("let go", func(t *testing.T) {
		stats, got, order := run(t, []int{3})
		if fmt.Sprint(len(got[2]), got[2]["Y1"], got[2]["Y2"]) != "4 true true" {
			t.Errorf("C holds %v, want all four", got[2])
		}
		if i, j := slices.Index(order, "X2"), slices.Index(order, "Y1"); i < 0 || j < i {
			t.Errorf("C received %v: want Y1 after X2", order)
		}
		s := stats[1]
		if s.HeldAtOpen.Load() != 1 || s.LetGo.Load() != 1 || s.Made.Load() != 1 || s.Covered.Load() != 0 {
			t.Errorf("B: held at open %d let go %d made %d covered %d, want 1 1 1 0", s.HeldAtOpen.Load(),
				s.LetGo.Load(), s.Made.Load(), s.Covered.Load())
		}
		if s.WriterDeferred.Load() != 0 {
			t.Errorf("B: %d writes deferred at the writer, want 0 (Y1 was held before it was queued: the router's gate)", s.WriterDeferred.Load())
		}
		if a := stats[0]; a.Ours.Load() != 2 {
			t.Errorf("A: ours %d, want 2", a.Ours.Load())
		}
	})
	t.Run("covered", func(t *testing.T) {
		stats, got, order := run(t, []int{1})
		if fmt.Sprint(len(got[2]), got[2]["X1"], got[2]["X2"]) != "2 true true" {
			t.Errorf("C holds %v (received %v), want X1 and X2 only", got[2], order)
		}
		if !got[1]["Y1"] || !got[1]["Y2"] {
			t.Errorf("B holds %v, want Y delivered there", got[1])
		}
		s := stats[1]
		if s.HeldAtOpen.Load() != 1 || s.Covered.Load() != 1 || s.DroppedDeferred.Load() != 1 || s.DroppedCovered.Load() != 1 || s.Made.Load() != 0 {
			t.Errorf("B: held at open %d covered %d dropped deferred %d dropped covered %d made %d, want 1 1 1 1 0",
				s.HeldAtOpen.Load(), s.Covered.Load(), s.DroppedDeferred.Load(), s.DroppedCovered.Load(), s.Made.Load())
		}
		t.Logf("B: offers dropped at the writer %d", s.OffersDropped.Load())
	})
}

// fetchStop turns the fixture's fetch stop on (park as given) and returns a reader of the stops
// collected since its last call, as "<group>:covered" or "<group>:parked".
func (f *holdFixture) fetchStop(park bool) func() []string {
	f.h.stop, f.h.park = func(HoldStop) {}, park
	return func() []string {
		var out []string
		for _, s := range f.h.takeStops() {
			kind := "parked"
			if s.Covered {
				kind = "covered"
			}
			out = append(out, s.Claim.Group+":"+kind)
		}
		slices.Sort(out)
		return out
	}
}

func wantStops(t *testing.T, got []string, want ...string) {
	t.Helper()
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("stops %v, want %v", got, want)
	}
}

// A held group stops being fetched at the pass of a group that has its votes, before its own
// level 2; a held group with a vote the passed one lacks is fetched on and let go at its level 2.
func TestHoldFetchStopAtPass(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1, 2}, "D": {4}})
	stops := f.fetchStop(false)
	f.frame("A", 1)
	f.frame("B", 1)
	f.frame("D", 1)
	wantStops(t, stops()) // no park: nothing before A's pass
	f.frame("A", 2)
	wantStops(t, stops(), "B:covered")
	if g := f.h.groups["B"]; !g.settled || !g.held {
		t.Errorf("B: settled %v held %v, want covered", g.settled, g.held)
	}
	f.frame("B", 2) // in flight: no second settle
	if d := f.frame("D", 2); d != nil {
		t.Errorf("D let go with writes %v, want none queued", d)
	}
	wantStops(t, stops())
	s := f.h.stats
	if s.Covered.Load() != 1 || s.FetchStopped.Load() != 1 || s.Passed.Load() != 2 || s.LetGo.Load() != 1 {
		t.Errorf("covered %d stopped %d passed %d let go %d, want 1 1 2 1",
			s.Covered.Load(), s.FetchStopped.Load(), s.Passed.Load(), s.LetGo.Load())
	}
}

// A group opened after one that has its votes passed is covered at its opening, its writes
// never kept.
func TestHoldFetchStopAtOpen(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2, 3}, "B": {2, 3}})
	stops := f.fetchStop(false)
	f.frame("A", 1)
	f.frame("A", 2)
	wantStops(t, stops())
	f.frame("B", 1)
	wantStops(t, stops(), "B:covered")
	f.held(t, map[string]bool{"A": false, "B": true})
	if f.h.groups["B"].n != 1 || f.h.stats.FetchStopped.Load() != 1 {
		t.Errorf("B: %d frames, %d stopped; want 1, 1", f.h.groups["B"].n, f.h.stats.FetchStopped.Load())
	}
}

// With park on, a held group that the forwarded group's claim covers is parked at its opening,
// and a forwarded group demoted by a strict superset is parked too; both are covered at the
// superset's pass. A group with a vote of its own is neither.
func TestHoldFetchStopPark(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1, 2}, "C": {1, 2, 3}, "D": {4}, "E": {1}}, "E")
	stops := f.fetchStop(true)
	f.frame("A", 1)
	f.frame("B", 1)
	f.frame("D", 1)
	f.frame("E", 1) // another committee: forwarded
	wantStops(t, stops(), "B:parked")
	f.frame("C", 1) // a strict superset of A's: forwarded, A demoted and parked
	wantStops(t, stops(), "A:parked")
	f.held(t, map[string]bool{"A": true, "B": true, "C": false, "D": true, "E": false})
	f.frame("C", 2)
	wantStops(t, stops(), "A:covered", "B:covered")
	s := f.h.stats
	if s.Parked.Load() != 2 || s.StoppedParked.Load() != 2 || s.FetchStopped.Load() != 2 {
		t.Errorf("parked %d, stopped %d of them, stopped %d; want 2 2 2",
			s.Parked.Load(), s.StoppedParked.Load(), s.FetchStopped.Load())
	}
	if g := f.h.groups["D"]; g.settled || g.parked {
		t.Errorf("D: settled %v parked %v, want fetched on", g.settled, g.parked)
	}
}

// Our own group passes by construction: the held groups whose votes it has are covered at once.
func TestHoldFetchStopByOurs(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1}, "O": {1, 2}})
	stops := f.fetchStop(false)
	f.frame("A", 1)       // forwarded so far
	f.h.see("O1", true)   // ours: passes now
	wantStops(t, stops()) // A is forwarded, not held: the hold does not stop it
	f.frame("A", 2)       // A's level 2: covered by ours, never forwarded
	f.held(t, map[string]bool{"A": true})
	wantStops(t, stops())
	if f.h.stats.FetchStopped.Load() != 0 || f.h.stats.Covered.Load() != 1 {
		t.Errorf("stopped %d covered %d, want 0 1", f.h.stats.FetchStopped.Load(), f.h.stats.Covered.Load())
	}
}

// Without the fetch stop the hold collects no stops.
func TestHoldNoFetchStop(t *testing.T) {
	f := newHoldFixture(2, map[string][]int{"A": {1, 2}, "B": {1, 2}})
	f.frame("A", 1)
	f.frame("B", 1)
	f.frame("A", 2)
	if len(f.h.stops) != 0 || f.h.groups["B"].settled {
		t.Errorf("stops %v, B settled %v; want none, false", f.h.stops, f.h.groups["B"].settled)
	}
}
