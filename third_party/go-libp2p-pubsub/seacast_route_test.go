package pubsub

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// routeFixture builds n routers on one column type with a shared role table: index 0 is S, the
// sampler (DECLARED, duty NONE); the custodian C (DERIVED with every index, duty FORWARD) is the
// last; the ones between are forwarders (DERIVED with no index of the column, duty FORWARD)
// unless the test names one of them NONE. Only C subscribes to the column. Every router's type
// carries the limits given.
type routeFixture struct {
	hosts  []host.Host
	psubs  []*PubSub
	stores []*MapCellStore
	root   string
}

func newRouteFixture(t *testing.T, ctx context.Context, n int, noneDuty map[int]bool, params TypeParams) *routeFixture {
	f := &routeFixture{root: strings.Repeat("q", haveRootLen), stores: make([]*MapCellStore, n)}
	f.hosts = getDefaultHosts(t, n)
	table := &MapRoleTable{Joins: map[peer.ID]map[string]Join{}, IDs: map[peer.ID]NodeID{}}
	for i, h := range f.hosts {
		switch {
		case i == 0:
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestDeclared, Duty: DutyNone}}
		case i == n-1:
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestDerived, CustodyCount: 8, Duty: DutyForward}}
			table.IDs[h.ID()] = NodeID{1} // the custodian: every index
		default:
			duty := DutyForward
			if noneDuty[i] {
				duty = DutyNone
			}
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestDerived, CustodyCount: 8, Duty: duty}}
			table.IDs[h.ID()] = NodeID{2} // a forwarder: no index of this column
		}
	}
	gparams := DefaultGossipSubParams()
	gparams.IDontWantMessageThreshold = 1
	f.psubs = getGossipsubsOptFn(ctx, f.hosts, func(i int, h host.Host) []Option {
		f.stores[i] = NewMapCellStore()
		T := &testObjectType{name: "col", params: params, topics: []string{"seg/col/0"}, store: f.stores[i],
			derived: func(_ string, id NodeID, j Join) ([]uint32, bool) {
				if j.CustodyCount == 0 || id[0] != 1 {
					return nil, false
				}
				return nil, true
			}}
		return []Option{
			WithGossipSubParams(gparams),
			WithMessageIdFn(seacastTestID),
			WithHaveBitmaps(seacastTestIndex),
			WithPhaseForwarding(func(topic string) bool { return topic != "seg/col/0" }, 2),
			WithSeacast([]ObjectType{T}, nil),
			WithSeacastRoles(table),
		}
	})
	if _, err := f.psubs[n-1].Subscribe("seg/col/0"); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *routeFixture) gs(i int) *GossipSubRouter  { return f.psubs[i].rt.(*GossipSubRouter) }
func (f *routeFixture) ctr(i int) *SeacastCounters { return f.gs(i).seacast.ctr }
func (f *routeFixture) held(i int) int {
	var n int
	done := make(chan struct{})
	f.gs(i).p.eval <- func() { n = f.stores[i].Len(); close(done) }
	<-done
	return n
}
func (f *routeFixture) publish(t *testing.T, i int, index byte) {
	if err := f.psubs[i].Publish("seg/col/0", append([]byte(f.root+string(index)), []byte(strings.Repeat("x", 64))...)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
}

// TestSeacastRoutedWant is known answer 8's routed half on S, F, C and N: S's routed WANT (one
// step, standing) to F, which holds nothing of the column, goes one step on as F's own standing
// WANT to C, which holds the cell; C answers F, F's acceptance serves S's standing request, and
// the cell is back at S hop by hop. At F's FORWARD_LIMIT of one per peer and slot a second
// routed request is kept standing but not passed on, and S hears nothing; the budget is renewed
// at the next slot and the same request is passed on. A routed WANT at N, whose duty is NONE, is
// read as a WANT without hops: kept, not passed on. A plain WANT from S to F for an index F
// neither serves nor offered is outside may_be_asked and refused at S; a plain WANT to C for a
// cell C lacks is kept standing at C without the flag, S being DECLARED, and served when C
// publishes it.
func TestSeacastRoutedWant(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// 0 S, 1 F, 2 N (duty NONE), 3 C.
		f := newRouteFixture(t, ctx, 4, map[int]bool{2: true}, TypeParams{Eager: true, RNode: 2, RouteHops: 2, ForwardLimit: 1})
		S, F, N, C := 0, 1, 2, 3
		connect(t, f.hosts[S], f.hosts[F])
		connect(t, f.hosts[S], f.hosts[N])
		connect(t, f.hosts[S], f.hosts[C])
		connect(t, f.hosts[F], f.hosts[C])
		time.Sleep(2 * time.Second)
		f.publish(t, C, 5)
		f.publish(t, C, 6)
		if f.held(C) != 2 {
			t.Fatalf("C holds %d cells, want 2", f.held(C))
		}
		want := func(from, to int, index uint32, standing bool, hops uint8) bool {
			sent := f.psubs[from].SeacastWant(f.hosts[to].ID(), f.root, index, standing, hops)
			time.Sleep(time.Second)
			return sent
		}
		// One step: S → F (kept, passed on) → C (answered) → F (served, serves S) → S.
		if !want(S, F, 5, true, 1) {
			t.Fatal("S's routed WANT to F was not sent")
		}
		if f.ctr(F).StandingKept.Load() != 1 || f.ctr(F).Routed.Load() != 1 || f.ctr(F).RouteStepped.Load() != 0 || f.ctr(F).AdmittedByWant.Load() != 1 || f.ctr(F).StandingServed.Load() != 1 || f.held(S) != 1 || f.ctr(S).AdmittedByWant.Load() != 1 {
			t.Fatalf("one step: F kept %d routed %d stepped %d admitted %d served %d; S holds %d admitted %d; want 1 1 0 1 1 1 1",
				f.ctr(F).StandingKept.Load(), f.ctr(F).Routed.Load(), f.ctr(F).RouteStepped.Load(), f.ctr(F).AdmittedByWant.Load(), f.ctr(F).StandingServed.Load(), f.held(S), f.ctr(S).AdmittedByWant.Load())
		}
		if f.ctr(C).WantsV4.Load() != 1 || f.ctr(C).WantsStanding.Load() != 1 {
			t.Fatalf("C saw %d v4 WANTs, %d standing; want 1 1 (F's own standing hop)", f.ctr(C).WantsV4.Load(), f.ctr(C).WantsStanding.Load())
		}
		// The budget: a second routed request in the same slot is kept but not passed on.
		if !want(S, F, 6, true, 1) {
			t.Fatal("S's second routed WANT was not sent")
		}
		if f.ctr(F).RouteRefused.Load() != 1 || f.ctr(F).Routed.Load() != 1 || f.ctr(F).StandingKept.Load() != 2 || f.held(S) != 1 {
			t.Fatalf("at the budget: F refused %d routed %d kept %d; S holds %d; want 1 1 2 1", f.ctr(F).RouteRefused.Load(), f.ctr(F).Routed.Load(), f.ctr(F).StandingKept.Load(), f.held(S))
		}
		// The next slot renews it: the same request, passed on now.
		f.psubs[F].SeacastAdvanceSlot(1)
		f.psubs[F].SeacastAdvanceSlot(2)
		time.Sleep(100 * time.Millisecond)
		if !want(S, F, 6, true, 1) {
			t.Fatal("S's repeated routed WANT was not sent")
		}
		if f.ctr(F).Routed.Load() != 2 || f.ctr(F).StandingKept.Load() != 2 || f.held(S) != 2 {
			t.Fatalf("after the slot advanced: F routed %d kept %d; S holds %d; want 2 2 2", f.ctr(F).Routed.Load(), f.ctr(F).StandingKept.Load(), f.held(S))
		}
		// Duty NONE at N: a routed request to a peer whose duty is NONE is outside may_be_asked at
		// S, refused at the sender and counted; the receiver's rule is tested by injecting the WANT
		// past the sender: N reads it without its hops, keeps it (S is DECLARED), passes nothing on.
		f.publish(t, C, 7)
		if want(S, N, 7, true, 1) || f.ctr(S).AskOutside.Load() != 1 {
			t.Fatalf("a routed WANT to a peer of duty NONE: sent, or S counted %d (want 1)", f.ctr(S).AskOutside.Load())
		}
		done := make(chan struct{})
		f.gs(S).p.eval <- func() {
			f.gs(S).sendRPC(f.hosts[N].ID(), rpcWithControl(nil, nil, []*pb.ControlIWant{{MessageIDs: []string{encodeWantV2(f.root, 7, true, 1)}}}, nil, nil, nil), false)
			close(done)
		}
		<-done
		time.Sleep(time.Second)
		if f.ctr(N).WantsRouted.Load() != 1 || f.ctr(N).StandingKept.Load() != 1 || f.ctr(N).Routed.Load() != 0 || f.ctr(N).RouteNoLink.Load() != 0 || f.ctr(N).RouteRefused.Load() != 0 || f.held(S) != 2 {
			t.Fatalf("duty NONE: N saw routed %d, kept %d, routed %d, no-link %d, refused %d; S holds %d; want 1 1 0 0 0 2", f.ctr(N).WantsRouted.Load(), f.ctr(N).StandingKept.Load(), f.ctr(N).Routed.Load(), f.ctr(N).RouteNoLink.Load(), f.ctr(N).RouteRefused.Load(), f.held(S))
		}
		// may_be_asked: a plain WANT to F for an index F neither serves nor offered is refused at S.
		if want(S, F, 8, false, 0) || f.ctr(S).AskOutside.Load() != 2 || f.ctr(F).WantsV4.Load() != 3 {
			t.Fatalf("an ask outside may_be_asked: sent, or S counted %d (want 2), or F saw %d WANTs (want 3)", f.ctr(S).AskOutside.Load(), f.ctr(F).WantsV4.Load())
		}
		// A plain WANT to C, whose interest holds every index, for a cell C lacks: allowed; kept
		// standing at C without the flag, S being DECLARED; served when C publishes it.
		if !want(S, C, 9, false, 0) {
			t.Fatal("S's plain WANT to C was not sent")
		}
		// C has seen F's two standing hops; S's plain WANT is a third v4 WANT with the flag clear.
		if f.ctr(C).StandingKept.Load() != 1 || f.ctr(C).WantsStanding.Load() != 2 || f.ctr(C).WantsV4.Load() != 3 {
			t.Fatalf("the DECLARED asker's plain WANT at C: kept %d, standing WANTs seen %d, v4 WANTs %d; want 1 2 3 (the flag clear, the standing implicit)", f.ctr(C).StandingKept.Load(), f.ctr(C).WantsStanding.Load(), f.ctr(C).WantsV4.Load())
		}
		f.publish(t, C, 9)
		if f.ctr(C).StandingServed.Load() != 1 || f.held(S) != 3 {
			t.Fatalf("after C published the cell: served %d, S holds %d; want 1 3", f.ctr(C).StandingServed.Load(), f.held(S))
		}
		var declared bool
		done = make(chan struct{})
		f.gs(C).p.eval <- func() {
			b := f.gs(C).seacast.wantP[f.hosts[S].ID()][f.root]
			declared = b != nil && b.Has(9)
			close(done)
		}
		<-done
		if !declared {
			t.Fatal("C did not record S's WANT as its DECLARED interest (want_p)")
		}
	})
}

// TestSeacastRoutedWantSteps is the step beyond one: S's WANT with two steps to F1, which has no
// serving link but a forwarding one, goes to F2 with one step left, F2 passes it to C with none,
// and the cell returns C → F2 → F1 → S. A WANT with one step at F1, which has no serving link,
// finds no route: silence, counted.
func TestSeacastRoutedWantSteps(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// 0 S, 1 F1, 2 F2, 3 C.
		f := newRouteFixture(t, ctx, 4, nil, TypeParams{Eager: true, RNode: 2, RouteHops: 2})
		S, F1, F2, C := 0, 1, 2, 3
		connect(t, f.hosts[S], f.hosts[F1])
		connect(t, f.hosts[F1], f.hosts[F2])
		connect(t, f.hosts[F2], f.hosts[C])
		time.Sleep(2 * time.Second)
		f.publish(t, C, 7)
		f.publish(t, C, 8)
		want := func(to int, index uint32, hops uint8) {
			if !f.psubs[S].SeacastWant(f.hosts[to].ID(), f.root, index, true, hops) {
				t.Fatalf("S's routed WANT for %d was not sent", index)
			}
			time.Sleep(time.Second)
		}
		want(F1, 7, 2)
		if f.ctr(F1).Routed.Load() != 1 || f.ctr(F1).RouteStepped.Load() != 1 || f.ctr(F2).Routed.Load() != 1 || f.ctr(F2).RouteStepped.Load() != 0 || f.ctr(F2).StandingServed.Load() != 1 || f.ctr(F1).StandingServed.Load() != 1 || f.held(S) != 1 {
			t.Fatalf("two steps: F1 routed %d stepped %d served %d; F2 routed %d stepped %d served %d; S holds %d; want 1 1 1 1 0 1 1",
				f.ctr(F1).Routed.Load(), f.ctr(F1).RouteStepped.Load(), f.ctr(F1).StandingServed.Load(), f.ctr(F2).Routed.Load(), f.ctr(F2).RouteStepped.Load(), f.ctr(F2).StandingServed.Load(), f.held(S))
		}
		if f.ctr(C).WantsRouted.Load() != 0 || f.ctr(F2).WantsRouted.Load() != 1 || f.ctr(F1).WantsRouted.Load() != 1 {
			t.Fatalf("hops seen: C %d F2 %d F1 %d; want 0 1 1", f.ctr(C).WantsRouted.Load(), f.ctr(F2).WantsRouted.Load(), f.ctr(F1).WantsRouted.Load())
		}
		// One step at F1, which has no serving link: no route.
		want(F1, 8, 1)
		if f.ctr(F1).RouteNoLink.Load() != 1 || f.ctr(F1).Routed.Load() != 1 || f.ctr(F1).StandingKept.Load() != 2 || f.held(S) != 1 {
			t.Fatalf("no route: F1 no-link %d routed %d kept %d; S holds %d; want 1 1 2 1", f.ctr(F1).RouteNoLink.Load(), f.ctr(F1).Routed.Load(), f.ctr(F1).StandingKept.Load(), f.held(S))
		}
	})
}
