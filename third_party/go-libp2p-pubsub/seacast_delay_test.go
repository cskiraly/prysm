package pubsub

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
)

// TestSeacastStartDelay is START_DELAY (§4.3's deferred_offers, [D8])
// on two routers with a pull-only type whose delay is one second: an offer at the group's
// first sight asks nothing until known_at + START_DELAY exactly, then asks, the ask not counted
// against the IHAVE limits; an offer after the delay asks at once and counts; a deferred offer of
// a chunk that arrives by another way before the instant is satisfied, not asked; a deferred
// offer of a group that expires before the instant is cancelled; the dispositions add up to the
// deferred count and no firing is early.
func TestSeacastStartDelay(t *testing.T) {
	// With an offer table the deferred ask goes through the retry; without one (or past the
	// table's per-peer bound, as under ALL_JOINED) through the deferred set's own announcers.
	for _, withTable := range []bool{true, false} {
		testSeacastStartDelay(t, withTable)
	}
}

func testSeacastStartDelay(t *testing.T, withTable bool) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const topic = "seg/row/2"
		roots := []string{strings.Repeat("1", haveRootLen), strings.Repeat("2", haveRootLen), strings.Repeat("3", haveRootLen)}
		hosts := getDefaultHosts(t, 2)
		params := DefaultGossipSubParams()
		params.IDontWantMessageThreshold = 1
		psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
			T := &testObjectType{name: "row", params: TypeParams{Eager: false, ServeLimit: 64, AnnounceExtra: AnnounceAllJoined, StartDelay: time.Second},
				topics: []string{topic}, store: NewMapCellStore(), threshold: 16,
				topicOf: func(r string) (string, bool) {
					return topic, len(r) == haveRootLen && (r[0] == '1' || r[0] == '2' || r[0] == '3')
				}}
			opts := []Option{
				WithGossipSubParams(params),
				WithMessageSignaturePolicy(StrictNoSign),
				WithMessageIdFn(seacastTestID),
				WithHaveBitmaps(seacastTestIndex),
				WithPhaseForwarding(func(tp string) bool { return !strings.HasPrefix(tp, "seg/") }, 2),
				WithIWantDiscipline(200 * time.Millisecond), // the harness's cells' pull discipline, which the offer table needs
			}
			if withTable {
				opts = append(opts, WithOfferTable(nil)) // the retry reads it; without one the deferred set's announcers are asked
			}
			return append(opts, WithSeacast([]ObjectType{T}, nil))
		})
		seacastOrdZeroAtEnd(t, psubs)
		for _, ps := range psubs {
			if _, err := ps.Subscribe(topic); err != nil {
				t.Fatal(err)
			}
		}
		connect(t, hosts[0], hosts[1])
		time.Sleep(2 * time.Second)
		a, b := psubs[0], psubs[1]
		gsA, gsB := a.rt.(*GossipSubRouter), b.rt.(*GossipSubRouter)
		cell := func(root string, i byte) []byte {
			return append([]byte(root+string(rune(i))), bytes.Repeat([]byte{'a' + i}, 64)...)
		}
		read := func(gs *GossipSubRouter, f func()) {
			done := make(chan struct{})
			gs.p.eval <- func() { f(); close(done) }
			<-done
		}
		holds := func(gs *GossipSubRouter, root string, index uint32) (held bool) {
			read(gs, func() {
				if m := gs.have.mine[root]; m != nil && m.bits.Has(index) {
					held = true
				}
			})
			return
		}
		iasked := func(gs *GossipSubRouter) (n int) {
			read(gs, func() { n = gs.iasked[hosts[0].ID()] })
			return
		}

		// 1. The first offer of group 1 at its first sight: nothing asked for 999 ms, asked at the
		// second, the ask not counted against the IHAVE limits.
		if err := a.Publish(topic, cell(roots[0], 0)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(999 * time.Millisecond)
		if holds(gsB, roots[0], 0) || gsA.seacast.ctr.ServedNonEager.Load() != 0 {
			t.Fatal("B pulled the cell before the start delay ran")
		}
		if n := gsB.seacast.ctr.OffersDeferred.Load(); n != 1 {
			t.Fatalf("B deferred %d offers, want 1", n)
		}
		time.Sleep(101 * time.Millisecond)
		if !holds(gsB, roots[0], 0) {
			t.Fatal("B did not pull the cell after the start delay")
		}
		if n := gsB.seacast.ctr.DeferredAsked.Load(); n != 1 {
			t.Fatalf("B's deferred asks %d, want 1", n)
		}
		if n := iasked(gsB); n != 0 {
			t.Fatalf("B's asks counted against the IHAVE limit %d after the deferred ask, want 0", n)
		}

		// 2. An offer of the same group after its delay ran asks at once, and counts.
		if err := a.Publish(topic, cell(roots[0], 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if !holds(gsB, roots[0], 1) {
			t.Fatal("B did not pull at once an offer made after the delay")
		}
		if n := gsB.seacast.ctr.OffersDeferred.Load(); n != 1 {
			t.Fatalf("B deferred %d offers after the delay ran, want 1 still", n)
		}
		if n := iasked(gsB); n != 1 {
			t.Fatalf("B's asks counted against the IHAVE limit %d after the immediate ask, want 1", n)
		}

		// 3. A deferred offer of group 2 satisfied by a copy that reaches B another way (sent by
		// hand) before the instant: no ask.
		if err := a.Publish(topic, cell(roots[1], 0)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if n := gsB.seacast.ctr.OffersDeferred.Load(); n != 2 {
			t.Fatalf("B deferred %d offers, want 2", n)
		}
		tp := topic
		read(gsA, func() {
			gsA.sendRPC(hosts[1].ID(), rpcWithMessages(&pb.Message{Data: cell(roots[1], 0), Topic: &tp}), false)
		})
		time.Sleep(100 * time.Millisecond)
		if !holds(gsB, roots[1], 0) {
			t.Fatal("B does not hold the copy sent by hand")
		}
		served := gsA.seacast.ctr.ServedNonEager.Load()
		time.Sleep(time.Second)
		if n := gsB.seacast.ctr.DeferredSatisfied.Load(); n != 1 {
			t.Fatalf("B's deferred offers satisfied %d, want 1", n)
		}
		if n := gsA.seacast.ctr.ServedNonEager.Load(); n != served {
			t.Fatalf("A served %d after the satisfied offer's instant, want %d (no ask)", n, served)
		}

		// 4. A deferred offer of group 3 whose group expires before the instant: cancelled.
		if err := a.Publish(topic, cell(roots[2], 0)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if n := gsB.seacast.ctr.OffersDeferred.Load(); n != 3 {
			t.Fatalf("B deferred %d offers, want 3", n)
		}
		b.SeacastExpire([]string{roots[2]})
		time.Sleep(time.Second)
		if n := gsB.seacast.ctr.DeferredCancelled.Load(); n != 1 {
			t.Fatalf("B's deferred offers cancelled %d, want 1", n)
		}
		if holds(gsB, roots[2], 0) {
			t.Fatal("B pulled a cell of an expired group")
		}
		c := gsB.seacast.ctr
		if c.OffersDeferred.Load() != c.DeferredAsked.Load()+c.DeferredSatisfied.Load()+c.DeferredCancelled.Load() {
			t.Fatalf("the dispositions do not add up: deferred %d = asked %d + satisfied %d + cancelled %d + pending", c.OffersDeferred.Load(), c.DeferredAsked.Load(), c.DeferredSatisfied.Load(), c.DeferredCancelled.Load())
		}
		if n := c.DeferredEarly.Load(); n != 0 {
			t.Fatalf("%d firings before their instant, want 0", n)
		}
	})
}
