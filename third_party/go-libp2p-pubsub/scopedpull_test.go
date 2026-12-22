package pubsub

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p-pubsub/timecache"
	"github.com/libp2p/go-libp2p/core/peer"
)

// newScopedPullRouter is a router with the pull rules a SEACAST arm runs (the IWANT discipline,
// the offer table, the commitment park per group, optionally v0.5's E) and phase forwarding on
// the "votes" topics, with or without WithPhaseScopedPull.
func newScopedPullRouter(t *testing.T, scoped, perGroup, atWrite bool) *GossipSubRouter {
	t.Helper()
	gs := &GossipSubRouter{iasked: make(map[peer.ID]int)}
	ps := &PubSub{rt: gs, seenMessages: timecache.NewTimeCache(time.Minute), eval: make(chan func(), 64),
		ctx: t.Context()}
	gs.p = ps
	opts := []Option{
		WithPhaseForwarding(func(topic string) bool { return strings.HasPrefix(topic, "votes") }, 2),
		WithIWantDiscipline(200 * time.Millisecond),
		WithOfferTable(nil),
		WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, new(atomic.Int64), new(atomic.Int64)),
	}
	if perGroup {
		opts = append(opts, WithIHaveParkPerGroup(nil))
	}
	if atWrite {
		opts = append(opts, WithSpecV05(SpecV05{PromiseAtWrite: true}, nil))
	}
	if scoped {
		opts = append(opts, WithPhaseScopedPull())
	}
	for _, o := range opts {
		if err := o(ps); err != nil {
			t.Fatal(err)
		}
	}
	return gs
}

// announce is handleIHave's tail for one id: what p's announcement of mid on topic asks for.
func announce(gs *GossipSubRouter, p peer.ID, topic, mid string) bool {
	iwant := make(map[string]string)
	var candidates []string
	gs.considerAnnounced(p, topic, mid, iwant, &candidates)
	return len(gs.selectIWants(candidates, iwant, p, 100)) == 1
}

func TestPhaseScopedPull(t *testing.T) {
	a, b := peer.ID("a"), peer.ID("b")
	root := strings.Repeat("v", 32)
	vote, vote2 := encodeWant(root, 0), encodeWant(root, 1)
	bg, bg2 := "block-1", "block-2"

	t.Run("off: the rules act on every topic, and one break parks the peer for all ids outside a group", func(t *testing.T) {
		gs := newScopedPullRouter(t, false, true, false)
		if !announce(gs, a, "block", bg) {
			t.Fatal("first ask of the background id refused")
		}
		if gs.offerTable[bg] == nil || gs.iwantPromised[bg][a].IsZero() {
			t.Fatal("without the scope, the background id should have an offer and a promise")
		}
		if announce(gs, b, "block", bg) {
			t.Fatal("without the scope, the discipline should refuse a second ask inside its window")
		}
		at := gs.iwantPromised[bg][a]
		gs.promiseDue(bg, a, at, at)
		if announce(gs, a, "block", bg2) {
			t.Fatal("without the scope, a break on one background id should park its peer for the next")
		}
	})

	t.Run("on: an id off the phase topics is asked as stock gossipsub asks it", func(t *testing.T) {
		gs := newScopedPullRouter(t, true, true, false)
		if !announce(gs, a, "block", bg) || !announce(gs, b, "block", bg) {
			t.Fatal("each announcer of a background id should be asked, with no window")
		}
		if gs.offerTable[bg] != nil || gs.offerTried[bg] != nil || gs.iwantPromised[bg] != nil {
			t.Fatal("a background id should leave no offer, tried ask or promise")
		}
		if _, ok := gs.iwantAsked[bg]; ok {
			t.Fatal("a background id should leave no discipline entry")
		}
		if !gs.stockAsk(bg) {
			t.Fatal("a background ask should be remembered for the writer")
		}
		// The vote topic keeps every rule: an offer, the window, the promise and the park.
		if !announce(gs, a, "votes_0", vote) || gs.offerTable[vote] == nil || gs.iwantPromised[vote][a].IsZero() {
			t.Fatal("a vote should be asked under the rules, with an offer and a promise")
		}
		if announce(gs, b, "votes_0", vote) {
			t.Fatal("the discipline should refuse a second ask of a vote inside its window")
		}
		at := gs.iwantPromised[vote][a]
		gs.promiseDue(vote, a, at, at)
		if gs.parkBreaksCtr.Load() != 1 || !gs.peerParkedFor(a, vote2) {
			t.Fatalf("breaks %d, parked for the vote group %v: want 1 and parked", gs.parkBreaksCtr.Load(), gs.peerParkedFor(a, vote2))
		}
		if !announce(gs, a, "block", bg2) {
			t.Fatal("a peer parked for a vote group should still be asked for background ids")
		}
	})

	t.Run("on, unscoped park: a parked peer's background ids are asked, its votes filtered", func(t *testing.T) {
		gs := newScopedPullRouter(t, true, false, false)
		gs.parkedUntil[a] = time.Now().Add(time.Minute)
		if announce(gs, a, "votes_0", vote) {
			t.Fatal("a parked peer's vote should not be asked")
		}
		if !announce(gs, a, "block", bg) {
			t.Fatal("a parked peer's background id should be asked")
		}
	})

	t.Run("on, v0.5's E: the writer opens no promise for a background ask", func(t *testing.T) {
		gs := newScopedPullRouter(t, true, true, true)
		if !announce(gs, a, "block", bg) || !announce(gs, a, "votes_0", vote) {
			t.Fatal("both asks should be made")
		}
		gs.promisesFromWrite(a, []string{bg, vote}, time.Now())
		if gs.iwantPromised[bg] != nil || gs.iwantPromised[vote][a].IsZero() {
			t.Fatalf("promises after the write: background %v, vote %v; want none and one", gs.iwantPromised[bg], gs.iwantPromised[vote])
		}
		gs.stockAsked[bg] = time.Now().Add(-stockAskTTL)
		gs.sweepStockAsks()
		if gs.stockAsk(bg) {
			t.Fatal("the sweep should forget a background ask stockAskTTL old")
		}
	})

	t.Run("the option requires phase forwarding first", func(t *testing.T) {
		gs := &GossipSubRouter{}
		if err := WithPhaseScopedPull()(&PubSub{rt: gs}); err == nil {
			t.Fatal("want an error without WithPhaseForwarding")
		}
	})
}
