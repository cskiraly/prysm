package pubsub

// START_DELAY (protocol-v2.md §4.3's on_offer and deferred_offers, [D8], R7):
// a secondary axis waits. An offer of a group of a type with a start delay that
// arrives before known_at + START_DELAY is recorded as an offer (the table, the holders) and asked
// for no earlier than that instant, on one timer per group that hops to the router goroutine; the
// ask then runs the retry with its checks (holdings, offers, the gate, ties, parks, asks in flight,
// expiry) and does not count against the IHAVE limits, as the retry's asks never do. known_at is
// the earliest the node knew the group's id: its first sight on the path (a chunk, an offer, a
// WANT naming it) or the application's word at block arrival (SeacastKnown), whichever came
// first; a later word never restarts it. Holdings, acceptance and the standing service stay live
// under the delay; only the offer-driven asks wait, on every path that makes them (the retry is
// the one they share). The dispositions, per (chunk, peer): asked after the delay, satisfied
// before the ask (the chunk came another way, the other axis's fill among them), cancelled at the
// firing (expired, gone, parked, tied, or an ask already in flight to another announcer), or
// pending while the timer has not fired; OffersDeferred = DeferredAsked + DeferredSatisfied +
// DeferredCancelled + the pending, and DeferredEarly counts a firing before its instant.

import (
	"sort"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// seacastDeferred is one group's deferred offers: the instant their asks may go, the timer's
// generation, and per chunk the peers that offered it.
type seacastDeferred struct {
	until time.Time
	gen   int
	mids  map[string]map[peer.ID]struct{}
}

// noteKnown records the earliest knowledge of root (known_at[g]); a root known already keeps its
// instant. Router goroutine.
func (sc *seacast) noteKnown(root string) {
	if sc.knownAt == nil {
		sc.knownAt = map[string]time.Time{}
	}
	if _, known := sc.knownAt[root]; !known {
		sc.knownAt[root] = time.Now()
	}
}

// seacastDelayUntil is the instant before which an offer of mid is not asked for: known_at +
// START_DELAY of the root's type; ok is false when the type has no delay or the root is not the
// path's. Router goroutine.
func (gs *GossipSubRouter) seacastDelayUntil(mid string) (root string, until time.Time, ok bool) {
	sc := gs.seacast
	if sc == nil || gs.have == nil {
		return "", time.Time{}, false
	}
	root, _, ok = decodeWant(mid)
	if !ok {
		root, _, ok = gs.have.index(mid)
	}
	if !ok || len(root) != haveRootLen {
		return "", time.Time{}, false
	}
	T := gs.seacastRootType(root)
	if T == nil {
		return "", time.Time{}, false
	}
	delay := T.Params().StartDelay
	if delay <= 0 {
		return "", time.Time{}, false
	}
	sc.noteKnown(root)
	return root, sc.knownAt[root].Add(delay), true
}

// seacastDeferOffer defers the ask of mid, offered by p, while its group's delay has not run: the
// chunk joins the group's deferred set and the group's timer is armed at the instant; true when
// deferred. p is empty on a retry path, which defers the chunk without an offer to count. Router
// goroutine, from considerAnnounced (the offer is in the table by then) and retryOfferedPull.
func (gs *GossipSubRouter) seacastDeferOffer(p peer.ID, mid string) bool {
	root, until, ok := gs.seacastDelayUntil(mid)
	if !ok || !time.Now().Before(until) {
		return false
	}
	sc := gs.seacast
	if sc.deferred == nil {
		sc.deferred = map[string]*seacastDeferred{}
	}
	d := sc.deferred[root]
	if d == nil {
		d = &seacastDeferred{until: until, mids: map[string]map[peer.ID]struct{}{}}
		sc.deferred[root] = d
		d.gen++
		gen := d.gen
		time.AfterFunc(time.Until(until), func() {
			select {
			case gs.p.eval <- func() { gs.seacastDeferredFire(root, gen) }:
			case <-gs.p.ctx.Done():
			}
		})
	}
	peers := d.mids[mid]
	if peers == nil {
		peers = map[peer.ID]struct{}{}
		d.mids[mid] = peers
	}
	if p != "" {
		if _, dup := peers[p]; !dup {
			peers[p] = struct{}{}
			sc.ctr.OffersDeferred.Add(1)
		}
	}
	return true
}

// seacastDeferredFire is the group's instant: every deferred chunk of it is settled, satisfied
// where the node holds it by now, cancelled where the group expired, else retried with the
// retry's checks, the peer the retry asks counted as asked and the other announcers as cancelled
// (an ask of the chunk is in flight now). Router goroutine, from the timer through eval.
func (gs *GossipSubRouter) seacastDeferredFire(root string, gen int) {
	sc := gs.seacast
	if sc == nil {
		return
	}
	d := sc.deferred[root]
	if d == nil || d.gen != gen {
		return
	}
	delete(sc.deferred, root)
	if time.Now().Before(d.until) {
		sc.ctr.DeferredEarly.Add(int64(len(d.mids)))
	}
	expired := gs.expired(root)
	for mid, peers := range d.mids {
		if gs.haveSeen(mid) {
			sc.ctr.DeferredSatisfied.Add(int64(len(peers)))
			continue
		}
		if expired {
			sc.ctr.DeferredCancelled.Add(int64(len(peers)))
			sc.ctr.DeferredExpired.Add(int64(len(peers)))
			continue
		}
		pick, sent := gs.retryOfferedPull(mid)
		reason := &sc.ctr.DeferredOutstanding
		if !sent {
			// The retry reads the offer table, which is bounded per peer (offerPerPeer) and so
			// records few of a type's offers under ALL_JOINED (every forwarded chunk offered to
			// every joined peer); the deferred set kept its own announcers, so the ask goes to
			// one of them under the retry's checks (part 3's D1 rows smoke: 40 416 deferred, none
			// asked, before this).
			pick, sent, reason = gs.seacastAskDeferred(mid, peers)
		}
		for p := range peers {
			if sent && p == pick {
				sc.ctr.DeferredAsked.Add(1)
			} else {
				sc.ctr.DeferredCancelled.Add(1)
				reason.Add(1)
			}
		}
	}
}

// seacastAskDeferred asks one of the announcers the deferred set kept for mid, under the retry's
// checks (connected, not parked for the group, not tied to its root, no ask of the chunk
// outstanding to it, the request gate, the pull discipline's window) and under the type's
// SERVE_LIMIT, which the announcer applies without a word: an announcer asked the limit's worth
// of the group already is passed over. The announcers are ranked per chunk (phaseRank, as the
// pushes are), so a group's asks spread over its announcers instead of piling on one. The ask
// is a retry's, not counted against the IHAVE limits. Router goroutine, from seacastDeferredFire.
func (gs *GossipSubRouter) seacastAskDeferred(mid string, peers map[peer.ID]struct{}) (peer.ID, bool, *atomic.Int64) {
	sc := gs.seacast
	limit := 0
	var root string
	if r, _, ok := gs.seacastDelayUntil(mid); ok {
		root = r
		if T := gs.seacastRootType(root); T != nil {
			limit = T.Params().ServeLimit
		}
	}
	cands := make([]peer.ID, 0, len(peers))
	for p := range peers {
		if _, connected := gs.peers[p]; !connected {
			continue
		}
		if gs.peerParkedFor(p, mid) || gs.seacastTiedTo(p, mid) || gs.seacastAskOutstanding(p, mid) {
			continue
		}
		if limit > 0 && sc.askedOf[root][p] >= limit {
			continue // at the announcer's serving limit for the group: a further ask is refused without a word
		}
		if !gs.requestAllowed(p, gs.offerTopic[mid], mid) {
			continue
		}
		cands = append(cands, p)
	}
	if len(cands) == 0 {
		return "", false, &sc.ctr.DeferredNoAnnouncer
	}
	sort.Slice(cands, func(i, j int) bool {
		ri, rj := phaseRank(mid, cands[i]), phaseRank(mid, cands[j])
		if ri != rj {
			return ri > rj
		}
		return cands[i] < cands[j]
	})
	pick := cands[0]
	if !gs.iwantAllowed(mid, pick) {
		return "", false, &sc.ctr.DeferredNotAllowed
	}
	gs.gossipTracer.AddPromise(pick, []string{mid})
	gs.noteIWantSent(pick, []string{mid})
	if gs.requestGate != nil {
		gs.requestGate.Committed(pick, []string{mid})
	}
	gs.sendRPC(pick, rpcWithControl(nil, nil, []*pb.ControlIWant{{MessageIDs: []string{mid}}}, nil, nil, nil), false)
	return pick, true, &sc.ctr.DeferredOutstanding
}

// deferredForget drops a group's deferred offers at its expiry, cancelled. Router goroutine, from
// seacastDropGroup.
func (sc *seacast) deferredForget(root string) {
	d := sc.deferred[root]
	if d == nil {
		return
	}
	delete(sc.deferred, root)
	for _, peers := range d.mids {
		sc.ctr.DeferredCancelled.Add(int64(len(peers)))
	}
}

// SeacastKnown tells the path that the application knows the groups' ids (the block arrived):
// their known_at where the path has not seen them yet; a root known already keeps its earlier
// instant. Any goroutine.
func (p *PubSub) SeacastKnown(roots []string) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.seacast == nil {
		return
	}
	done := make(chan struct{})
	select {
	case p.eval <- func() {
		for _, root := range roots {
			if gs.seacastRootType(root) != nil {
				gs.seacast.noteKnown(root)
			}
		}
		close(done)
	}:
	case <-p.ctx.Done():
		return
	}
	select {
	case <-done:
	case <-p.ctx.Done():
	}
}
