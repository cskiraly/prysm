package pubsub

// The routed WANT and may_be_asked (protocol-v2.md §4.5's route_want and may_be_asked, §4.10's
// routed sample requests, §6.3's FORWARD_LIMIT and ROUTE_HOPS). A WANT
// with hops above zero that the node cannot answer is passed one step on, when the node's own
// duty to the asker is FORWARD and its forwarding budget for that peer in this slot is not spent:
// to a link that serves the index with hops 0, or, where none does and steps are left, to a link
// with duty FORWARD with one step fewer (the trivial route_next: no routing neighbours in this
// build, ROUTE_FLOOR off). The hop is the node's own standing WANT, so the answer is admitted by
// it and, accepted, serves the asker's standing entry (seacast_standing.go): the chunk returns
// the way the request went, each node seeing only the one before it. A node past its budget or
// without a link says nothing and is not penalised. may_be_asked is the asker's rule: an ask may
// go to a peer that offered the index, whose interest holds it, that claims the whole group, or,
// for a routed request, whose duty is FORWARD; the path's own asks are refused at the sender
// outside it, the ordinary asks counted.

import (
	"github.com/libp2p/go-libp2p/core/peer"
)

// seacastRoute passes p's request for (root, index), with hops steps left, one step on. Router
// goroutine, from handleIWant when the ask resolved to nothing held.
func (gs *GossipSubRouter) seacastRoute(p peer.ID, root string, index uint32, hops uint8) {
	sc := gs.seacast
	if sc == nil || sc.roles == nil || hops == 0 {
		return
	}
	T := gs.seacastRootType(root)
	if T == nil {
		return
	}
	// join_sent[p][T].duty: our own Join for the type, as the table gives it. A node of duty NONE
	// reads the WANT without its hops (§4.5).
	if self, ok := sc.roles.JoinOf(gs.p.host.ID(), T); !ok || self.Duty != DutyForward {
		return
	}
	if limit := T.Params().ForwardLimit; limit > 0 && sc.forwarded[p] >= limit {
		sc.ctr.RouteRefused.Add(1) // (X6) refused without penalty: the sampler's wait moves it on
		return
	}
	mid := encodeWant(root, index)
	var serving, forwarding []peer.ID
	for _, q := range gs.seacastLinksOf(T) {
		if q == p || gs.peerParkedFor(q, mid) {
			continue
		}
		if gs.seacastServes(q, root, index) {
			serving = append(serving, q)
			continue
		}
		if j, ok := sc.roles.JoinOf(q, T); ok && j.Duty == DutyForward {
			forwarding = append(forwarding, q)
		}
	}
	next, left, stepped := serving, uint8(0), false
	if len(next) == 0 && hops > 1 {
		next, left, stepped = forwarding, hops-1, true // one more step, toward the family
	}
	if len(next) == 0 {
		sc.ctr.RouteNoLink.Add(1) // no route: silence, as above
		return
	}
	gs.shufflePeers(next)
	if !gs.seacastAsk(next[0], root, index, true, left) {
		return
	}
	if sc.forwarded == nil {
		sc.forwarded = map[peer.ID]int{}
	}
	sc.forwarded[p]++
	sc.ctr.Routed.Add(1)
	if stepped {
		sc.ctr.RouteStepped.Add(1)
	}
}

// seacastMayBeAsked is may_be_asked(p, g, i, routed) (§4.5, P7): p offered or holds the index,
// p's interest holds it, p claims the whole group, or the request is routed and p's duty is
// FORWARD. True off the path. Router goroutine.
func (gs *GossipSubRouter) seacastMayBeAsked(p peer.ID, root string, index uint32, routed bool) bool {
	sc := gs.seacast
	if sc == nil || sc.roles == nil {
		return true // without a role table the asker reads no interest: the rule is the table's
	}
	T := gs.seacastRootType(root)
	if T == nil {
		return true // not a group of the path
	}
	if gs.have != nil {
		if e := gs.have.peers[p][root]; e != nil && (e.claimAll || e.bits.Has(index)) {
			return true // offered us, or holds it by its own word
		}
	}
	if in := gs.seacastInterestOfPeer(p, root); in != nil && in.Has(index) {
		return true
	}
	if routed {
		if j, ok := sc.roles.JoinOf(p, T); ok && j.Duty == DutyForward {
			return true // [D12] a routed request may go to any forwarding node
		}
	}
	return false
}

// seacastNoteAskOutside counts an ordinary ask (v0.5's sendAsk: the retry, the last resort)
// written outside may_be_asked, for the gate's count; the ordinary asks go to announcers, so the
// count is expected at zero. Router goroutine.
func (gs *GossipSubRouter) seacastNoteAskOutside(p peer.ID, mid string) {
	sc := gs.seacast
	if sc == nil || gs.have == nil {
		return
	}
	root, index, ok := decodeWant(mid)
	if !ok {
		if root, index, ok = gs.have.index(mid); !ok {
			return
		}
	}
	if len(root) != haveRootLen || sc.roots[root] == nil {
		return
	}
	if !gs.seacastMayBeAsked(p, root, index, false) {
		sc.ctr.AskOutside.Add(1)
	}
}
