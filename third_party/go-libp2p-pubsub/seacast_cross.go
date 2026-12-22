package pubsub

// The cross-fill (protocol-v2.md §4.2: for (g, i) in T.project(f): fill(g, i, f, p); §1.1's
// project and cross, R4). A cell belongs to a
// column and to a row and arrives in one wire form or the other. The fill on the arrival's own
// axis is seacastAccepted's; this is the fill on the other axis, the complete one (d2): the
// ledger's local bit and the learned id for the other group, so an ask by index resolves there
// (haveResolveWant reads both), the asks made by index on that axis closed, the canonical cell
// under the other id in the type's store, the standing requests there served with that axis's
// form, a sample of ours on that axis arrived, and the holding to that axis's suppression scope
// (its topic's mesh, where the node joined it). Idempotent per pair: a cell held under its other
// group already fills nothing again. The two wire forms have two message ids, so the seen check
// would not deduplicate across the axes (d3): the other form's id is marked seen here and a
// pending copy of it dropped, so a later copy on the other axis is a duplicate, acknowledged and
// not validated again; a rejected cell's other id is rejected too (seacastCrossReject). The
// announce on the other axis (an offer to the topic's joined peers under ALL_JOINED) is step 2's;
// a chunk is never pushed on a row topic (EAGER off).

import (
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// seacastProject is §1.1's project: the pairs one chunk fills, its own and, for a two-axis type,
// the other.
func seacastProject(T ObjectType, root string, index uint32) []GroupIndex {
	out := []GroupIndex{{Root: root, Index: index}}
	if other, _, ok := T.Cross(root, index); ok {
		out = append(out, other)
	}
	return out
}

// seacastCrossFill is the fill on the chunk's other axis. Router goroutine, from seacastAccepted
// (an arrival, from its sender; the node's own single publish passes there too) and from
// seacastStoreOwn (the node's own batch publication, from = the node).
func (gs *GossipSubRouter) seacastCrossFill(T ObjectType, root string, index uint32, msg *Message, from peer.ID) {
	sc, h := gs.seacast, gs.have
	if sc == nil || h == nil {
		return
	}
	other, alias, ok := T.Cross(root, index)
	if !ok || len(other.Root) != haveRootLen || alias == "" {
		return
	}
	// The other axis's type, registered by its TopicOf as a root a WANT names first is; nil when
	// the node runs no type for that axis (rows off): nothing to fill there.
	T2 := gs.seacastRootType(other.Root)
	if T2 == nil {
		return
	}
	if expired, _ := gs.seacastRootState(other.Root); expired {
		return // an expired group is not taken up again (§4.2's fill); the live axis keeps the cell
	}
	if m := h.mine[other.Root]; m != nil && m.bits.Has(other.Index) {
		sc.ctr.CrossHeld.Add(1)
		return
	}
	// The alias (d3): seen as accepted, so a copy on the other axis is a duplicate; a copy of it
	// waiting at the gate is resolved by this acceptance.
	gs.p.markSeen(alias)
	sc.dropPending(alias)
	sc.noteAlias(other.Root, alias)
	// The ledger on the other axis, as Preprocess and the fill keep it for the arrival's own form:
	// the request ledger, the ask budget, the bit and the learned id, the asks by index closed.
	gs.noteArrival(alias, from)
	gs.clearIWantBudgetFor(alias)
	gs.haveNoteArrival(alias)
	gs.haveArrived(alias, from)
	// The store under the other id (a store shared by the axes keeps the canonical cell once and
	// answers under either root with that axis's form), then the standing requests waiting on
	// that axis, served with the other form, and a sample of ours there.
	gs.seacastStorePut(T2, other.Root, other.Index, msg)
	if st := T2.Store(); st != nil {
		if form, held := st.Get(other.Root, other.Index); held {
			gs.seacastServeStanding(T2, other.Root, other.Index, form)
			gs.seacastServeWaitingProbe(T2, other.Root, other.Index, form) // (R5) a probe that reached us while we decoded
		}
	}
	gs.seacastSampleArrived(other.Root, other.Index)
	// [c7] the holding to the other axis's suppression scope: the topic's mesh, where the node
	// joined it; the sender was acknowledged on the arrival's own axis.
	gs.seacastCheckCompletion(T2, other.Root) // under the machine: the holding below carries its claims
	if h.idontwantOn {
		if topic, placed := T2.TopicOf(other.Root); placed {
			gs.idontwantMesh(topic, []string{alias}, from)
		}
	}
	sc.ctr.CrossFilled.Add(1)
	gs.seacastCrossAnnounce(T2, other, alias, from)
}

// seacastCrossAnnounce is the forward's announce on the chunk's other axis (§4.4 under the
// type's ANNOUNCE_EXTRA): nothing is pushed on a pull-only axis, so
// the offer is the whole forward there. Under ALL_JOINED every joined peer of the axis's topic
// is offered the index, under SAMPLE the topic's mesh peers (the heartbeat's gossip reads the
// message cache, which never held a form the node did not publish), under NONE nobody; the
// sender, the peers known to hold the index, direct peers and peers below the gossip threshold
// are left out. A node whose own duty on that type is NONE (the source, a sampler) announces
// nothing, and a peer whose interest in the group excludes the index is not offered it: §4.4's
// relations are the type's. Router goroutine, from seacastCrossFill.
func (gs *GossipSubRouter) seacastCrossAnnounce(T2 ObjectType, other GroupIndex, alias string, from peer.ID) {
	topic, placed := T2.TopicOf(other.Root)
	if !placed || gs.seacastDutyNone(topic) {
		return
	}
	var candidates []peer.ID
	switch T2.Params().AnnounceExtra {
	case AnnounceNone:
		return
	case AnnounceAllJoined:
		for p := range gs.p.topics[topic] {
			candidates = append(candidates, p)
		}
	default:
		for p := range gs.mesh[topic] {
			candidates = append(candidates, p)
		}
	}
	csum := computeChecksum(alias)
	var out []peer.ID
	for _, p := range candidates {
		if p == from {
			continue
		}
		if _, direct := gs.direct[p]; direct {
			continue
		}
		if !gs.feature(GossipSubFeatureMesh, gs.peers[p]) || gs.score.Score(p) < gs.gossipThreshold {
			continue
		}
		if _, held := gs.unwanted[p][csum]; held || gs.announcedHolder(alias, p) || gs.havePeerHolds(p, other.Root, other.Index) {
			continue
		}
		if in := gs.seacastInterestOfPeer(p, other.Root); in != nil && !in.Has(other.Index) {
			continue // outside the peer's interest in the group: no offer (I3)
		}
		out = append(out, p)
	}
	for _, p := range out {
		if gs.hoseOffers != nil {
			gs.offerLater(p, topic, alias) // an offer leaves when the hose window has room (hoseoffer.go)
			continue
		}
		ids := gs.haveIHaveIDs(p, []string{alias})
		if len(ids) == 0 {
			continue
		}
		t := topic
		gs.sendRPC(p, rpcWithControl(nil, []*pb.ControlIHave{{TopicID: &t, MessageIDs: ids}}, nil, nil, nil, nil), gs.haveAnnounceUrgent())
	}
	gs.seacast.ctr.CrossAnnounced.Add(int64(len(out)))
}

// noteAlias records the other form's id under its root, for the duplicate's count. Router
// goroutine.
func (sc *seacast) noteAlias(root, alias string) {
	if sc.aliases == nil {
		sc.aliases = map[string]map[string]struct{}{}
	}
	g := sc.aliases[root]
	if g == nil {
		g = map[string]struct{}{}
		sc.aliases[root] = g
	}
	g[alias] = struct{}{}
}

// seacastNoteCrossDup counts a duplicate whose id is the other form of a cell filled through the
// other axis, by the copy's own type. Router goroutine, from seacastAckDuplicate.
func (gs *GossipSubRouter) seacastNoteCrossDup(mid string) {
	sc := gs.seacast
	if sc == nil || gs.have == nil || sc.aliases == nil {
		return
	}
	root, _, ok := gs.have.index(mid)
	if !ok || len(root) != haveRootLen {
		return
	}
	if _, alias := sc.aliases[root][mid]; !alias {
		return
	}
	T := gs.seacastRootType(root)
	if T == nil {
		return
	}
	if T.Params().Eager {
		sc.ctr.CrossDupEager.Add(1)
	} else {
		sc.ctr.CrossDupNonEager.Add(1)
	}
}

// seacastCrossReject carries a REJECT to the chunk's other form (d3): its id is rejected too, so
// a copy of it on the other axis is never acknowledged. Router goroutine, from seacastVerdict.
func (gs *GossipSubRouter) seacastCrossReject(topic, mid string) {
	sc := gs.seacast
	if sc == nil || gs.have == nil {
		return
	}
	T := gs.seacastType(topic)
	if T == nil {
		return
	}
	root, index, ok := gs.have.index(mid)
	if !ok || len(root) != haveRootLen {
		return
	}
	if _, alias, crossed := T.Cross(root, index); crossed && alias != "" {
		sc.rejected[alias] = struct{}{}
		sc.ctr.CrossRejected.Add(1)
	}
}
