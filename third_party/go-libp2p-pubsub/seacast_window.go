package pubsub

// The live window (protocol-v2.md §4.2 and v0.3 §8.1). A group is a
// descriptor committed at a slot, named by its key, so its slot is fixed; a node's current slot
// only moves forward (SeacastAdvanceSlot), and a group's slot is live from its start until it is
// LiveWindow slots behind the current one. A chunk, offer or ask of a group whose slot has left the
// window is ignored before level 1, as is a chunk of a later slot (a block from a future slot). A
// group's active lifetime ends when its slot leaves the window if it has not ended before; the
// tombstone an earlier expiry leaves (sc.expired: the application's SeacastExpire, or the ledger's
// aging of a path root) is kept until the window has passed the slot, and then goes: from then on
// the window keeps the group out. Nodes need not agree on the window or the slot. The application
// supplies the slots: the type's SlotOf for a root it can place, and the node's current slot.

// seacastRootState is root's place in the node's window: expired (a tombstone, or its slot has left
// the window) or future (its slot is ahead of the current one). A root the path does not own, or
// whose slot the application cannot place, or before the first advance, is neither.
func (gs *GossipSubRouter) seacastRootState(root string) (expired, future bool) {
	sc := gs.seacast
	if sc == nil {
		return false, false
	}
	if _, dead := sc.expired[root]; dead {
		return true, false
	}
	if !sc.slotKnown {
		return false, false
	}
	s, ok := gs.seacastSlotOf(root)
	if !ok {
		return false, false
	}
	if s > sc.slot {
		return false, true
	}
	return s+sc.limits.LiveWindow <= sc.slot, false
}

// seacastRootExpired is seacastRootState's first answer, for the callers that drop both ways.
func (gs *GossipSubRouter) seacastRootExpired(root string) bool {
	e, _ := gs.seacastRootState(root)
	return e
}

// seacastSlotOf asks the root's owning type for its slot.
func (gs *GossipSubRouter) seacastSlotOf(root string) (uint64, bool) {
	T := gs.seacastRootType(root)
	if T == nil {
		return 0, false
	}
	return T.SlotOf(root)
}

// seacastAdvanceSlot moves the node's current slot forward: the tombstones the window has passed
// go, and the live groups whose slot has left the window expire with their pull state. A lower slot
// is ignored and counted (the window only moves forward). Router goroutine.
func (gs *GossipSubRouter) seacastAdvanceSlot(slot uint64) {
	sc := gs.seacast
	if sc == nil {
		return
	}
	if sc.slotKnown && slot < sc.slot {
		sc.ctr.SlotRegress.Add(1)
		return
	}
	if !sc.slotKnown || slot > sc.slot {
		sc.forwarded = nil // the forwarding budget is per slot (§4.5, FORWARD_LIMIT): renewed at an actual advance
	}
	sc.slot, sc.slotKnown = slot, true
	passed := map[string]bool{} // the tombstones the window passed: already dropped, not expired again
	for root := range sc.expired {
		if s, ok := gs.seacastSlotOf(root); ok && s+sc.limits.LiveWindow <= slot {
			delete(sc.expired, root)
			passed[root] = true
			sc.ctr.TombstonesDropped.Add(1)
		}
	}
	var gone []string
	for root := range sc.roots {
		if _, dead := sc.expired[root]; dead || passed[root] {
			continue
		}
		if s, ok := gs.seacastSlotOf(root); ok && s+sc.limits.LiveWindow <= slot {
			gone = append(gone, root)
		}
	}
	for _, root := range gone {
		sc.ctr.WindowExpired.Add(1)
		gs.seacastDropGroup(root) // no tombstone: the window keeps it out from here on
	}
	gs.seacastDropStaleWaits(slot)
}

// seacastDropStaleWaits is protocol.md §4.2's drop_stale_waits (spec f6c19db) for what the group's own
// slot leaves alone (a root the application cannot place): a kept copy goes when the slot it names leaves
// the live window, its reservation back; a sender's ties to a root go when the slot its first copy named
// does, through drop_tie: its offers of those indices and their asks go, and the retry runs without it
// where the group can be checked. Router goroutine, at the slot's advance (the window moves only then).
func (gs *GossipSubRouter) seacastDropStaleWaits(slot uint64) {
	sc := gs.seacast
	stale := func(s uint64) bool { return s+sc.limits.LiveWindow <= slot }
	for mid, e := range sc.pending {
		if e.slotOK && stale(e.slot) {
			delete(sc.pending, mid)
			sc.pendingOf[e.from]--
			sc.ctr.StaleWaits.Add(1)
		}
	}
	for root, byPeer := range sc.tieSlot {
		for p, s := range byPeer {
			ids, tied := sc.tied[root][p]
			if !tied {
				delete(byPeer, p) // its ties went another way (released, expired, the connection)
				continue
			}
			if !stale(s) {
				continue
			}
			delete(byPeer, p)
			delete(sc.tied[root], p)
			if len(sc.tied[root]) == 0 {
				delete(sc.tied, root)
			}
			sc.ctr.StaleWaits.Add(1)
			T := gs.seacastRootType(root)
			for index, mid := range ids {
				gs.seacastDropOffer(p, mid, root, index)
				if T != nil && T.HeaderKnown(root) {
					gs.retryOfferedPull(mid) // authenticable: the recovery goes on without p
				}
			}
		}
		if len(byPeer) == 0 {
			delete(sc.tieSlot, root)
		}
	}
}

// seacastDropGroup ends a group's active lifetime on the path: its pending copies, its store's
// served counts and its admission registrations go, and its pull state with them (offers, tried
// asks, asks in flight, promises, what is owed, and its queued frames, offers and asks: v0.5's D′,
// expireGroup). Router goroutine.
func (gs *GossipSubRouter) seacastDropGroup(root string) {
	sc := gs.seacast
	sc.storeForget([]string{root})
	sc.askedForget([]string{root})
	sc.standingForget(root)
	gs.seacastSamplesForget(root)
	sc.deferredForget(root)  // its deferred offers are cancelled (seacast_delay.go)
	delete(sc.aliases, root) // the other forms' ids of its cells
	delete(sc.groups, root)  // its state (seacast_complete.go)
	sc.orderForget(root)     // its ordering state (seacast_order.go), before its rebuilt indices go
	delete(sc.rebuilt, root) // its rebuilt indices (seacast_decode.go)
	delete(sc.tied, root)    // its ties go with it (protocol.md §8.1)
	gs.seacastOriginForget(root)
	for mid, e := range sc.pending {
		if e.root == root {
			delete(sc.pending, mid)
			sc.pendingOf[e.from]--
			sc.ctr.Expired.Add(1)
		}
	}
	if gs.have != nil {
		gs.expireGroup(root)
	}
}

// seacastGroupAged is the ledger's word that a path root's holdings aged out (haveHeartbeat, GROUP_TTL
// as holdTTL): the group expired before its slot left the window, so it leaves a tombstone until the
// window passes it. Router goroutine, from expireGroup.
func (gs *GossipSubRouter) seacastGroupAged(root string) {
	sc := gs.seacast
	if sc == nil || gs.seacastRootType(root) == nil {
		return
	}
	if sc.slotKnown {
		if s, ok := gs.seacastSlotOf(root); ok && s+sc.limits.LiveWindow <= sc.slot {
			return // its slot has left the window: the window keeps it out, no tombstone
		}
	}
	if sc.expired == nil {
		sc.expired = map[string]struct{}{}
	}
	if _, dead := sc.expired[root]; dead {
		return
	}
	sc.expired[root] = struct{}{}
	sc.storeForget([]string{root})
	sc.askedForget([]string{root})
	sc.standingForget(root)
	gs.seacastSamplesForget(root)
	sc.deferredForget(root)  // its deferred offers are cancelled (seacast_delay.go)
	delete(sc.aliases, root) // the other forms' ids of its cells
	delete(sc.groups, root)  // its state (seacast_complete.go)
	sc.orderForget(root)     // its ordering state (seacast_order.go), before its rebuilt indices go
	delete(sc.rebuilt, root) // its rebuilt indices (seacast_decode.go)
	delete(sc.tied, root)
	gs.seacastOriginForget(root)
	for mid, e := range sc.pending {
		if e.root == root {
			delete(sc.pending, mid)
			sc.pendingOf[e.from]--
			sc.ctr.Expired.Add(1)
		}
	}
}

// SeacastAdvanceSlot tells the path the node's current slot (the harness: the block's number as
// block m starts on every router). Any goroutine.
func (p *PubSub) SeacastAdvanceSlot(slot uint64) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.seacast == nil {
		return
	}
	select {
	case p.eval <- func() { gs.seacastAdvanceSlot(slot) }:
	case <-p.ctx.Done():
	}
}

// SeacastSlot is the node's current slot and whether one was set; SeacastTombstones the groups
// expired before their slot left the window, still kept out by name. For the harness's lines and
// the fixtures. Any goroutine.
func (p *PubSub) SeacastSlot() (uint64, bool) {
	var slot uint64
	var known bool
	p.seacastRead(func(gs *GossipSubRouter) { slot, known = gs.seacast.slot, gs.seacast.slotKnown })
	return slot, known
}

func (p *PubSub) SeacastTombstones() int {
	n := 0
	p.seacastRead(func(gs *GossipSubRouter) { n = len(gs.seacast.expired) })
	return n
}

// seacastRead runs f on the router goroutine with the path installed, and waits for it.
func (p *PubSub) seacastRead(f func(gs *GossipSubRouter)) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.seacast == nil {
		return
	}
	done := make(chan struct{})
	select {
	case p.eval <- func() { f(gs); close(done) }:
	case <-p.ctx.Done():
		return
	}
	select {
	case <-done:
	case <-p.ctx.Done():
	}
}
