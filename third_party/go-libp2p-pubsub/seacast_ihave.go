package pubsub

// Gossipsub's two IHAVE limits as written (protocol-v2.md §4.3 and §4.8, protocol.md §4.4 v0.7).
// With the path installed, MaxIHaveMessages counts the offer-bearing
// RPCs from a peer within a heartbeat and MaxIHaveLength the asks made of it in reply to its
// offers; over either, the peer's offers are still recorded and what the node would ask of it is
// held back to the next heartbeat, where the retry runs for it with its checks (handleIHave,
// askFrom, clearIHaveCounters). Only asks in reply to offers count: the retry's, the last
// resort's and the re-drive's do not (sendAsk, retryOfferedPull, redrivePulls). The limits delay
// asks and lose no offer.

import "github.com/libp2p/go-libp2p/core/peer"

// seacastHoldBack keeps the chunks whose ask a limit held back, with the peer that offered them
// (empty for a re-drive without one). Router goroutine.
func (gs *GossipSubRouter) seacastHoldBack(mids []string, p peer.ID) {
	sc := gs.seacast
	if sc == nil || len(mids) == 0 {
		return
	}
	if sc.heldBack == nil {
		sc.heldBack = map[string]map[peer.ID]struct{}{}
	}
	for _, mid := range mids {
		peers, held := sc.heldBack[mid]
		if !held {
			peers = map[peer.ID]struct{}{}
			sc.heldBack[mid] = peers
			sc.ctr.HeldBack.Add(1)
		}
		if p != "" {
			peers[p] = struct{}{}
		}
	}
}

// seacastRetryHeldBack runs the retry for every chunk a limit held back, once the limits started
// again at the heartbeat. Router goroutine, from clearIHaveCounters.
func (gs *GossipSubRouter) seacastRetryHeldBack() {
	sc := gs.seacast
	if sc == nil || len(sc.heldBack) == 0 {
		return
	}
	held := sc.heldBack
	sc.heldBack = nil
	for mid, peers := range held {
		if gs.haveSeen(mid) {
			continue
		}
		sc.ctr.HeldBackRetried.Add(1)
		if _, sent := gs.retryOfferedPull(mid); !sent && len(peers) > 0 {
			// The offer table, bounded per peer, kept no entry for it (ALL_JOINED offers run past
			// the bound): the announcers kept here are asked as the deferred offers' are
			// (seacast_delay.go), under the same checks.
			gs.seacastAskDeferred(mid, peers)
		}
	}
}
