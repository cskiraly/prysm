package pubsub

import (
	"fmt"
	"time"
)

// --- The pull rules on the phase topics only ---
//
// Phase forwarding acts on the topics its matcher accepts. The per-message pull rules this
// package adds act on every announced id: the offer table and its timed retry, the IWANT
// discipline with its hedges, and the commitment park with its promises (v0.5's E and B′
// included). Every id outside a group shares one park scope, so a peer slow to answer one such
// pull is parked for all of them. WithPhaseScopedPull confines those rules to the matcher's
// topics. An id announced on another topic is asked as stock gossipsub asks it: from each
// announcer, within the per-heartbeat IHAVE limits, with no offer kept, no window, no promise
// and no park.
//
// Node-level mechanisms stay node-wide, since one connection, one write queue and one heartbeat
// carry every topic: the hose window, paced gossip, the heartbeat limits and the HAVE dispatch's
// order. A request gate takes the topic, and is consulted for every id. The pull budget, pull
// memory, rarest-first order and the per-id IWANT budget are not scoped.

// stockAskTTL bounds how long an id asked under stock rules is remembered, so that the writer's
// report (v0.5's E) opens no promise for it. By then the id has arrived or been given up.
const stockAskTTL = 2 * time.Minute

// WithPhaseScopedPull confines the per-message pull rules to the topics the phase matcher
// accepts; ids on other topics are asked as stock gossipsub asks them. Under an unscoped park,
// a parked peer's IHAVE is then no longer dropped whole: its ids on the matcher's topics are
// filtered at ask time, as under the park per group, and its other ids are asked. Requires
// WithPhaseForwarding first.
func WithPhaseScopedPull() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("scoped pull requires a gossipsub router")
		}
		if gs.phaseForward == nil {
			return fmt.Errorf("scoped pull requires WithPhaseForwarding first")
		}
		gs.phaseForward.scopePull = true
		gs.stockAsked = make(map[string]time.Time)
		return nil
	}
}

// pullScopeOn reports whether the pull rules are confined to the phase topics.
func (gs *GossipSubRouter) pullScopeOn() bool {
	return gs.phaseForward != nil && gs.phaseForward.scopePull
}

// pullScoped reports whether the pull rules apply to an id announced on topic: always, unless
// WithPhaseScopedPull confines them to the phase topics.
func (gs *GossipSubRouter) pullScoped(topic string) bool {
	return !gs.pullScopeOn() || gs.phaseForward.match(topic)
}

// noteStockAsk remembers an id asked under stock rules. Router goroutine.
func (gs *GossipSubRouter) noteStockAsk(mid string) {
	gs.stockAsked[mid] = time.Now()
}

// stockAsk reports whether mid was asked under stock rules. Router goroutine.
func (gs *GossipSubRouter) stockAsk(mid string) bool {
	_, ok := gs.stockAsked[mid]
	return ok
}

// sweepStockAsks forgets the ids asked under stock rules once they are stockAskTTL old.
// Heartbeat.
func (gs *GossipSubRouter) sweepStockAsks() {
	for mid, at := range gs.stockAsked {
		if time.Since(at) >= stockAskTTL {
			delete(gs.stockAsked, mid)
		}
	}
}
