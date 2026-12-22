package pubsub

import (
	"fmt"
	"math/bits"
	"sync"
	"sync/atomic"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"
)

// --- The hold: one aggregate of a slot and committee cut through, the others store-and-forward ---
//
// A node that forwards an aggregate's chunks before it decodes them cannot apply gossip's subset
// rule (ignore an aggregate whose votes are all in one already accepted) until the decode. pq-silver
// (gattaca-com, 48d90e7, crates/gossip/src/handler/seacast/store.rs) sends an unverified claim of the
// aggregate's votes beside its chunks and ranks the groups of one slot and committee by it:
//   - Of the groups of a slot and committee, one is forwarded before its level 2 (its decode and
//     check): the first seen, displaced only by one whose claimed votes are a strict superset of
//     its own, which demotes it to held (rank).
//   - A held group's chunks are taken, kept and asked for as any other's, but its writes to peers
//     (pushes and answers alike) wait, up to holdDeferred a group, and it is not offered (no IHAVE).
//     Its HAVEs still go out.
//   - At its level 2 a group is let go, its waiting writes made, unless a group that passed level 2
//     before has all its votes: then it is never forwarded, and its waiting writes are dropped
//     (settle).
//   - A group of the node's own passes by construction and is forwarded (settle_ours).
//   - Silver lets go the held group with the most votes when the forwarded one fails level 2
//     (promote). Level 2 never fails here, so that is not built.
//
// The fetch stop (WithGroupHoldFetchStop, not Silver's) also saves the held groups' bytes
// on the node's own downlink, which the hold alone leaves to the decode:
//   - A held group that a passed group covers, at its opening or at that group's pass, is
//     covered then, without waiting for its own level 2: whatever it holds, it adds no vote,
//     and it would never be forwarded. The caller stops fetching it (stop, covered).
//   - With park on, a held group that the forwarded group's claim covers is parked at its
//     opening: the caller tells its peers not to push it, and keeps what still arrives. Its
//     fate waits for the forwarded group's level 2, which covers it. One group of a slot and
//     committee is then fetched at a time, unless another claims votes the first lacks.
//     Unparking when the forwarded group fails level 2 or stalls is not built: it never
//     fails here, and its sources are honest.
//
// The claim is the caller's: which frames are of which group, its slot and committee, its votes,
// and how many distinct frames decode it. Level 2 is the K-th distinct frame's first copy here.

// holdDeferred is the most writes a held group keeps for when it is let go (Silver's DEFERRED).
const holdDeferred = 1024

// HoldClaim is what a group's claim says.
type HoldClaim struct {
	Group     string   // the group, as the frames of one aggregate share it
	Committee string   // the slot and committee: the groups ranked together
	Votes     []uint64 // the votes it claims, a bitset; not changed once given
	K         int      // the distinct frames that decode the group
}

// GroupHoldStats counts a node's hold (all counts are of groups unless named otherwise).
type GroupHoldStats struct {
	// Opened: groups seen, of which Ours were the node's own and Unranked claimed no vote (both
	// forwarded). CutThrough: forwarded at their opening; HeldAtOpen: held at it; Demoted: cut
	// through until a strict superset displaced them.
	Opened, Ours, Unranked, CutThrough, HeldAtOpen, Demoted atomic.Int64
	// At level 2: Passed, forwarded from then on (LetGo of them were held until then); Covered,
	// never forwarded.
	Passed, LetGo, Covered atomic.Int64
	// Writes (frames to a peer): Deferred while held, at the router (sendRPC) and the writer
	// (WriterDeferred of them); Made when let go; DroppedDeferred when covered; OverBound past
	// holdDeferred; DroppedCovered, written after the group was covered.
	Deferred, WriterDeferred, Made, DroppedDeferred, OverBound, DroppedCovered atomic.Int64
	// OffersDropped: IHAVE ids of held groups taken out at the writer.
	OffersDropped atomic.Int64
	// Under the fetch stop: Parked, groups parked at their opening; FetchStopped, groups
	// covered before their level 2 (counted in Covered too), StoppedParked of them parked.
	Parked, FetchStopped, StoppedParked atomic.Int64
}

// HoldStop is what the fetch stop asks of its caller for a group: stop pushes of it to the node
// (Covered false: parked), or stop fetching it at all (Covered true: a passed group covers it).
type HoldStop struct {
	Claim   *HoldClaim
	Covered bool
}

type heldGroup struct {
	claim *HoldClaim
	votes int
	n     int // distinct frames seen (first copies through the router)
	// held and settled are written by the router under mu and read by the writers under it.
	held, settled bool
	parked        bool            // under the fetch stop's park: its pushes stopped
	deferred      []deferredWrite // under mu
}

type deferredWrite struct {
	p peer.ID
	m *pb.Message
}

type groupHold struct {
	claimOf func(mid string) (*HoldClaim, bool)
	stats   *GroupHoldStats
	// on turns the writer's check on at the first group held.
	on atomic.Bool
	mu sync.Mutex
	// groups and byCommittee: written by the router under mu; the writers read groups under it.
	groups      map[string]*heldGroup
	byCommittee map[string][]*heldGroup
	// The fetch stop (optional): stop is called with each group's stops, on the router
	// goroutine with mu released; stops collects them under mu.
	stop  func(HoldStop)
	park  bool
	stops []HoldStop
}

// WithGroupHold holds, of the groups of each slot and committee, all but one until their level 2,
// as pq-silver does with its aggregates (see the top of hold.go). claimOf names a frame's claim by
// its message id, and an IHAVE id's by the same id; it is called from the router and the writers
// at once. stats may be nil.
func WithGroupHold(claimOf func(mid string) (*HoldClaim, bool), stats *GroupHoldStats) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("the group hold requires a gossipsub router")
		}
		if claimOf == nil {
			return fmt.Errorf("the group hold needs a claim per frame")
		}
		if stats == nil {
			stats = new(GroupHoldStats)
		}
		gs.hold = &groupHold{claimOf: claimOf, stats: stats,
			groups: make(map[string]*heldGroup), byCommittee: make(map[string][]*heldGroup)}
		return nil
	}
}

// WithGroupHoldFetchStop adds the fetch stop to the hold (see the top of hold.go): stop is told
// when a held group is covered before its level 2, and with park, when one is parked. It must
// come after WithGroupHold. stop runs on the router goroutine, which is the event loop: it must
// not wait on the node (ExpireMessages and HaveSuppress post to that loop), so it does such
// work from a goroutine of its own.
func WithGroupHoldFetchStop(stop func(HoldStop), park bool) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.hold == nil {
			return fmt.Errorf("the fetch stop requires WithGroupHold before it")
		}
		if stop == nil {
			return fmt.Errorf("the fetch stop needs a stop function")
		}
		gs.hold.stop, gs.hold.park = stop, park
		return nil
	}
}

func voteCount(v []uint64) int {
	n := 0
	for _, w := range v {
		n += bits.OnesCount64(w)
	}
	return n
}

// holdCovers says whether the votes of a include every vote of b, b having one at least (Silver's
// covers: same slot and committee, which the caller's grouping gives).
func holdCovers(a, b *heldGroup) bool {
	if b.votes == 0 {
		return false
	}
	for i, w := range b.claim.Votes {
		var x uint64
		if i < len(a.claim.Votes) {
			x = a.claim.Votes[i]
		}
		if w&^x != 0 {
			return false
		}
	}
	return true
}

func (g *heldGroup) primary() bool { return !g.held && !g.settled }
func (g *heldGroup) passed() bool  { return g.settled && !g.held }

// coveredByPassed says whether another group of g's slot and committee that passed has g's votes.
// Under mu.
func (h *groupHold) coveredByPassed(g *heldGroup) bool {
	for _, o := range h.byCommittee[g.claim.Committee] {
		if o != g && o.passed() && holdCovers(o, g) {
			return true
		}
	}
	return false
}

// arrive records a frame the router is about to forward, a received one or the node's own, on its
// first copy: it opens its group at the first, ranks a peer's group or settles one of the node's
// own, and settles a peer's group at its K-th distinct frame. Router goroutine. The writes it lets
// go are returned, to be sent once mu is released.
func (h *groupHold) arrive(gs *GossipSubRouter, msg *Message) []deferredWrite {
	d := h.see(gs.p.idGen.ID(msg), msg.ReceivedFrom == gs.p.host.ID())
	if h.stop != nil {
		for _, s := range h.takeStops() {
			h.stop(s)
		}
	}
	return d
}

// takeStops returns the fetch stop's stops collected so far and forgets them.
func (h *groupHold) takeStops() []HoldStop {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.stops
	h.stops = nil
	return s
}

// see is arrive's work on a frame's id; ours marks a frame of the node's own publish.
func (h *groupHold) see(mid string, ours bool) []deferredWrite {
	c, ok := h.claimOf(mid)
	if !ok {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.groups[c.Group]
	if g == nil {
		g = &heldGroup{claim: c, votes: voteCount(c.Votes)}
		h.groups[c.Group] = g
		h.stats.Opened.Add(1)
		if g.votes > 0 {
			h.byCommittee[c.Committee] = append(h.byCommittee[c.Committee], g)
		}
		switch {
		case ours:
			// Our own: level 2 holds by construction, and its chunks go out whatever its votes.
			g.settled = true
			h.stats.Ours.Add(1)
			h.stats.Passed.Add(1)
			h.stopCoveredBy(g)
		case g.votes == 0:
			h.stats.Unranked.Add(1)
		default:
			h.rank(g)
			h.stopAtOpen(g)
		}
	}
	g.n++
	if g.n == g.claim.K && !g.settled {
		return h.settle(g)
	}
	return nil
}

// rank is Silver's: g, just opened for a group from a peer, is forwarded if its votes are a strict
// superset of those of the group forwarded so far, which is then held; or if there is none, and no
// group that passed has its votes. Otherwise it is held. Under mu.
func (h *groupHold) rank(g *heldGroup) {
	var primary *heldGroup
	for _, o := range h.byCommittee[g.claim.Committee] {
		if o != g && o.primary() {
			primary = o
			break
		}
	}
	switch {
	case primary != nil && holdCovers(g, primary) && g.votes > primary.votes:
		primary.held = true
		h.stats.Demoted.Add(1)
		h.stats.CutThrough.Add(1)
	case primary != nil:
		g.held = true
	default:
		g.held = h.coveredByPassed(g)
	}
	if g.held {
		h.stats.HeldAtOpen.Add(1)
		h.on.Store(true)
	} else if primary == nil {
		h.stats.CutThrough.Add(1)
	}
	if primary != nil && primary.held {
		h.on.Store(true)
	}
}

// settle is level 2's pass: g is forwarded from now on unless a group that passed before has its
// votes. The writes it held are returned to be made, or dropped. Under mu.
func (h *groupHold) settle(g *heldGroup) []deferredWrite {
	wasHeld := g.held
	g.settled = true
	g.held = h.coveredByPassed(g)
	d := g.deferred
	g.deferred = nil
	if g.held {
		h.stats.Covered.Add(1)
		h.stats.DroppedDeferred.Add(int64(len(d)))
		return nil
	}
	h.stats.Passed.Add(1)
	if wasHeld {
		h.stats.LetGo.Add(1)
	}
	h.stopCoveredBy(g)
	return d
}

// stopAtOpen is the fetch stop at a group's opening, after rank: a held group that a passed
// group covers is covered now; with park, one that the forwarded group's claim covers is parked,
// and so is a forwarded group that g just demoted. Under mu.
func (h *groupHold) stopAtOpen(g *heldGroup) {
	if h.stop == nil {
		return
	}
	if g.held && h.coveredByPassed(g) {
		h.stopCovered(g)
		return
	}
	if !h.park {
		return
	}
	for _, o := range h.byCommittee[g.claim.Committee] {
		switch {
		case o == g || o.settled:
		case !g.held && o.held && !o.parked && holdCovers(g, o):
			h.parkGroup(o) // demoted by g, whose claim has all its votes
		case g.held && !g.parked && o.primary() && holdCovers(o, g):
			h.parkGroup(g)
		}
	}
}

// stopCoveredBy is the fetch stop at g's pass: every held group of its slot and committee whose
// votes g has is covered now. Under mu.
func (h *groupHold) stopCoveredBy(g *heldGroup) {
	if h.stop == nil {
		return
	}
	for _, o := range h.byCommittee[g.claim.Committee] {
		if o != g && o.held && !o.settled && holdCovers(g, o) {
			h.stopCovered(o)
		}
	}
}

// parkGroup parks a held group: its pushes to the node are to stop. Under mu.
func (h *groupHold) parkGroup(g *heldGroup) {
	g.parked = true
	h.stats.Parked.Add(1)
	h.stops = append(h.stops, HoldStop{Claim: g.claim})
}

// stopCovered settles a held group as covered before its level 2, as settle would at it, and asks
// that it no longer be fetched. Under mu.
func (h *groupHold) stopCovered(g *heldGroup) {
	g.settled = true
	h.stats.Covered.Add(1)
	h.stats.FetchStopped.Add(1)
	if g.parked {
		h.stats.StoppedParked.Add(1)
	}
	h.stats.DroppedDeferred.Add(int64(len(g.deferred)))
	g.deferred = nil
	h.stops = append(h.stops, HoldStop{Claim: g.claim, Covered: true})
}

// release sends the writes a group let go had waiting. Router goroutine, mu not held.
func (h *groupHold) release(gs *GossipSubRouter, d []deferredWrite) {
	for _, w := range d {
		gs.sendRPC(w.p, rpcWithMessages(w.m), false)
	}
	h.stats.Made.Add(int64(len(d)))
}

// heldWrite reports whether a frame's group is held, and then puts the write off (while the group
// waits for its level 2, up to holdDeferred) or drops it (once it is covered). Under mu.
func (h *groupHold) heldWrite(p peer.ID, m *pb.Message, mid string, writer bool) (held bool) {
	c, ok := h.claimOf(mid)
	if !ok {
		return false
	}
	g := h.groups[c.Group]
	if g == nil || !g.held {
		return false
	}
	switch {
	case g.settled:
		h.stats.DroppedCovered.Add(1)
	case len(g.deferred) >= holdDeferred:
		h.stats.OverBound.Add(1)
	default:
		g.deferred = append(g.deferred, deferredWrite{p: p, m: m})
		h.stats.Deferred.Add(1)
		if writer {
			h.stats.WriterDeferred.Add(1)
		}
	}
	return true
}

// gate takes a held group's frames out of an RPC to p before it is queued: put off while the group
// waits for its level 2, dropped once it is covered. Every send path reaches sendRPC, so this is
// where a held group's pushes and answers stop, before a claim (a group header) is sent ahead of
// them. Returns the RPC left, a copy when something was taken out, nil when nothing is. Router
// goroutine.
func (h *groupHold) gate(gs *GossipSubRouter, p peer.ID, out *RPC) *RPC {
	if len(out.Publish) == 0 || !h.on.Load() {
		return out
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.strip(gs.p.idGen.RawID, p, out, false)
}

// strip is gate's and write's work on the frames, and write's on the IHAVE ids too. Under mu.
func (h *groupHold) strip(idOf func(*pb.Message) string, p peer.ID, out *RPC, writer bool) *RPC {
	var keep []*pb.Message
	changed := false
	for i, m := range out.Publish {
		if h.heldWrite(p, m, idOf(m), writer) {
			if !changed {
				keep, changed = append([]*pb.Message(nil), out.Publish[:i]...), true
			}
			continue
		}
		if changed {
			keep = append(keep, m)
		}
	}
	var ihave []*pb.ControlIHave
	ihaveChanged := false
	if writer {
		for i, ih := range out.GetControl().GetIhave() {
			var ids []string
			dropped := false
			for j, id := range ih.GetMessageIDs() {
				if c, ok := h.claimOf(id); ok && h.groups[c.Group] != nil && h.groups[c.Group].held {
					if !dropped {
						ids, dropped = append([]string(nil), ih.GetMessageIDs()[:j]...), true
					}
					h.stats.OffersDropped.Add(1)
					continue
				}
				if dropped {
					ids = append(ids, id)
				}
			}
			if dropped && !ihaveChanged {
				ihave, ihaveChanged = append([]*pb.ControlIHave(nil), out.Control.Ihave[:i]...), true
			}
			switch {
			case dropped && len(ids) > 0:
				ihave = append(ihave, &pb.ControlIHave{TopicID: ih.TopicID, MessageIDs: ids})
			case !dropped && ihaveChanged:
				ihave = append(ihave, ih)
			}
		}
	}
	if !changed && !ihaveChanged {
		return out
	}
	cp := shallowRPCCopy(out)
	cp.urgent = out.urgent
	if changed {
		cp.Publish = keep
	}
	if ihaveChanged {
		ctl := out.Control
		cp.Control = &pb.ControlMessage{Ihave: ihave, Iwant: ctl.Iwant, Graft: ctl.Graft, Prune: ctl.Prune, Idontwant: ctl.Idontwant, Extensions: ctl.Extensions}
	}
	if len(cp.Publish) == 0 && rpcOtherwiseEmpty(cp) {
		return nil
	}
	cp.size = proto.Size(&cp.RPC)
	return cp
}

// write is the writer's check: a held group's frames queued before it was held (a demotion) are
// put off or dropped as at the gate, and its IHAVE ids are taken out (a held group is not offered).
// Writer goroutine.
func (h *groupHold) write(gs *GossipSubRouter, p peer.ID, rpc *RPC) *RPC {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.strip(gs.p.idGen.RawID, p, rpc, true)
}
