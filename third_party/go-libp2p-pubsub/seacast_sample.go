package pubsub

// The sampler (protocol-v2.md §4.10 sample, ask_sample, resample; §4.5's standing request; §6.3's
// SAMPLE_RETRY, SAMPLE_RETRY2, SAMPLE_OUTSTANDING, ROUTE_HOPS).
// A sampler's interest is DECLARED and its duty NONE: it learns the group ids from the
// block and declares each sample to one peer as a standing WANT, no promise. The first phase
// asks every sample at once, one peer each, among the fresh links of the type (not yet asked for
// a sample of the block, not parked for the group): a link of ordinary custody that serves the
// index, else a forwarding link as a routed request (hops = ROUTE_HOPS); a sample only high
// custody serves waits SAMPLE_RETRY and goes to the second phase. A sample still missing after
// SAMPLE_RETRY goes to the second phase: the peer is parked for the group and the sample asked of
// another fresh peer (ordinary custody, a routed request, high custody last) with the short wait
// SAMPLE_RETRY2, at most SAMPLE_OUTSTANDING such asks in flight per block, the rest held until a
// wait ends; the hunt ends when no fresh link is left (missing, for the application's verdict)
// or the group expires. One sample per peer per block is the invariant (sampled_from). The
// statuses are the router's: waiting, held, arrived (accepted by the fill), missing after
// candidate exhaustion, expired; "unreachable" is the harness's diagnostic, not a status here. A
// second-phase slot frees when its wait ends, also after an early answer; a late answer still
// satisfies the sample, since the admission registered with the WANT survives the verdict. Every
// map, timer effect and snapshot lives on the router goroutine: the waits' callbacks hop through
// gs.p.eval, and a callback finds its sample's generation changed or its group expired and
// returns.

import (
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// SampleItem names one sample of a block: the group root and the index.
type SampleItem struct {
	Root  string
	Index uint32
}

// SampleStatus is a sample's state at a snapshot.
type SampleStatus uint8

const (
	SampleWaiting SampleStatus = iota // asked, within its wait
	SampleHeld                        // waiting for a second-phase slot
	SampleArrived                     // accepted by the fill
	SampleMissing                     // no fresh candidate left: missing, for the application's verdict
	SampleExpired                     // the group expired first
)

func (s SampleStatus) String() string {
	switch s {
	case SampleWaiting:
		return "waiting"
	case SampleHeld:
		return "held"
	case SampleArrived:
		return "arrived"
	case SampleMissing:
		return "missing"
	case SampleExpired:
		return "expired"
	}
	return "?"
}

// SampleAsk is one ask of a sample: the peer, the phase (1 or 2), and when; Routed says the ask
// went as a routed request.
type SampleAsk struct {
	Peer   peer.ID
	Phase  int
	At     time.Time
	Routed bool
}

// SampleReport is one sample's record at a snapshot (SeacastSampleStatus).
type SampleReport struct {
	Root      string
	Index     uint32
	Status    SampleStatus
	Asks      []SampleAsk
	ArrivedAt time.Time // zero unless arrived
}

type seacastSample struct {
	root   string
	index  uint32
	slot   uint64
	status SampleStatus
	phase  int // the phase of the ask in flight, 0 before any
	asks   []SampleAsk
	peer   peer.ID // the peer asked now
	gen    int     // the wait's generation: a callback of an older wait returns
	arrive time.Time
}

type seacastBlockSamples struct {
	samples     map[string]map[uint32]*seacastSample
	sampledFrom map[peer.ID]struct{} // the peers asked for a sample of the block (I6)
	inFlight    int                  // second-phase asks in flight
	held        []*seacastSample     // waiting for a slot, in order
}

// seacastSampleBlock is the block's sampling state, by the slot the groups share.
func (sc *seacast) seacastSampleBlock(slot uint64) *seacastBlockSamples {
	if sc.samples == nil {
		sc.samples = map[uint64]*seacastBlockSamples{}
	}
	b := sc.samples[slot]
	if b == nil {
		b = &seacastBlockSamples{samples: map[string]map[uint32]*seacastSample{}, sampledFrom: map[peer.ID]struct{}{}}
		sc.samples[slot] = b
	}
	return b
}

// seacastSampleStart is sample(g, bits) for a block's draw (§4.10): the samples recorded as the
// node's interest, and every one asked at once in the first phase. Router goroutine.
func (gs *GossipSubRouter) seacastSampleStart(slot uint64, items []SampleItem) {
	sc := gs.seacast
	if sc == nil {
		return
	}
	b := sc.seacastSampleBlock(slot)
	var fresh []*seacastSample
	for _, it := range items {
		if len(it.Root) != haveRootLen || gs.seacastRootType(it.Root) == nil {
			continue
		}
		g := b.samples[it.Root]
		if g == nil {
			g = map[uint32]*seacastSample{}
			b.samples[it.Root] = g
		}
		if _, dup := g[it.Index]; dup {
			continue
		}
		s := &seacastSample{root: it.Root, index: it.Index, slot: slot}
		g[it.Index] = s
		fresh = append(fresh, s)
		sc.ctr.Samples.Add(1)
	}
	for _, s := range fresh {
		gs.seacastAskSample(s, true)
	}
}

// seacastHolds says whether the node holds the chunk at (root, index): accepted by the fill or
// its own. Router goroutine.
func (gs *GossipSubRouter) seacastHolds(root string, index uint32) bool {
	h := gs.have
	if h == nil {
		return false
	}
	m := h.mine[root]
	return m != nil && m.bits.Has(index)
}

// seacastHighCustody is high_custody(q, T) (§1.3): interest ALL, or a custody count above the
// base count the application set (SeacastLimits.BaseCustody; 0: only ALL counts).
func (gs *GossipSubRouter) seacastHighCustody(q peer.ID, T ObjectType) bool {
	j, ok := gs.seacastJoinForType(q, T)
	if !ok {
		return false
	}
	base := gs.seacast.limits.BaseCustody
	return j.Interest == InterestAll || (base > 0 && j.CustodyCount > base)
}

// seacastAskSample is ask_sample(g, i, first) (§4.10): one sample to one peer, never one asked
// for another sample of the block. Router goroutine.
func (gs *GossipSubRouter) seacastAskSample(s *seacastSample, first bool) {
	sc := gs.seacast
	if s.status == SampleArrived || s.status == SampleExpired {
		return
	}
	if gs.seacastHolds(s.root, s.index) {
		gs.seacastSampleArrivedNow(s)
		return
	}
	if gs.expired(s.root) {
		gs.seacastSampleExpire(s)
		return
	}
	T := gs.seacastRootType(s.root)
	if T == nil {
		return
	}
	prm := T.Params()
	b := sc.seacastSampleBlock(s.slot)
	if !first && prm.SampleOutstanding > 0 && b.inFlight >= prm.SampleOutstanding {
		if s.status != SampleHeld {
			s.status = SampleHeld
			b.held = append(b.held, s)
			sc.ctr.SamplesHeld.Add(1)
		}
		return
	}
	mid := encodeWant(s.root, s.index)
	var direct, via, high []peer.ID
	for _, q := range gs.seacastLinksOf(T) {
		if q == gs.p.host.ID() {
			continue
		}
		if _, used := b.sampledFrom[q]; used {
			continue
		}
		if gs.peerParkedFor(q, mid) {
			continue
		}
		switch {
		case gs.seacastServes(q, s.root, s.index) && !gs.seacastHighCustody(q, T):
			direct = append(direct, q)
		case gs.seacastServes(q, s.root, s.index):
			high = append(high, q)
		default:
			if j, ok := gs.seacastJoinForType(q, T); ok && j.Duty == DutyForward {
				via = append(via, q)
			}
		}
	}
	type class struct {
		peers []peer.ID
		hops  uint8
	}
	order := []class{{direct, 0}, {via, prm.RouteHops}}
	if !first {
		order = append(order, class{high, 0}) // high custody: the fallback
	}
	var cands []peer.ID
	var hops uint8
	for _, c := range order {
		if len(c.peers) > 0 {
			cands, hops = c.peers, c.hops
			break
		}
	}
	if cands == nil {
		if first {
			// Only high custody serves it, or nothing yet: the second phase after SAMPLE_RETRY.
			s.status, s.phase = SampleWaiting, 1
			sc.ctr.SamplesDeferred.Add(1)
			gs.seacastArmSampleWait(s, prm.SampleRetry, true, "")
			return
		}
		s.status = SampleMissing // nobody left to ask: missing, for the application's verdict
		sc.ctr.SamplesMissing.Add(1)
		return
	}
	gs.shufflePeers(cands)
	q := cands[0]
	b.sampledFrom[q] = struct{}{}
	phase := 1
	if !first {
		phase = 2
		b.inFlight++
	}
	gs.seacastAsk(q, s.root, s.index, true, hops) // a standing WANT, no promise (§4.10)
	s.asks = append(s.asks, SampleAsk{Peer: q, Phase: phase, At: time.Now(), Routed: hops > 0})
	s.status, s.phase, s.peer = SampleWaiting, phase, q
	sc.ctr.SamplesAsked.Add(1)
	if first {
		sc.ctr.SamplesFirst.Add(1)
	} else {
		sc.ctr.SamplesSecond.Add(1)
	}
	if hops > 0 {
		sc.ctr.SamplesRouted.Add(1)
	}
	wait := prm.SampleRetry
	if !first {
		wait = prm.SampleRetry2
	}
	gs.seacastArmSampleWait(s, wait, first, q)
}

// seacastArmSampleWait arms the sample's wait: the callback hops to the router goroutine and
// runs resample for this generation only. Router goroutine.
func (gs *GossipSubRouter) seacastArmSampleWait(s *seacastSample, wait time.Duration, first bool, q peer.ID) {
	s.gen++
	gen := s.gen
	time.AfterFunc(wait, func() {
		select {
		case gs.p.eval <- func() { gs.seacastResample(s, gen, first, q) }:
		case <-gs.p.ctx.Done():
		}
	})
}

// seacastResample is resample(g, i, q, first) (§4.10): the wait ran out. Router goroutine.
func (gs *GossipSubRouter) seacastResample(s *seacastSample, gen int, first bool, q peer.ID) {
	sc := gs.seacast
	if sc == nil || s.gen != gen {
		return // a newer wait is armed, or the sample is done
	}
	b := sc.seacastSampleBlock(s.slot)
	if !first {
		b.inFlight-- // the slot frees when the wait ends, answered or not
	}
	if s.status == SampleExpired || gs.expired(s.root) {
		gs.seacastSampleExpire(s)
	} else if s.status != SampleArrived {
		if q != "" {
			gs.seacastParkFor(q, s.root) // it held or should have held it (a first hop may have had no route)
		}
		gs.seacastAskSample(s, false) // the second phase: another peer, a short wait
	}
	T := gs.seacastRootType(s.root)
	cap := 0
	if T != nil {
		cap = T.Params().SampleOutstanding
	}
	for len(b.held) > 0 && (cap == 0 || b.inFlight < cap) {
		next := b.held[0]
		b.held = b.held[1:]
		if next.status != SampleHeld {
			continue
		}
		next.status = SampleWaiting
		gs.seacastAskSample(next, false)
	}
}

// seacastParkFor parks q for the group root for PARK_TTL (§4.10's park[q][g]): under the
// group-scoped park an entry for the group, else the peer-wide park; 30 s when no park option
// set a TTL (v0.3 §8.3's PARK_TTL). Router goroutine.
func (gs *GossipSubRouter) seacastParkFor(q peer.ID, root string) {
	ttl := gs.parkTTL
	if ttl == 0 {
		ttl = 30 * time.Second
	}
	now := time.Now()
	if gs.parkGroups != nil {
		byGroup := gs.parkGroups[q]
		if byGroup == nil {
			byGroup = make(map[string]*parkEntry)
			gs.parkGroups[q] = byGroup
		}
		e := byGroup[root]
		if e == nil {
			e = &parkEntry{}
			byGroup[root] = e
		}
		e.last, e.until = now, now.Add(ttl)
		return
	}
	if gs.parkedUntil == nil {
		gs.parkedUntil = make(map[peer.ID]time.Time)
	}
	gs.parkedUntil[q] = now.Add(ttl)
}

// seacastSampleArrived marks the sample at (root, index) arrived when a chunk of the path is
// accepted (the fill): the sample's wait keeps its slot until it ends. Router goroutine, from
// seacastAccepted.
func (gs *GossipSubRouter) seacastSampleArrived(root string, index uint32) {
	sc := gs.seacast
	if sc == nil || sc.samples == nil {
		return
	}
	for _, b := range sc.samples {
		if s := b.samples[root][index]; s != nil {
			gs.seacastSampleArrivedNow(s)
		}
	}
}

func (gs *GossipSubRouter) seacastSampleArrivedNow(s *seacastSample) {
	if s.status == SampleArrived {
		return
	}
	s.status, s.arrive = SampleArrived, time.Now()
	gs.seacast.ctr.SamplesArrived.Add(1)
}

func (gs *GossipSubRouter) seacastSampleExpire(s *seacastSample) {
	if s.status == SampleArrived || s.status == SampleExpired {
		return
	}
	s.status = SampleExpired
	s.gen++ // no callback of an older wait acts on it
	gs.seacast.ctr.SamplesExpired.Add(1)
}

// samplesForget ends the samples of an expired group: the ones not arrived are expired. Router
// goroutine, from seacastDropGroup.
func (gs *GossipSubRouter) seacastSamplesForget(root string) {
	sc := gs.seacast
	if sc == nil || sc.samples == nil {
		return
	}
	for _, b := range sc.samples {
		for _, s := range b.samples[root] {
			gs.seacastSampleExpire(s)
		}
	}
}

// SeacastSample is the application's draw for a block (§4.10, the harness at block arrival): the
// samples, each a group root and an index, declared at once in the first phase. slot is the
// block's slot, which the block's groups share. Any goroutine; never called under a lock the
// types' lookups take.
func (p *PubSub) SeacastSample(slot uint64, items []SampleItem) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.seacast == nil {
		return
	}
	select {
	case p.eval <- func() { gs.seacastSampleStart(slot, items) }:
	case <-p.ctx.Done():
	}
}

// SeacastSampleStatus is the samples of a block at this instant, for the application's verdict
// and the harness's lines. Any goroutine.
func (p *PubSub) SeacastSampleStatus(slot uint64) []SampleReport {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.seacast == nil {
		return nil
	}
	done := make(chan []SampleReport, 1)
	select {
	case p.eval <- func() {
		var out []SampleReport
		if b := gs.seacast.samples[slot]; b != nil {
			for root, g := range b.samples {
				for index, s := range g {
					out = append(out, SampleReport{Root: root, Index: index, Status: s.status, Asks: append([]SampleAsk(nil), s.asks...), ArrivedAt: s.arrive})
				}
			}
		}
		done <- out
	}:
	case <-p.ctx.Done():
		return nil
	}
	select {
	case out := <-done:
		return out
	case <-p.ctx.Done():
		return nil
	}
}
