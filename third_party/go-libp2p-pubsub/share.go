package pubsub

import (
	"fmt"
	"math"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"google.golang.org/protobuf/proto"
)

// --- Sharing rules: how the traffic kinds share a node's window ---
//
// The hose window is one per node and every topic it scopes shares it. A sharing rule decides,
// between the kinds of traffic the window carries (votes and aggregates, say), two things:
//   - at the window's grant, node-wide: which waiting peer writer a freed credit goes to, by the
//     key of the RPC that writer would send next;
//   - at each writer's pop, per peer: which of the queued scoped RPCs, ahead of the next
//     control-only RPC, goes next.
// The same rule acts at both points, so a writer granted a credit for its best RPC pops that RPC.
// RPCs that carry no scoped message keep their FIFO place and take no credit, as under
// HoseConfig.MessageTopics. The rules:
//   - ShareFIFO: arrival order, today's rule (the baseline that logs what the others would decide).
//   - ShareStrict: the lower kind first; arrival order within a kind.
//   - ShareFair: fair sharing by bytes: the kind with the fewest bytes served for its weight goes
//     first, and a kind that comes back after being idle rejoins at the level of the kind served
//     last, so it gets its share from then on, not a burst for the time it was idle.
//   - ShareEDF: the earliest deadline first, among the RPCs whose deadline has not passed; an RPC
//     past its deadline goes after every one that is not, in arrival order. The deadline and the
//     drop (ExpireMessages) are separate: this rule only orders.
// On the whole-message path (MessageSlots without HAVE state) the rule orders the queued RPCs
// itself. Under HAVE dispatch (frames) rarest-first already reorders the pop (rarestIndex); there
// the rule narrows the candidates to the ones it ranks first, and rarest-first picks among them
// (shareHavePickLocked), so ShareFIFO is rarest-first unchanged. A rule with frame classes is
// refused: both would rank the same candidates.

// SharePolicy names a sharing rule.
type SharePolicy int

const (
	ShareFIFO SharePolicy = iota
	ShareStrict
	ShareFair
	ShareEDF
)

// shareMaxKinds bounds the kinds a rule shares between (the counters are arrays).
const shareMaxKinds = 4

func (p SharePolicy) String() string {
	switch p {
	case ShareFIFO:
		return "fifo"
	case ShareStrict:
		return "strict"
	case ShareFair:
		return "fair"
	case ShareEDF:
		return "edf"
	}
	return fmt.Sprintf("policy(%d)", int(p))
}

// ParseSharePolicy reads a rule's name.
func ParseSharePolicy(s string) (SharePolicy, error) {
	for p := ShareFIFO; p <= ShareEDF; p++ {
		if p.String() == s {
			return p, nil
		}
	}
	return 0, fmt.Errorf("unknown sharing rule %q (want fifo, strict, fair or edf)", s)
}

// ShareRule is a node's sharing rule between traffic kinds.
type ShareRule struct {
	Policy SharePolicy
	// Kinds is the number of kinds, 1 to shareMaxKinds; Kind maps a scoped message's topic to
	// its kind, 0 to Kinds-1 (lower is first under ShareStrict). A scoped topic it maps outside
	// that range counts as kind Kinds-1.
	Kinds int
	Kind  func(topic string) int
	// Weights is each kind's weight under ShareFair (nil: equal).
	Weights []float64
	// Deadline is a message's deadline; ok false: none. ShareEDF orders by it (a message with
	// none sorts as past) and needs it; under every rule that has it, a pop sent after its
	// deadline counts as late (ShareStat.PopLate).
	Deadline func(m *pb.Message) (time.Time, bool)
}

func (r *ShareRule) validate() error {
	if r.Kinds < 1 || r.Kinds > shareMaxKinds {
		return fmt.Errorf("sharing rule needs 1 to %d kinds, has %d", shareMaxKinds, r.Kinds)
	}
	if r.Kind == nil {
		return fmt.Errorf("sharing rule needs a Kind function")
	}
	if r.Policy < ShareFIFO || r.Policy > ShareEDF {
		return fmt.Errorf("sharing rule: bad policy %d", int(r.Policy))
	}
	if r.Weights != nil && len(r.Weights) != r.Kinds {
		return fmt.Errorf("sharing rule: %d weights for %d kinds", len(r.Weights), r.Kinds)
	}
	for _, w := range r.Weights {
		if !(w > 0) {
			return fmt.Errorf("sharing rule: weights must be positive")
		}
	}
	if r.Policy == ShareEDF && r.Deadline == nil {
		return fmt.Errorf("sharing rule edf needs a Deadline function")
	}
	return nil
}

func (r *ShareRule) weight(k int) float64 {
	if r.Weights == nil {
		return 1
	}
	return r.Weights[k]
}

func (r *ShareRule) kindOf(topic string) int {
	k := r.Kind(topic)
	if k < 0 || k >= r.Kinds {
		return r.Kinds - 1
	}
	return k
}

// shareKey is what a rule reads of a queued RPC: the kind of its scoped messages (the lowest),
// their earliest deadline, and their wire bytes, the credit it takes under a byte window. kind
// -1 marks an RPC with no scoped message.
type shareKey struct {
	kind     int
	deadline time.Time // zero: none
	size     int
}

func (k shareKey) scoped() bool { return k.kind >= 0 }

// shareKeyOf reads the key of an RPC as a queue takes it in. scoped says which messages the
// window counts. Called under the queue's lock.
func (h *hoseWindow) shareKeyOf(rpc *RPC, scoped func(*pb.Message) bool) shareKey {
	key := shareKey{kind: -1}
	for _, m := range rpc.Publish {
		if !scoped(m) {
			continue
		}
		k := 0
		if r := h.cfg.Share; r != nil {
			k = r.kindOf(m.GetTopic())
			// Read under every rule that has deadlines, so that each counts its late pops.
			if r.Deadline != nil {
				if d, ok := r.Deadline(m); ok && (key.deadline.IsZero() || d.Before(key.deadline)) {
					key.deadline = d
				}
			}
		}
		if key.kind < 0 || k < key.kind {
			key.kind = k
		}
		key.size += proto.Size(m)
	}
	return key
}

// late reports whether the key's deadline has passed (no deadline counts as passed).
func (k shareKey) late(now time.Time) bool {
	return k.deadline.IsZero() || !now.Before(k.deadline)
}

// shareBefore reports whether a goes ahead of b under policy at now; false on a tie, so the
// earlier arrival keeps its place. ShareFair is decided elsewhere (by the kinds' service).
func shareBefore(policy SharePolicy, a, b shareKey, now time.Time) bool {
	switch policy {
	case ShareStrict:
		return a.kind < b.kind
	case ShareEDF:
		al, bl := a.late(now), b.late(now)
		if al != bl {
			return !al
		}
		if al {
			return false // both past: arrival order
		}
		return a.deadline.Before(b.deadline)
	}
	return false
}

// fairState is ShareFair's service per kind: bytes served over the kind's weight, and the level
// of the kind served last, where a kind back from idle rejoins.
type fairState struct {
	served [shareMaxKinds]float64
	level  float64
}

// pick chooses among the kinds that have something to send (present), the one served least for
// its weight; ties go to the lower kind. A present kind below the level rejoins at it.
func (f *fairState) pick(present [shareMaxKinds]bool, kinds int) int {
	best := -1
	for k := 0; k < kinds; k++ {
		if !present[k] {
			continue
		}
		if f.served[k] < f.level {
			f.served[k] = f.level
		}
		if best < 0 || f.served[k] < f.served[best] {
			best = k
		}
	}
	return best
}

func (f *fairState) charge(k int, bytes int, weight float64) {
	f.level = f.served[k]
	f.served[k] += float64(bytes) / weight
}

// shareStats are a node's counters of its rule's decisions (ShareStats).
type shareStats struct {
	// popLate counts the pops with a deadline (ShareRule.Deadline) sent after it.
	pops, popBytes, popLate [shareMaxKinds]atomic.Int64
	// popContested counts the pops where more than one kind was among the candidates;
	// popOvertook those where the rule chose other than the pick without it: the first scoped RPC
	// in queue order, or under HAVE dispatch rarest-first's pick.
	popContested, popOvertook atomic.Int64
	// Under the window's lock: grants by kind and their wait; the grants where more than one
	// kind was waiting, and where the rule granted other than the longest-waiting writer; the
	// time more than one kind had a writer waiting at once.
	grants                        [shareMaxKinds]int64
	grantWait                     [shareMaxKinds]time.Duration
	grantContested, grantOvertook int64
	bothWaiting                   time.Duration
	bothSince                     time.Time
	waitingKinds                  [shareMaxKinds]int
}

// ShareStat is one node's sharing-rule counters.
type ShareStat struct {
	Policy                        string
	Kinds                         int
	Pops, PopBytes, PopLate       []int64
	PopContested, PopOvertook     int64
	Grants                        []int64
	GrantWait                     []time.Duration
	GrantContested, GrantOvertook int64
	BothWaiting                   time.Duration
}

// ShareStats reads the node's sharing-rule counters; ok is false without a window or a rule.
func (p *PubSub) ShareStats() (ShareStat, bool) {
	h := p.hose
	if h == nil || h.cfg.Share == nil {
		return ShareStat{}, false
	}
	r := h.cfg.Share
	s := ShareStat{Policy: r.Policy.String(), Kinds: r.Kinds}
	st := &h.share
	for k := 0; k < r.Kinds; k++ {
		s.Pops = append(s.Pops, st.pops[k].Load())
		s.PopBytes = append(s.PopBytes, st.popBytes[k].Load())
		s.PopLate = append(s.PopLate, st.popLate[k].Load())
	}
	s.PopContested, s.PopOvertook = st.popContested.Load(), st.popOvertook.Load()
	h.mu.Lock()
	defer h.mu.Unlock()
	for k := 0; k < r.Kinds; k++ {
		s.Grants = append(s.Grants, st.grants[k])
		s.GrantWait = append(s.GrantWait, st.grantWait[k])
	}
	s.GrantContested, s.GrantOvertook = st.grantContested, st.grantOvertook
	s.BothWaiting = st.bothWaiting
	if !st.bothSince.IsZero() {
		s.BothWaiting += time.Since(st.bothSince)
	}
	return s, true
}

// noteWaitingLocked counts a waiter in (d = 1) or out (d = -1) of kind k's line and keeps the
// time more than one kind waits. Under h.mu.
func (h *hoseWindow) noteWaitingLocked(k, d int) {
	if h.cfg.Share == nil || k < 0 {
		return
	}
	st := &h.share
	before := st.kindsWaitingLocked(h.cfg.Share.Kinds)
	st.waitingKinds[k] += d
	after := st.kindsWaitingLocked(h.cfg.Share.Kinds)
	switch {
	case before < 2 && after >= 2:
		st.bothSince = time.Now()
	case before >= 2 && after < 2:
		st.bothWaiting += time.Since(st.bothSince)
		st.bothSince = time.Time{}
	}
}

func (st *shareStats) kindsWaitingLocked(kinds int) int {
	n := 0
	for k := 0; k < kinds; k++ {
		if st.waitingKinds[k] > 0 {
			n++
		}
	}
	return n
}

// pickWaiterLocked is the index of the waiter a freed credit goes to under the rule. Under h.mu.
func (h *hoseWindow) pickWaiterLocked() int {
	r := h.cfg.Share
	if r == nil {
		// The frame classes (WithFrameClassGrants): the lowest class, first come within it.
		best := 0
		for i := 1; i < len(h.waiters); i++ {
			if h.waiters[i].cls < h.waiters[best].cls {
				best = i
			}
		}
		return best
	}
	switch r.Policy {
	case ShareFair:
		var present [shareMaxKinds]bool
		for _, w := range h.waiters {
			if w.key.scoped() {
				present[w.key.kind] = true
			}
		}
		k := h.fair.pick(present, r.Kinds)
		for i, w := range h.waiters {
			if w.key.kind == k {
				return i
			}
		}
		return 0
	case ShareStrict, ShareEDF:
		now := time.Now()
		best := 0
		for i := 1; i < len(h.waiters); i++ {
			if shareBefore(r.Policy, h.waiters[i].key, h.waiters[best].key, now) {
				best = i
			}
		}
		return best
	}
	return 0
}

// noteGrantLocked records a grant to waiter i under the rule, before it leaves the line.
func (h *hoseWindow) noteGrantLocked(i int) {
	r := h.cfg.Share
	if r == nil {
		return
	}
	w := h.waiters[i]
	st := &h.share
	if w.key.scoped() {
		st.grants[w.key.kind]++
		st.grantWait[w.key.kind] += time.Since(w.since)
		if r.Policy == ShareFair {
			h.fair.charge(w.key.kind, w.key.size, r.weight(w.key.kind))
		}
	}
	if st.kindsWaitingLocked(r.Kinds) >= 2 {
		st.grantContested++
	}
	if i != 0 {
		st.grantOvertook++
	}
}

// --- The pop, per peer ---

// sharePickLocked chooses the RPC the writer sends next under the rule: when the normal lane's
// head (lowest rank, first in it) carries a scoped message, the best scoped RPC ahead of the next
// control-only RPC of that rank; ok false otherwise (the head goes as before). Under queueMu.
func (q *rpcQueue) sharePickLocked() (idx int, key shareKey, ok bool) {
	n := q.queue.normal
	if len(n) == 0 {
		return 0, shareKey{}, false
	}
	head := 0
	for i := 1; i < len(n); i++ {
		if n[i].rank < n[head].rank {
			head = i
		}
	}
	if !n[head].key.scoped() {
		return 0, shareKey{}, false
	}
	r := q.hose.cfg.Share
	if r == nil || r.Policy == ShareFIFO {
		return head, n[head].key, true
	}
	rank := n[head].rank
	var present [shareMaxKinds]bool
	first := [shareMaxKinds]int{-1, -1, -1, -1}
	best := head
	now := time.Now()
	for i := head; i < len(n); i++ {
		e := n[i]
		if e.rank != rank {
			continue
		}
		if len(e.rpc.Publish) == 0 {
			break // control keeps its place: nothing behind it may overtake it
		}
		if !e.key.scoped() {
			continue
		}
		present[e.key.kind] = true
		if first[e.key.kind] < 0 {
			first[e.key.kind] = i
		}
		if r.Policy != ShareFair && shareBefore(r.Policy, e.key, n[best].key, now) {
			best = i
		}
	}
	if r.Policy == ShareFair {
		if k := q.fair.pick(present, r.Kinds); k >= 0 {
			best = first[k]
		}
	}
	return best, n[best].key, true
}

// shareHavePickLocked is the pop's choice under HAVE dispatch with a sharing rule, among the data
// RPCs ahead of the next control-only RPC: the rule keeps the ones it ranks first (strict: the
// lowest kind; EDF: the earliest deadline not yet passed, or every scoped one when all have
// passed; fair: the kind its service picks), and rarest-first picks among those, FIFO within a
// tie, or the first kept one when no holder count is known. base is the pick without the rule
// (rarest-first over every candidate, else the head by rank), what ShareFIFO pops; contested
// says whether more than one kind was among the candidates. ok false when the head is
// control-only. Under queueMu.
func (q *rpcQueue) shareHavePickLocked() (idx int, key shareKey, base int, contested bool, ok bool) {
	n := q.queue.normal
	if len(n) == 0 {
		return 0, shareKey{}, 0, false, false
	}
	base = 0
	for i := 1; i < len(n); i++ {
		if n[i].rank < n[base].rank {
			base = i
		}
	}
	if len(n[0].rpc.Publish) == 0 {
		return 0, shareKey{}, 0, false, false // control at the front goes as before
	}
	if i := q.have.rarestIndex(n); i > 0 {
		base = i
	}
	var present [shareMaxKinds]bool
	kinds := 0
	for i := range n {
		if len(n[i].rpc.Publish) == 0 {
			break
		}
		if k := n[i].key; k.scoped() && !present[k.kind] {
			present[k.kind] = true
			kinds++
		}
	}
	contested = kinds >= 2
	r := q.hose.cfg.Share
	if r.Policy == ShareFIFO || kinds == 0 || !n[base].key.scoped() {
		// An unscoped pick (a whole message at the head, nothing rarer behind it) goes as it would.
		return base, n[base].key, base, contested, true
	}
	now := time.Now()
	var keep func(k shareKey) bool
	switch r.Policy {
	case ShareStrict:
		lo := 0
		for !present[lo] {
			lo++
		}
		keep = func(k shareKey) bool { return k.scoped() && k.kind == lo }
	case ShareFair:
		f := q.fair.pick(present, r.Kinds)
		keep = func(k shareKey) bool { return k.scoped() && k.kind == f }
	case ShareEDF:
		var first time.Time
		for i := range n {
			if len(n[i].rpc.Publish) == 0 {
				break
			}
			if k := n[i].key; k.scoped() && !k.late(now) && (first.IsZero() || k.deadline.Before(first)) {
				first = k.deadline
			}
		}
		if first.IsZero() {
			keep = func(k shareKey) bool { return k.scoped() } // every one late: rarest-first among them
		} else {
			keep = func(k shareKey) bool { return k.scoped() && !k.late(now) && k.deadline.Equal(first) }
		}
	}
	if keep(n[base].key) {
		// The pick without the rule is among the rule's first: rarest over all is rarest among them.
		return base, n[base].key, base, contested, true
	}
	idx = q.have.rarestAmong(n, func(i int) bool { return keep(n[i].key) })
	if idx < 0 {
		for i := range n {
			if len(n[i].rpc.Publish) == 0 {
				break
			}
			if keep(n[i].key) {
				idx = i
				break
			}
		}
	}
	if idx < 0 {
		return base, n[base].key, base, contested, true // nothing kept (cannot happen: a kind is present)
	}
	return idx, n[idx].key, base, contested, true
}

// shareHavePop is a choice shareHavePickLocked made, counted once the dispatch has run.
type shareHavePop struct {
	key       shareKey
	idx, base int
	contested bool
}

// noteShareHavePopLocked counts a choice under HAVE dispatch with what the dispatch left of it
// (out): the frames it still sends, at their bytes. A choice the dispatch dropped whole (the peer
// announced the frame, or is projected to complete its group) sent nothing and is not a pop.
// Under queueMu.
func (q *rpcQueue) noteShareHavePopLocked(c *shareHavePop, out *RPC) {
	if out == nil || !c.key.scoped() {
		return
	}
	key := c.key
	key.size = 0
	for _, m := range out.Publish {
		if _, _, ok := q.have.index(m); ok {
			key.size += proto.Size(m)
		}
	}
	if key.size == 0 {
		return
	}
	q.noteSharePopLocked(key, c.idx, c.base, c.contested)
}

// noteSharePopLocked counts a pop the rule chose: idx among the candidates, head the pick without
// the rule (the first scoped RPC in queue order; under HAVE dispatch, rarest-first's). Under
// queueMu.
func (q *rpcQueue) noteSharePopLocked(key shareKey, idx, head int, contested bool) {
	r := q.hose.cfg.Share
	if r == nil || !key.scoped() {
		return
	}
	st := &q.hose.share
	st.pops[key.kind].Add(1)
	st.popBytes[key.kind].Add(int64(key.size))
	if !key.deadline.IsZero() && key.late(time.Now()) {
		st.popLate[key.kind].Add(1) // a pop with a deadline, sent after it (under any rule)
	}
	if contested {
		st.popContested.Add(1)
	}
	if idx != head {
		st.popOvertook.Add(1)
	}
	if r.Policy == ShareFair {
		q.fair.charge(key.kind, key.size, r.weight(key.kind))
	}
}

// shareContestedLocked reports whether more than one kind is among the candidates sharePickLocked
// chose from, and the first scoped candidate's index. Under queueMu.
func (q *rpcQueue) shareContestedLocked() (contested bool, head int) {
	n := q.queue.normal
	head = -1
	seen := -1
	minRank := math.MaxInt
	for _, e := range n {
		if e.rank < minRank {
			minRank = e.rank
		}
	}
	for i, e := range n {
		if e.rank != minRank {
			continue
		}
		if len(e.rpc.Publish) == 0 {
			break
		}
		if !e.key.scoped() {
			continue
		}
		if head < 0 {
			head = i
		}
		if seen < 0 {
			seen = e.key.kind
		} else if e.key.kind != seen {
			contested = true
		}
	}
	return contested, head
}
