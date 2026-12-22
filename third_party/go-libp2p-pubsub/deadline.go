package pubsub

import (
	"sync"
	"sync/atomic"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// --- The deadline drop: messages worthless past a deadline ---
//
// Some messages lose their worth at a deadline: a vote or an aggregate of a slot, under a
// consensus design that counts them only within the slot. Gossipsub keeps forwarding, announcing
// and answering them until its caches age them out, so a slot's leftovers compete with the next
// slot's messages for the same uplinks. ExpireMessages makes a node treat the given ids as gone
// from that moment on: it no longer accepts, delivers, forwards, announces, asks for or answers
// them, it voids its IWANT promises for them, and it drops what of them is still queued to its
// peers. Frames already written are on the wire and still arrive; their receiver refuses them.
//
// The deadline is the caller's: which messages, and when, depends on the consensus design, so the
// caller names the ids at the moment they expire. Nothing changes until the first call.

// Counters over every node, read by the driver as differences.
var (
	// ExpiredQueuedFrames and ExpiredQueuedIDs: dropped at expiry from the outbound queues and the
	// answers owed (frames), and from the queued and pending IHAVEs and IWANTs (ids).
	ExpiredQueuedFrames, ExpiredQueuedIDs atomic.Int64
	// ExpiredWriterFrames and ExpiredWriterIDs: dropped by the writer after expiry, i.e. what still
	// reached a queue after it. Expected to stay at zero; the writer's filter is the backstop.
	ExpiredWriterFrames, ExpiredWriterIDs atomic.Int64
	// ExpiredRefused and ExpiredRefusedBytes: frames refused on arrival after expiry, and their
	// data bytes. ExpiredInValidation: frames that arrived before expiry and were dropped at the
	// end of their validation, after it.
	ExpiredRefused, ExpiredRefusedBytes, ExpiredInValidation atomic.Int64
	// ExpiredCached: message-cache entries removed. ExpiredPromises: IWANT promises voided.
	ExpiredCached, ExpiredPromises atomic.Int64
)

// expirySet is a node's expired ids. on stays false until the first expiry, so the paths that
// read it cost one atomic load until then. ids is written from the event loop and read by the
// writers too.
type expirySet struct {
	on  atomic.Bool
	mu  sync.RWMutex
	ids map[string]struct{}
}

func (e *expirySet) has(id string) bool {
	if !e.on.Load() {
		return false
	}
	e.mu.RLock()
	_, ok := e.ids[id]
	e.mu.RUnlock()
	return ok
}

// MessageID is the id this node gives m.
func (p *PubSub) MessageID(m *pb.Message) string {
	return p.idGen.RawID(m)
}

// ExpireMessages puts ids past their deadline at this node, in its event loop, and returns once
// that is done.
func (p *PubSub) ExpireMessages(ids []string) error {
	done := make(chan struct{})
	select {
	case p.eval <- func() { p.expireIDs(ids); close(done) }:
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

// expiredMsg reports whether a received message is past its deadline here. Event loop.
func (p *PubSub) expiredMsg(msg *Message) bool {
	return p.expiry.on.Load() && p.expiry.has(p.idGen.ID(msg))
}

// expireIDs is ExpireMessages's work. Event loop.
func (p *PubSub) expireIDs(ids []string) {
	set := make(map[string]struct{}, len(ids))
	p.expiry.mu.Lock()
	if p.expiry.ids == nil {
		p.expiry.ids = make(map[string]struct{}, len(ids))
	}
	for _, id := range ids {
		p.expiry.ids[id] = struct{}{}
		set[id] = struct{}{}
	}
	p.expiry.mu.Unlock()
	p.expiry.on.Store(true)
	// Seen: an IHAVE of one is no longer answered with an IWANT, and no pull path asks for it.
	for id := range set {
		p.markSeen(id)
	}
	if r, ok := p.rt.(interface{ expireIDs(map[string]struct{}) }); ok {
		r.expireIDs(set)
	}
	// The queues. A frame's id is computed once per message here, however many queues hold it.
	memo := make(map[*pb.Message]bool)
	ofMsg := func(m *pb.Message) bool {
		x, ok := memo[m]
		if !ok {
			_, x = set[p.idGen.RawID(m)]
			memo[m] = x
		}
		return x
	}
	ofID := func(id string) bool {
		_, ok := set[id]
		return ok
	}
	for _, q := range p.peers {
		frames, nids := 0, 0
		q.discardGroup("", func(m *pb.Message) bool {
			x := ofMsg(m)
			if x {
				frames++
			}
			return x
		}, func(id string) bool {
			x := ofID(id)
			if x {
				nids++
			}
			return x
		})
		ExpiredQueuedFrames.Add(int64(frames))
		ExpiredQueuedIDs.Add(int64(nids))
	}
}

// expireWrite is the writer's backstop: rpc less the frames and ids past their deadline, nil when
// nothing is left. Writer goroutine.
func (p *PubSub) expireWrite(rpc *RPC) *RPC {
	out, frames, nids := filterRPC(rpc, func(m *pb.Message) bool { return p.expiry.has(p.idGen.RawID(m)) }, p.expiry.has)
	if frames+nids > 0 {
		ExpiredWriterFrames.Add(int64(frames))
		ExpiredWriterIDs.Add(int64(nids))
	}
	return out
}

// expireIDs drops the router's state of the expired ids: the message cache (no IWANT answer and no
// IHAVE of them from here on), the IWANT promises, the pull state, the pending gossip and control,
// the paced gossip's jobs, and under v0.5's expiry their groups (D′, as the heartbeat would at the
// end of their holding time). Router goroutine.
func (gs *GossipSubRouter) expireIDs(set map[string]struct{}) {
	ExpiredCached.Add(int64(gs.mcache.expire(set)))
	if gs.gossipTracer != nil {
		ExpiredPromises.Add(int64(gs.gossipTracer.forget(set)))
	}
	for id := range set {
		delete(gs.iwantAsked, id)
		delete(gs.stockAsked, id)
		delete(gs.iwantPromised, id)
		delete(gs.iwantCount, id)
		delete(gs.pullOutstanding, id)
		delete(gs.nqgAsked, id)
		delete(gs.iwantBudget, id)
		delete(gs.deferred, id)
		gs.clearOffers(id)
	}
	keep := func(ids []string) ([]string, int) {
		out := ids[:0:0]
		for _, id := range ids {
			if _, ok := set[id]; !ok {
				out = append(out, id)
			}
		}
		return out, len(ids) - len(out)
	}
	dropped := 0
	for p, ihs := range gs.gossip {
		var kept []*pb.ControlIHave
		for _, ih := range ihs {
			ids, n := keep(ih.GetMessageIDs())
			dropped += n
			if len(ids) > 0 {
				kept = append(kept, &pb.ControlIHave{TopicID: ih.TopicID, MessageIDs: ids})
			}
		}
		gs.gossip[p] = kept
	}
	for _, ctl := range gs.control {
		var ihave []*pb.ControlIHave
		for _, ih := range ctl.GetIhave() {
			ids, n := keep(ih.GetMessageIDs())
			dropped += n
			if len(ids) > 0 {
				ihave = append(ihave, &pb.ControlIHave{TopicID: ih.TopicID, MessageIDs: ids})
			}
		}
		var iwant []*pb.ControlIWant
		for _, iw := range ctl.GetIwant() {
			ids, n := keep(iw.GetMessageIDs())
			dropped += n
			if len(ids) > 0 {
				iwant = append(iwant, &pb.ControlIWant{MessageIDs: ids})
			}
		}
		ctl.Ihave, ctl.Iwant = ihave, iwant
	}
	if gs.paced != nil {
		for i := range gs.paced.queue {
			var n int
			gs.paced.queue[i].mids, n = keep(gs.paced.queue[i].mids)
			dropped += n
		}
	}
	ExpiredQueuedIDs.Add(int64(dropped))
	if gs.v05Expiry() && gs.have != nil {
		roots := make(map[string]struct{})
		for id := range set {
			if root, _, ok := gs.groupIndex(id); ok {
				roots[root] = struct{}{}
			}
		}
		h := gs.have
		// One memo of the queued frames' ids for every group expired here: the votes are one
		// group each, thousands a slot, and each group's pass scans every peer's queue.
		memo := make(map[*pb.Message]string)
		for root := range roots {
			if gs.expired(root) {
				continue
			}
			if _, ok := h.mine[root]; ok {
				delete(h.mine, root)
				h.own.forget(root)
				if h.holders != nil {
					h.holders.forget(root)
				}
				if h.originPaced != nil {
					h.originPaced.forget(root)
				}
			}
			gs.expireGroupMemo(root, memo)
		}
	}
}

// expire removes the ids in set from the cache: no IWANT answer from it and no IHAVE of them.
// Returns how many messages it held.
func (mc *MessageCache) expire(set map[string]struct{}) int {
	n := 0
	for id := range set {
		if _, ok := mc.msgs[id]; ok {
			delete(mc.msgs, id)
			n++
		}
		delete(mc.peertx, id)
	}
	for i, entries := range mc.history {
		kept := entries[:0]
		for _, e := range entries {
			if _, ok := set[e.mid]; !ok {
				kept = append(kept, e)
			}
		}
		mc.history[i] = kept
	}
	return n
}

// forget voids the promises for the ids in set: their answers are no longer sent, so their absence
// breaks no promise. Returns how many it voided.
func (gt *gossipTracer) forget(set map[string]struct{}) int {
	gt.Lock()
	defer gt.Unlock()
	n := 0
	for id := range set {
		peers, ok := gt.promises[id]
		if !ok {
			continue
		}
		delete(gt.promises, id)
		for p := range peers {
			n++
			if pp := gt.peerPromises[p]; pp != nil {
				delete(pp, id)
				if len(pp) == 0 {
					delete(gt.peerPromises, p)
				}
			}
		}
	}
	return n
}
