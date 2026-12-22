package pubsub

import (
	"fmt"
	"sync/atomic"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// GroupHeaderMode says how a group's header travels when it is a message of its own, apart
// from the group's chunks (the signed aggregate header of "Fast leanVM Proof Broadcast", which
// that draft sends inside the first chunk a node sends to each peer).
type GroupHeaderMode int

const (
	// GroupHeaderLink: a node sends a header to a peer only right before a chunk of the group
	// it sends there, and only when the peer is not known to hold the header. The header's topic
	// forwards, caches and announces nothing.
	GroupHeaderLink GroupHeaderMode = iota + 1
	// GroupHeaderMesh: a node also forwards a header at its first copy to its mesh on the
	// header's topic, as gossipsub forwards any message. The link rule still covers a peer the
	// node sends a chunk to without having sent it the header.
	GroupHeaderMesh
)

// GroupHeaderStats counts a node's header sends: forwarded on the header's topic (the mesh
// mode), sent ahead of a chunk, left out because the peer was known to hold the header, and
// chunks sent with no header held to send ahead of them (none, as a chunk is held until its
// header arrives). Held counts the chunks so held.
type GroupHeaderStats struct {
	Forwarded, AheadOfChunk, Known, Missing, Held atomic.Int64
}

type groupHeaders struct {
	mode     GroupHeaderMode
	isHeader func(topic string) bool
	headerOf func(mid string) (string, bool)
	stats    *GroupHeaderStats
	// msgs is every header the node holds, by id, to send ahead of a chunk.
	msgs map[string]*Message
	// known is, per peer, the headers it is known to hold: sent to it, or it sent the node the
	// header or a chunk of the group.
	known map[peer.ID]map[string]struct{}
	// pending is, per header id, the chunks that arrived before it: not forwarded, cached or
	// announced until it arrives.
	pending map[string][]*Message
}

// WithGroupHeaders sends each group's header as a message of its own, on the urgent lane, so
// that it goes ahead of every frame queued for the peer. isHeader names the headers' topics;
// headerOf names the header of the group a chunk's message id belongs to. A peer is known to
// hold a header once the node sent it there, once the peer sent the node the header or a chunk
// of the group, and once the peer announced a frame of the group (with WithHaveBitmaps): the
// rules of that draft's Header section, with the node's own send in place of the piece's. A
// chunk that reaches the router before its header (the two pass validation apart) is held until
// the header arrives: a node forwards, caches and announces no chunk whose header it lacks, as
// the bindings' P2 holds a chunk until its header is validated. Delivery to the application is
// not held. The node keeps every header it holds for the life of the router. stats may be nil.
func WithGroupHeaders(mode GroupHeaderMode, isHeader func(topic string) bool, headerOf func(mid string) (string, bool), stats *GroupHeaderStats) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("group headers require a gossipsub router")
		}
		if (mode != GroupHeaderLink && mode != GroupHeaderMesh) || isHeader == nil || headerOf == nil {
			return fmt.Errorf("group headers need a mode, the headers' topics and a chunk's header")
		}
		if stats == nil {
			stats = new(GroupHeaderStats)
		}
		gs.groupHeaders = &groupHeaders{mode: mode, isHeader: isHeader, headerOf: headerOf, stats: stats,
			msgs: make(map[string]*Message), known: make(map[peer.ID]map[string]struct{}),
			pending: make(map[string][]*Message)}
		return nil
	}
}

func (h *groupHeaders) markKnown(p peer.ID, hid string) {
	m := h.known[p]
	if m == nil {
		m = make(map[string]struct{})
		h.known[p] = m
	}
	m[hid] = struct{}{}
}

// isKnown says whether p is known to hold the header hid. chunkMid, when set, is a chunk of the
// group: a peer that announced a frame of it held the header to verify that frame.
func (h *groupHeaders) isKnown(gs *GossipSubRouter, p peer.ID, hid, chunkMid string) bool {
	if _, ok := h.known[p][hid]; ok {
		return true
	}
	if chunkMid == "" || gs.have == nil || gs.have.index == nil {
		return false
	}
	root, _, ok := gs.have.index(chunkMid)
	if !ok {
		return false
	}
	if pe := gs.have.peers[p]; pe != nil && pe[root] != nil {
		var u haveBits
		u.Or(pe[root].bits.b)
		return u.Count() > 0
	}
	return false
}

// arrive records a message the router is about to forward, a received one or the node's own:
// a header is kept to send ahead of its chunks, and the peer that sent the node a header or a
// chunk holds that header. It reports whether the message must not be forwarded, cached or
// announced now: a header under GroupHeaderLink, and a chunk whose header the node lacks, which
// goes through the router again once the header arrives.
func (h *groupHeaders) arrive(gs *GossipSubRouter, msg *Message) bool {
	mid := gs.p.idGen.ID(msg)
	from := msg.ReceivedFrom
	self := from == gs.p.host.ID()
	if h.isHeader(msg.GetTopic()) {
		if _, ok := h.msgs[mid]; !ok {
			h.msgs[mid] = msg
		}
		if !self {
			h.markKnown(from, mid)
		}
		if held := h.pending[mid]; len(held) > 0 {
			// After this header's own forward: on the event loop, once this event ends.
			delete(h.pending, mid)
			go func() {
				select {
				case gs.p.eval <- func() {
					for _, m := range held {
						gs.Publish(m)
					}
				}:
				case <-gs.p.ctx.Done():
				}
			}()
		}
		return h.mode == GroupHeaderLink
	}
	hid, ok := h.headerOf(mid)
	if !ok {
		return false
	}
	if !self {
		h.markKnown(from, hid)
	}
	if _, held := h.msgs[hid]; !held {
		h.pending[hid] = append(h.pending[hid], msg)
		h.stats.Held.Add(1)
		return true
	}
	return false
}

// lead takes the headers out of an RPC to p and sends each on the urgent lane, ahead of every
// frame queued for p: a header the RPC carries (the mesh forward), unless p is known to hold
// it, and, ahead of each chunk the RPC carries, the chunk's header if p is not known to hold
// it. A header sent is recorded as held by p whether or not its queue admitted it, as the
// draft records it. lead returns the RPC left to send, a copy when it took something out (the
// same RPC goes to every peer of a publish), or nil when nothing is left.
func (h *groupHeaders) lead(gs *GossipSubRouter, p peer.ID, q *rpcQueue, out *RPC) *RPC {
	if len(out.Publish) == 0 {
		return out
	}
	var keep []*pb.Message
	changed := false
	for i, m := range out.Publish {
		mid := gs.p.idGen.RawID(m)
		if h.isHeader(m.GetTopic()) {
			if !changed {
				keep, changed = append([]*pb.Message(nil), out.Publish[:i]...), true
			}
			if h.isKnown(gs, p, mid, "") {
				h.stats.Known.Add(1)
				continue
			}
			h.markKnown(p, mid)
			gs.doSendRPC(rpcWithMessages(m), p, q, true)
			h.stats.Forwarded.Add(1)
			continue
		}
		if hid, ok := h.headerOf(mid); ok {
			switch hm := h.msgs[hid]; {
			case h.isKnown(gs, p, hid, mid):
			case hm == nil:
				h.stats.Missing.Add(1)
			default:
				h.markKnown(p, hid)
				gs.doSendRPC(rpcWithMessages(hm.Message), p, q, true)
				h.stats.AheadOfChunk.Add(1)
			}
		}
		if changed {
			keep = append(keep, m)
		}
	}
	if !changed {
		return out
	}
	if len(keep) == 0 && out.Control == nil && len(out.Subscriptions) == 0 {
		return nil
	}
	cp := shallowRPCCopy(out)
	cp.Publish = keep
	return cp
}
