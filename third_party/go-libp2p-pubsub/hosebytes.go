package pubsub

import (
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// --- The window in bytes (protocol-v2 §4.11; X3 recommended, experimental) ---
//
// With HoseConfig.ByteUnit set, the hose window counts bytes, not frames. Its capacity is the frame
// window's limit times ByteUnit: the draft's W_BYTES = W × CHUNK_BYTES, ByteUnit being the frame
// size the window was sized with, so a cell of one frame size keeps its capacity. A frame takes its
// data bytes in room. Four things change besides the unit:
//   - the writer chooses its entry before it takes room, since the room depends on the chunk;
//   - a control-only entry takes no room;
//   - an empty window admits one chunk of any size, so a chunk larger than the window is not stuck;
//   - the writers wait in one line, first come first served, and a writer keeps its place while it
//     waits, choosing its entry again at each wake (acquire_room, leave_line).
// Only frames with a group index take room: a holding releases them, as in the frame window.
//
// The room is the chunk's data bytes, the basis the harness sizes W with, so the capacity and the
// charges share one metric. The draft counts bytes on the wire; the framing (field tags, the topic,
// the author fields where set) is not counted here, a departure stated on the harness's lines.

// hoseLineWaiter is one peer writer's place in the byte window's line.
type hoseLineWaiter struct {
	wake  chan struct{} // buffered: a wake is never lost, and a stale one costs one retry
	since time.Time     // when it joined the line
}

func newHoseLineWaiter() *hoseLineWaiter { return &hoseLineWaiter{wake: make(chan struct{}, 1)} }

func (w *hoseLineWaiter) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// byteMode reports whether the window counts bytes.
func (h *hoseWindow) byteMode() bool { return h.cfg.ByteUnit > 0 }

// capacityLocked is W_BYTES: the window's limit in frames times the byte unit. Under mu.
func (h *hoseWindow) capacityLocked() int { return h.limit() * h.cfg.ByteUnit }

// frameRoom is the room a frame takes: its data bytes (the draft's wire_size less the framing).
func frameRoom(m *pb.Message) int { return len(m.GetData()) }

// tryRoom is acquire_room: true when w's writer may send need bytes now, false when it waits in the
// line, where it keeps its place across calls. Any goroutine; takes mu.
func (h *hoseWindow) tryRoom(w *hoseLineWaiter, need int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	capB := h.capacityLocked()
	fits := h.cfg.Passive || h.inflight+need <= capB || h.inflight == 0 // an empty window takes one chunk
	if fits && (len(h.line) == 0 || h.line[0] == w) {
		if len(h.line) > 0 {
			h.waitTime += time.Since(w.since)
			h.line[0] = nil
			h.line = h.line[1:]
		}
		if h.inflight == 0 && need > capB {
			h.oversized++
		}
		h.inflight += need
		h.acquires++
		if h.inflight > h.peakInflight {
			h.peakInflight = h.inflight
		}
		if len(h.line) > 0 && h.inflight < capB {
			h.line[0].signal() // room remains: the next in line tries too
		}
		return true
	}
	for _, x := range h.line {
		if x == w {
			return false // a writer keeps its place while it waits
		}
	}
	w.since = time.Now()
	h.line = append(h.line, w)
	h.gateOn++
	return false
}

// leaveLine is leave_line: w's writer has nothing to send now. Takes mu.
func (h *hoseWindow) leaveLine(w *hoseLineWaiter) {
	if w == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, x := range h.line {
		if x == w {
			h.line = append(h.line[:i], h.line[i+1:]...)
			if len(h.line) > 0 && h.inflight < h.capacityLocked() {
				h.line[0].signal()
			}
			return
		}
	}
}

// wakeLineLocked is free_room's wake: the first writer in line tries again; with nobody waiting
// and room free, the offer pump's kick. Under mu.
func (h *hoseWindow) wakeLineLocked() {
	if len(h.line) > 0 {
		h.line[0].signal()
		return
	}
	if h.onFree != nil && (h.cfg.Passive || h.inflight < h.capacityLocked()) {
		h.onFree()
	}
}

// returnRoom gives back n bytes taken for frames that did not leave, or for a second copy still in
// flight to the same peer. Takes mu.
func (h *hoseWindow) returnRoom(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inflight -= n
	h.wakeLineLocked()
}

// addRoom counts n bytes more in flight than the pop took (frames the dispatch added). Takes mu.
func (h *hoseWindow) addRoom(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inflight += n
	if h.inflight > h.peakInflight {
		h.peakInflight = h.inflight
	}
}

// noteControl counts a control-only entry sent while the frame window would have held it back
// for a chunk's slot: writers wait, or the window is full. Takes mu.
func (h *hoseWindow) noteControl() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.line) > 0 || h.inflight >= h.capacityLocked() {
		h.controlNoRoom++
	}
}

// --- The writer's side, under the queue's mutex ---

// roomOfLocked is the room rpc's frames take: the bytes of each frame with a group index. Under
// queueMu.
func (q *rpcQueue) roomOfLocked(rpc *RPC) int {
	need := 0
	for _, m := range rpc.Publish {
		if _, _, ok := q.have.index(m); ok {
			need += frameRoom(m)
		}
	}
	return need
}

// chooseLocked is the normal-lane entry the writer sends next (§4.12's choose, choose.go): a
// control-only entry at the head goes at once, since it takes no room; then the own chunks and the
// answers when those options are on, the rarest frame ahead of the first control-only entry, else
// the entry Pop would take. Under queueMu, with the normal lane non-empty.
func (q *rpcQueue) chooseLocked() int {
	n := q.queue.normal
	if len(n[0].rpc.Publish) == 0 {
		return 0
	}
	if q.have != nil {
		if i := q.have.chooseIndex(n, &q.ownPicks, &q.answerPicks); i >= 0 {
			return i
		}
	}
	return q.queue.nextNormal()
}

// nextNormal is the normal-lane index Pop takes: the lowest rank, first come within it.
func (q *priorityQueue) nextNormal() int {
	best := 0
	for i := 1; i < len(q.normal); i++ {
		if q.normal[i].rank < q.normal[best].rank {
			best = i
		}
	}
	return best
}

// hoseLeaveLineLocked takes the writer out of the byte window's line. Under queueMu.
func (q *rpcQueue) hoseLeaveLineLocked() {
	if q.hose != nil && q.hoseLine != nil {
		q.hose.leaveLine(q.hoseLine)
	}
}

// hoseAfterPopLineLocked accounts a pop that took held bytes: each frame that leaves keeps its
// room in flight until a holding, its timeout or close releases it (track_in_flight); the room of a
// frame that did not leave, and of a second copy to the peer while one is in flight, goes back at
// once. Under queueMu.
func (q *rpcQueue) hoseAfterPopLineLocked(out *RPC, held int) {
	tracked := 0
	var frames []*pb.Message
	if out != nil && q.have != nil {
		for _, m := range out.Publish {
			if _, _, ok := q.have.index(m); ok {
				frames = append(frames, m)
			}
		}
	}
	if len(frames) > 0 {
		if q.hoseSent == nil {
			q.hoseSent = &hoseSent{at: make(map[string]map[uint32]sentFrame)}
		}
		now := time.Now()
		q.hose.mu.Lock()
		bound := len(q.hose.line) > 0
		q.hose.mu.Unlock()
		for _, m := range frames {
			root, idx, _ := q.have.index(m)
			byIdx := q.hoseSent.at[root]
			if byIdx == nil {
				byIdx = make(map[uint32]sentFrame)
				q.hoseSent.at[root] = byIdx
			}
			if e, dup := byIdx[idx]; dup && !e.expired {
				q.hose.mu.Lock()
				q.hose.dupRoomBack++ // one holding covers both copies: the room goes back below
				q.hose.mu.Unlock()
				continue
			}
			room := frameRoom(m)
			byIdx[idx] = sentFrame{at: now, ans: out.solicited, wrote: q.hose.written.Load(), bound: bound, cost: room}
			tracked += room
			q.hoseToPeer++
			time.AfterFunc(q.hose.cfg.Timeout, func() { q.hoseExpire(root, idx, now) })
		}
	}
	switch d := held - tracked; {
	case d > 0:
		q.hose.returnRoom(d)
	case d < 0:
		q.hose.addRoom(-d)
	}
}
