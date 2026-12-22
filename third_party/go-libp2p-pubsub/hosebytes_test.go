package pubsub

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// The window in bytes, known answer 11's first part (protocol-v2 §4.11). The
// sizes are 1b's: a column cell of 2 183 data bytes and a payload segment of 12 031.
const (
	kaCellBytes    = 2183
	kaSegmentBytes = 12031
)

// testSizedMsg is a frame for (root, index) of size data bytes, as testIndex reads it (root, the
// index byte, '#', then padding).
func testSizedMsg(root string, index byte, size int) *pb.Message {
	data := append([]byte(root+string([]byte{index})+"#"), make([]byte, size-len(root)-2)...)
	return &pb.Message{Data: data}
}

// testSizedRPC is a data RPC carrying one frame of size data bytes for each index.
func testSizedRPC(t *testing.T, root string, index byte, size int, more ...byte) *RPC {
	t.Helper()
	rpc := &RPC{RPC: pb.RPC{Publish: []*pb.Message{testSizedMsg(root, index, size)}}}
	for _, i := range more {
		rpc.Publish = append(rpc.Publish, testSizedMsg(root, i, size))
	}
	rpc.size = size * len(rpc.Publish)
	return rpc
}

func testControlRPC() *RPC {
	topic := "t"
	return &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{"x"}}}}}}
}

// newTestByteHose is a static byte window of slots cells of kaCellBytes.
func newTestByteHose(slots float64, timeout time.Duration) *hoseWindow {
	cfg := HoseConfig{Target: 20 * time.Millisecond, Kp: 0.1, Init: slots, Min: slots, Max: slots, Timeout: timeout, ByteUnit: kaCellBytes}
	return &hoseWindow{cfg: cfg, w: cfg.Init, wLo: cfg.Init, wHi: cfg.Init}
}

func woken(w *hoseLineWaiter) bool {
	select {
	case <-w.wake:
		return true
	default:
		return false
	}
}

func (h *hoseWindow) testInflight() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.inflight, len(h.line)
}

func TestHoseByteWindow(t *testing.T) {
	capB := 10 * kaCellBytes // W_BYTES: ten cells
	t.Run("room is bytes, first come first served, a writer keeps its place", func(t *testing.T) {
		h := newTestByteHose(10, time.Second)
		seg1, cell, seg2, cell2 := newHoseLineWaiter(), newHoseLineWaiter(), newHoseLineWaiter(), newHoseLineWaiter()
		check := func(what string) {
			t.Helper()
			if overCapacity(h) {
				t.Fatalf("%s: bytes in flight over W_BYTES %d", what, capB)
			}
		}
		if !h.tryRoom(seg1, kaSegmentBytes) || !h.tryRoom(cell, kaCellBytes) {
			t.Fatal("a segment and a cell fit an empty window of ten cells")
		}
		check("segment and cell")
		if in, _ := h.testInflight(); in != kaSegmentBytes+kaCellBytes {
			t.Fatalf("in flight %d, want a segment's and a cell's bytes, %d", in, kaSegmentBytes+kaCellBytes)
		}
		if h.tryRoom(seg2, kaSegmentBytes) {
			t.Fatal("a second segment does not fit: 26 245 bytes over 21 830")
		}
		if h.tryRoom(cell2, kaCellBytes) {
			t.Fatal("a cell that fits must wait behind the segment at the head of the line")
		}
		if h.tryRoom(seg2, kaSegmentBytes) {
			t.Fatal("still no room for the segment")
		}
		if _, n := h.testInflight(); n != 2 {
			t.Fatalf("line of %d, want 2: a writer that tries again keeps its one place", n)
		}
		h.releaseN(kaSegmentBytes, 0, false, false) // the first segment's room comes back
		if !woken(seg2) || woken(cell2) {
			t.Fatal("a free wakes the head of the line, and only it")
		}
		if !h.tryRoom(seg2, kaSegmentBytes) {
			t.Fatal("the head fits once the segment's room is back")
		}
		check("second segment")
		if !woken(cell2) {
			t.Fatal("a grant that leaves room wakes the next in line")
		}
		if !h.tryRoom(cell2, kaCellBytes) {
			t.Fatal("the cell fits behind the second segment")
		}
		check("second cell")
		if in, n := h.testInflight(); in != kaSegmentBytes+2*kaCellBytes || n != 0 {
			t.Fatalf("in flight %d line %d, want %d and 0", in, n, kaSegmentBytes+2*kaCellBytes)
		}
	})
	t.Run("the invariant check fires on an overshoot (its positive control)", func(t *testing.T) {
		h := newTestByteHose(10, time.Second)
		h.tryRoom(newHoseLineWaiter(), capB)
		if overCapacity(h) {
			t.Fatal("a full window is not over its capacity")
		}
		h.addRoom(1) // forced: one byte past W_BYTES with a chunk already in flight
		if !overCapacity(h) {
			t.Fatal("the check must see one byte over W_BYTES")
		}
	})
	t.Run("an empty window takes one chunk of any size", func(t *testing.T) {
		h := newTestByteHose(10, time.Second)
		big, small := newHoseLineWaiter(), newHoseLineWaiter()
		if !h.tryRoom(big, 2*capB) {
			t.Fatal("a chunk twice the window must leave alone into an empty window")
		}
		if h.tryRoom(small, 1) {
			t.Fatal("positive control: with the oversized chunk in flight nothing else fits")
		}
		h.releaseN(2*capB, 0, false, false)
		if !woken(small) || !h.tryRoom(small, 1) {
			t.Fatal("the waiter goes once the oversized chunk's room is back")
		}
		s, _ := (&PubSub{hose: h}).HoseStats()
		if s.Oversized != 1 || s.PeakInflight != 2*capB || s.ByteUnit != kaCellBytes {
			t.Fatalf("oversized %d peak %d unit %d, want 1, %d and %d", s.Oversized, s.PeakInflight, s.ByteUnit, 2*capB, kaCellBytes)
		}
	})
	t.Run("leaving the line wakes the next", func(t *testing.T) {
		h := newTestByteHose(10, time.Second)
		a, b, c := newHoseLineWaiter(), newHoseLineWaiter(), newHoseLineWaiter()
		h.tryRoom(a, kaSegmentBytes)
		if h.tryRoom(b, kaSegmentBytes) || h.tryRoom(c, kaCellBytes) {
			t.Fatal("b does not fit and c waits behind it")
		}
		h.leaveLine(b)
		if !woken(c) || !h.tryRoom(c, kaCellBytes) {
			t.Fatal("with b gone, c is the head and fits")
		}
	})
	t.Run("free room reads in units of the frame it was sized with", func(t *testing.T) {
		h := newTestByteHose(10, time.Second)
		h.tryRoom(newHoseLineWaiter(), kaSegmentBytes)
		want := float64(capB-kaSegmentBytes) / kaCellBytes
		if got := h.free(); got != want {
			t.Fatalf("free %.3f, want %.3f cells", got, want)
		}
	})
}

// TestHoseByteWriter runs the byte window under the queue's writer (§4.11's next_to_send).
func TestHoseByteWriter(t *testing.T) {
	root := strings.Repeat("g", 32)
	newQueue := func(h *hoseWindow) *rpcQueue {
		q := newRpcQueue(64)
		q.enableHave(testQueueIndex, true, false)
		q.hose = h
		return q
	}
	pop := func(t *testing.T, q *rpcQueue, d time.Duration) (*RPC, error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), d)
		defer cancel()
		return q.Pop(ctx)
	}
	ack := func(q *rpcQueue, idx uint32) {
		q.queueMu.Lock()
		q.hoseAckedLocked(root, []uint32{idx}, time.Time{}, nil)
		q.queueMu.Unlock()
	}
	push := func(t *testing.T, q *rpcQueue, rpcs ...*RPC) {
		t.Helper()
		for _, r := range rpcs {
			if err := q.Push(r, false); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Run("control at the head of a full window leaves without waiting", func(t *testing.T) {
		for _, bytes := range []bool{true, false} {
			h := newTestByteHose(2, time.Second)
			if !bytes {
				h.cfg.ByteUnit = 0 // the frame window of two slots: the old code
			}
			q := newQueue(h)
			push(t, q, testSizedRPC(t, root, 0, kaCellBytes), testSizedRPC(t, root, 1, kaCellBytes), testControlRPC(),
				testSizedRPC(t, root, 2, kaCellBytes))
			for range 2 {
				if _, err := pop(t, q, time.Second); err != nil {
					t.Fatal(err)
				}
			}
			out, err := pop(t, q, 50*time.Millisecond)
			if bytes {
				if err != nil || out == nil || len(out.Publish) != 0 || out.Control == nil {
					t.Fatalf("byte window: the control at the head must leave at once, got %v %v", out, err)
				}
				s, _ := (&PubSub{hose: h}).HoseStats()
				if s.ControlNoRoom != 1 {
					t.Fatalf("control sent without room %d, want 1", s.ControlNoRoom)
				}
				continue
			}
			if err == nil {
				t.Fatalf("frame window (positive control): the control waits for a chunk's slot, got %v", out)
			}
		}
	})
	t.Run("a writer waiting for room wakes on the holding and sends the next chunk", func(t *testing.T) {
		h := newTestByteHose(2, time.Second)
		q := newQueue(h)
		push(t, q, testSizedRPC(t, root, 0, kaCellBytes), testSizedRPC(t, root, 1, kaCellBytes), testSizedRPC(t, root, 2, kaCellBytes))
		for range 2 {
			if _, err := pop(t, q, time.Second); err != nil {
				t.Fatal(err)
			}
		}
		got := make(chan uint32, 1)
		go func() {
			if out, err := pop(t, q, time.Second); err == nil && len(out.Publish) == 1 {
				_, i, _ := testQueueIndex(out.Publish[0])
				got <- i
			}
			close(got)
		}()
		for _, n := h.testInflight(); n != 1; _, n = h.testInflight() {
			time.Sleep(time.Millisecond) // the writer joins the line
		}
		ack(q, 0)
		if i, ok := <-got; !ok || i != 2 {
			t.Fatalf("after the holding the waiting writer sends chunk 2, got %v %v", i, ok)
		}
		if in, n := h.testInflight(); in != 2*kaCellBytes || n != 0 {
			t.Fatalf("in flight %d line %d, want two cells and an empty line", in, n)
		}
	})
	t.Run("a second copy in flight, a cancelled frame, the timeout and close give the room back", func(t *testing.T) {
		h := newTestByteHose(10, 30*time.Millisecond)
		q := newQueue(h)
		push(t, q, testSizedRPC(t, root, 0, kaCellBytes), testSizedRPC(t, root, 0, kaCellBytes))
		for range 2 {
			if _, err := pop(t, q, time.Second); err != nil {
				t.Fatal(err)
			}
		}
		s, _ := (&PubSub{hose: h}).HoseStats()
		if in, _ := h.testInflight(); in != kaCellBytes || s.DupRoomBack != 1 {
			t.Fatalf("in flight %d, room back %d: want one cell and one room back for the second copy", in, s.DupRoomBack)
		}
		time.Sleep(100 * time.Millisecond) // past the timeout
		if in, _ := h.testInflight(); in != 0 {
			t.Fatalf("in flight %d after the timeout, want 0", in)
		}
		q.haveTheirs(root, fullHaveBits(128).Bytes()) // the peer holds the group: the next frame cancels
		push(t, q, testSizedRPC(t, root, 5, kaCellBytes))
		if out, err := pop(t, q, 50*time.Millisecond); err == nil {
			t.Fatalf("the frame the peer holds cancels at dispatch, popped %v", out)
		}
		if in, _ := h.testInflight(); in != 0 {
			t.Fatalf("in flight %d after a cancelled frame, want its room back", in)
		}
		q2 := newQueue(h)
		push(t, q2, testSizedRPC(t, root, 7, kaSegmentBytes))
		if _, err := pop(t, q2, time.Second); err != nil {
			t.Fatal(err)
		}
		q2.Close()
		if in, _ := h.testInflight(); in != 0 {
			t.Fatalf("in flight %d after close, want 0", in)
		}
	})
	t.Run("conservation: partial cancellation, a late holding, a replacement copy, close while waiting", func(t *testing.T) {
		h := newTestByteHose(10, 30*time.Millisecond)
		q := newQueue(h)
		var one haveBits
		one.Set(1)
		q.haveTheirs(root, one.Bytes()) // the peer holds frame 1 of the group
		push(t, q, testSizedRPC(t, root, 0, kaCellBytes, 1))
		out, err := pop(t, q, time.Second)
		if err != nil || len(out.Publish) != 1 {
			t.Fatalf("frame 1 cancels at dispatch and frame 0 leaves, got %v %v", out, err)
		}
		if in, _ := h.testInflight(); in != kaCellBytes {
			t.Fatalf("in flight %d, want one cell: the cancelled frame's room back", in)
		}
		time.Sleep(80 * time.Millisecond) // frame 0 expires
		ack(q, 0)                         // its holding, late: it samples and refunds nothing
		s, _ := (&PubSub{hose: h}).HoseStats()
		if in, _ := h.testInflight(); in != 0 || s.LateAcks != 1 || s.Timeouts != 1 {
			t.Fatalf("in flight %d late %d timeouts %d, want 0, 1 and 1", in, s.LateAcks, s.Timeouts)
		}
		push(t, q, testSizedRPC(t, root, 4, kaCellBytes))
		if _, err := pop(t, q, time.Second); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond) // frame 4 expires; a copy sent again replaces its record
		push(t, q, testSizedRPC(t, root, 4, kaCellBytes))
		if _, err := pop(t, q, time.Second); err != nil {
			t.Fatal(err)
		}
		if in, _ := h.testInflight(); in != kaCellBytes {
			t.Fatalf("in flight %d, want the replacement's cell", in)
		}
		time.Sleep(330 * time.Millisecond) // past the replacement's timeout and the first copy's late horizon
		if in, _ := h.testInflight(); in != 0 {
			t.Fatalf("in flight %d, want 0: each copy's room returned once", in)
		}
		small := newTestByteHose(1, time.Second)
		q2 := newQueue(small)
		push(t, q2, testSizedRPC(t, root, 8, kaCellBytes), testSizedRPC(t, root, 9, kaCellBytes))
		if _, err := pop(t, q2, time.Second); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := pop(t, q2, 2*time.Second)
			done <- err
		}()
		for _, n := small.testInflight(); n != 1; _, n = small.testInflight() {
			time.Sleep(time.Millisecond)
		}
		q2.Close()
		if err := <-done; err != ErrQueueClosed {
			t.Fatalf("a writer waiting for room returns at close, got %v", err)
		}
		if in, n := small.testInflight(); in != 0 || n != 0 {
			t.Fatalf("after close in flight %d line %d, want 0 and 0", in, n)
		}
	})
	t.Run("three writers are served in the order they waited", func(t *testing.T) {
		h := newTestByteHose(10, time.Second)
		q1, q2, q3 := newQueue(h), newQueue(h), newQueue(h)
		push(t, q1, testSizedRPC(t, root, 1, kaSegmentBytes))
		push(t, q2, testSizedRPC(t, root, 2, kaSegmentBytes))
		push(t, q3, testSizedRPC(t, root, 3, kaCellBytes))
		push(t, q1, testSizedRPC(t, root, 4, kaSegmentBytes)) // q1 waits too, after q3
		if _, err := pop(t, q1, time.Second); err != nil {
			t.Fatal(err)
		}
		order := make(chan string, 3)
		wait := func(name string, q *rpcQueue, line int) {
			go func() {
				if _, err := pop(t, q, 2*time.Second); err == nil {
					order <- name
				}
			}()
			for _, n := h.testInflight(); n != line; _, n = h.testInflight() {
				time.Sleep(time.Millisecond)
			}
		}
		// q2's segment does not fit beside q1's; q3's cell would, but waits behind q2; q1's second
		// segment waits behind both.
		wait("q2", q2, 1)
		wait("q3", q3, 2)
		wait("q1", q1, 3)
		select {
		case name := <-order:
			t.Fatalf("%s served before the holding: q3's cell fits (%d bytes) but waits behind q2's segment", name, kaSegmentBytes+kaCellBytes)
		case <-time.After(30 * time.Millisecond):
		}
		q1.queueMu.Lock()
		q1.hoseAckedLocked(root, []uint32{1}, time.Time{}, nil)
		q1.queueMu.Unlock()
		// q2 is granted first and its grant wakes q3; the two report in either order.
		if got := map[string]bool{<-order: true, <-order: true}; !got["q2"] || !got["q3"] {
			t.Fatalf("served %v after the holding, want q2 and q3", got)
		}
		select {
		case name := <-order:
			t.Fatalf("%s served with %d bytes in flight: q1's second segment must wait", name, kaSegmentBytes+kaCellBytes)
		case <-time.After(30 * time.Millisecond):
		}
		if in, n := h.testInflight(); in != kaSegmentBytes+kaCellBytes || n != 1 || in > capOf(h) {
			t.Fatalf("in flight %d line %d, want %d and q1 waiting", in, n, kaSegmentBytes+kaCellBytes)
		}
	})
}

// overCapacity is inv_window's check: bytes in flight over W_BYTES, other than one chunk admitted
// alone into an empty window.
func overCapacity(h *hoseWindow) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.inflight > h.capacityLocked() && h.oversized == 0
}

func capOf(h *hoseWindow) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.capacityLocked()
}
