package pubsub

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The selector, known answer 11's second part (pinned; protocol-v2 §4.12).

// chooseQueue is a queue with the HAVE dispatch on and the given holder counts per index; nil
// holds keeps rarest dispatch off.
func chooseQueue(holds map[uint32]int, ownFirst, answersFirst bool, h *hoseWindow) *rpcQueue {
	q := newRpcQueue(64)
	q.enableHave(testQueueIndex, true, false)
	if holds != nil {
		q.enableRarest(func(m *pb.Message) (int, bool) {
			_, i, ok := testQueueIndex(m)
			c, known := holds[i]
			return c, ok && known
		})
	}
	q.enableChoose(ownFirst, answersFirst, nil, nil)
	q.hose = h
	return q
}

// entry builds a queue entry: "C" control-only, "A" an answer, "O" an own push, "P" an ordinary
// push; idx is the frame's index.
func entry(t *testing.T, root, kind string, idx byte) *RPC {
	t.Helper()
	if kind == "C" {
		return testControlRPC()
	}
	rpc := testSizedRPC(t, root, idx, kaCellBytes)
	rpc.solicited = kind == "A"
	rpc.own = kind == "O"
	return rpc
}

// drain pops n entries and names each: its kind letter for control, else its index.
func drain(t *testing.T, q *rpcQueue, n int) string {
	t.Helper()
	var got []string
	for range n {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		out, err := q.Pop(ctx)
		cancel()
		if err != nil {
			t.Fatalf("pop %d: %v", len(got), err)
		}
		if len(out.Publish) == 0 {
			got = append(got, "C")
			continue
		}
		_, i, _ := testQueueIndex(out.Publish[0])
		got = append(got, fmt.Sprint(i))
	}
	return strings.Join(got, " ")
}

func TestChooseKnownAnswer11(t *testing.T) {
	root := strings.Repeat("g", 32)
	// [C0, A, C1, O1, O2]: A is index 1, O1 index 3, O2 index 4, all of equal rarity.
	pinned := func(t *testing.T, q *rpcQueue) {
		t.Helper()
		for _, e := range []*RPC{entry(t, root, "C", 0), entry(t, root, "A", 1), entry(t, root, "C", 0),
			entry(t, root, "O", 3), entry(t, root, "O", 4)} {
			if err := q.Push(e, false); err != nil {
				t.Fatal(err)
			}
		}
	}
	equal := map[uint32]int{1: 2, 3: 2, 4: 2}
	for _, bytes := range []bool{false, true} {
		var h func() *hoseWindow
		name := "no window"
		if bytes {
			name = "the byte window"
			h = func() *hoseWindow { return newTestByteHose(100, time.Second) }
		} else {
			h = func() *hoseWindow { return nil }
		}
		t.Run("the pinned queue, "+name, func(t *testing.T) {
			q := chooseQueue(equal, true, false, h())
			var own, ans atomic.Int64 // the router's counters (ChooseStats)
			q.enableChoose(true, false, &own, &ans)
			pinned(t, q)
			if got := drain(t, q, 3); got != "C 3 4" {
				t.Fatalf("the draft's choose sends C0, O1, O2 (C 3 4), got %s", got)
			}
			if n := q.outboundStat().OwnFirst; n != 2 || own.Load() != 2 || ans.Load() != 0 {
				t.Fatalf("own picks ahead of the head %d (router %d, answers %d), want 2, 2 and 0", n, own.Load(), ans.Load())
			}
			old := chooseQueue(equal, false, false, h())
			pinned(t, old)
			if got := drain(t, old, 2); got != "C 1" {
				t.Fatalf("the old selector sends C0, A (C 1), got %s", got)
			}
		})
	}
	t.Run("of two own pushes the rarer goes first, the earliest on a tie", func(t *testing.T) {
		q := chooseQueue(map[uint32]int{3: 3, 4: 1, 5: 1}, true, false, nil)
		for _, e := range []*RPC{entry(t, root, "P", 2), entry(t, root, "O", 3), entry(t, root, "O", 4), entry(t, root, "O", 5)} {
			_ = q.Push(e, false)
		}
		if got := drain(t, q, 3); got != "4 5 3" {
			t.Fatalf("own by rarity, earliest on a tie: want 4 5 3, got %s", got)
		}
	})
	t.Run("without holder counts the earliest own push goes", func(t *testing.T) {
		q := chooseQueue(nil, true, false, nil)
		for _, e := range []*RPC{entry(t, root, "P", 2), entry(t, root, "C", 0), entry(t, root, "O", 3), entry(t, root, "O", 4)} {
			_ = q.Push(e, false)
		}
		if got := drain(t, q, 2); got != "3 4" {
			t.Fatalf("want the own pushes in order, 3 4, got %s", got)
		}
	})
	t.Run("an own answer is an answer, not an own push", func(t *testing.T) {
		q := chooseQueue(equal, true, false, nil)
		a := entry(t, root, "A", 3)
		a.own = true // as no enqueue would set it: doSendRPC clears own on an answer
		for _, e := range []*RPC{entry(t, root, "P", 2), entry(t, root, "C", 0), a} {
			_ = q.Push(e, false)
		}
		if got := drain(t, q, 1); got != "2" {
			t.Fatalf("the own rule passes over an answer: want the head 2, got %s", got)
		}
	})
	t.Run("answers first tells itself apart: [P, C, A]", func(t *testing.T) {
		for _, on := range []bool{false, true} {
			q := chooseQueue(map[uint32]int{2: 1, 5: 4}, true, on, nil)
			for _, e := range []*RPC{entry(t, root, "P", 2), entry(t, root, "C", 0), entry(t, root, "A", 5)} {
				_ = q.Push(e, false)
			}
			want := "2"
			if on {
				want = "5"
			}
			if got := drain(t, q, 1); got != want {
				t.Fatalf("answers first %v: want %s, got %s", on, want, got)
			}
			if n := q.outboundStat().AnswersFirst; (n == 1) != on {
				t.Fatalf("answers-first picks %d with the option %v", n, on)
			}
		}
	})
	t.Run("the answers go by rarity, the earliest on a tie", func(t *testing.T) {
		q := chooseQueue(map[uint32]int{2: 0, 5: 3, 6: 1, 7: 1}, true, true, nil)
		for _, e := range []*RPC{entry(t, root, "P", 2), entry(t, root, "A", 5), entry(t, root, "A", 6), entry(t, root, "A", 7)} {
			_ = q.Push(e, false)
		}
		if got := drain(t, q, 3); got != "6 7 5" {
			t.Fatalf("want 6 7 5, got %s", got)
		}
	})
}

// TestOwnAtEnqueue: what the router marks own. Publish marks a message received from ourselves and
// not rebuilt; a batch marks an RPC whose every message is not rebuilt; WithRebuiltPublication sets
// the mark the two read.
func TestOwnAtEnqueue(t *testing.T) {
	self, other := peer.ID("self"), peer.ID("other")
	m := &Message{Message: &pb.Message{Data: []byte("x")}, ReceivedFrom: self}
	if !ownPublication(m, self) {
		t.Fatal("a message we published is our own")
	}
	if ownPublication(&Message{Message: m.Message, ReceivedFrom: other}, self) {
		t.Fatal("a message received from a peer is not our own")
	}
	var pub PublishOptions
	if err := WithRebuiltPublication()(&pub); err != nil || !pub.rebuilt {
		t.Fatal("WithRebuiltPublication sets the rebuilt mark")
	}
	r := &Message{Message: &pb.Message{Data: []byte("y")}, ReceivedFrom: self, rebuilt: true}
	if ownPublication(r, self) {
		t.Fatal("a rebuilt chunk is not our own")
	}
	rebuilt := map[*pb.Message]bool{r.Message: true}
	if !ownBatch(&RPC{RPC: pb.RPC{Publish: []*pb.Message{m.Message}}}, rebuilt) {
		t.Fatal("a batch RPC of our chunks is own")
	}
	if ownBatch(&RPC{RPC: pb.RPC{Publish: []*pb.Message{m.Message, r.Message}}}, rebuilt) {
		t.Fatal("an RPC with a rebuilt chunk is not own")
	}
	if ownBatch(testControlRPC(), nil) {
		t.Fatal("control is not own")
	}
	if c := shallowRPCCopy(&RPC{own: true, solicited: false}); !c.own {
		t.Fatal("own survives the dispatch-time copy")
	}
}

// TestChooseAndByteModeRefusals checks the refusals at setup where two mechanisms would act on the same frames:
// the byte mode (ByteUnit) beside the byte window (Bytes), the whole-message window or a sharing rule; and own
// chunks first or answers first beside a sharing rule, in either option order.
func TestChooseAndByteModeRefusals(t *testing.T) {
	base := HoseConfig{Target: time.Millisecond, Kp: 1, Init: 1, Min: 1, Max: 1, Timeout: time.Second}
	for _, c := range []struct {
		name string
		mod  func(*HoseConfig)
	}{
		{"the byte mode and the byte window", func(c *HoseConfig) { c.ByteUnit, c.Bytes = 1024, true }},
		{"the byte mode and the whole-message window", func(c *HoseConfig) { c.ByteUnit, c.MessageSlots = 1024, true }},
		{"the byte mode and a sharing rule", func(c *HoseConfig) {
			c.ByteUnit, c.FrameSlots, c.Share = 1024, true, &ShareRule{Kinds: 2, Kind: testShareKind}
		}},
	} {
		cfg := base
		c.mod(&cfg)
		if err := WithHoseWindow(cfg)(&PubSub{}); err == nil {
			t.Errorf("%s: accepted", c.name)
		}
	}
	byteMode := base
	byteMode.ByteUnit = 1024
	if err := WithHoseWindow(byteMode)(&PubSub{}); err != nil {
		t.Errorf("the byte mode alone: refused: %v", err)
	}

	rule := base
	rule.FrameSlots, rule.Share = true, &ShareRule{Kinds: 2, Kind: testShareKind}
	for _, c := range []struct {
		name string
		opt  func() Option
	}{{"own chunks first", WithOwnChunksFirst}, {"answers first", WithAnswersFirst}} {
		ps := &PubSub{rt: &GossipSubRouter{have: newHaveState(testIndex)}}
		if err := c.opt()(ps); err != nil {
			t.Fatalf("%s alone: %v", c.name, err)
		}
		if err := WithHoseWindow(rule)(ps); err != errChooseAndShare {
			t.Errorf("a sharing rule after %s: got %v, want errChooseAndShare", c.name, err)
		}
		ps = &PubSub{rt: &GossipSubRouter{have: newHaveState(testIndex)}}
		if err := WithHoseWindow(rule)(ps); err != nil {
			t.Fatalf("a sharing rule alone: %v", err)
		}
		if err := c.opt()(ps); err != errChooseAndShare {
			t.Errorf("%s after a sharing rule: got %v, want errChooseAndShare", c.name, err)
		}
	}
}
