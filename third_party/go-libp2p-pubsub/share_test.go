package pubsub

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"google.golang.org/protobuf/proto"
)

// waitForWaiters returns once the window's line holds n writers.
func waitForWaiters(t *testing.T, h *hoseWindow, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.mu.Lock()
		got := len(h.waiters)
		h.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d writers waiting, want %d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// The writer reads its grant class under the queue's lock: before the fix, Pop released queueMu
// and then evaluated grantClassLocked, which walks the queue that a Push appends to. Under -race
// the Push below, while the writer waits, is reported against that read.
func TestHoseGrantClassReadUnderLock(t *testing.T) {
	ctx := t.Context()
	q := newRpcQueue(64)
	q.enableHave(testQueueIndex, true, false)
	q.enableClass(func(*pb.Message) int { return 0 }, true, 0, 0)
	h := newTestHose(false)
	h.cfg.Init, h.cfg.Max, h.w = 1, 1, 1
	q.hose = h
	if ok, _ := h.acquire(ctx, nil); !ok { // the one slot is taken: the writer must wait
		t.Fatal("no first slot")
	}
	root := strings.Repeat("g", 32)
	if err := q.Push(testDataRPC(root, 0), false); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := q.Pop(ctx)
		done <- err
	}()
	// Sleep rather than poll the window's line: polling takes the window's lock, which the writer
	// took after its read, and that would order the read before the Push for the race detector.
	time.Sleep(50 * time.Millisecond)
	if err := q.Push(testDataRPC(root, 1), false); err != nil {
		t.Fatal(err)
	}
	waitForWaiters(t, h, 1)
	h.release(0, false, false)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// --- The sharing rules ---

const (
	testVoteTopic = "votes"
	testAggTopic  = "aggs"
	testBgTopic   = "bg"
)

func testShareKind(topic string) int {
	switch topic {
	case testVoteTopic:
		return 0
	case testAggTopic:
		return 1
	}
	return -1
}

// testMsgRPC is a whole message of topic with n bytes of data; its id is its data's first byte.
func testMsgRPC(topic string, id byte, n int) *RPC {
	data := make([]byte, n)
	data[0] = id
	m := &pb.Message{Data: data, Topic: &topic}
	rpc := &RPC{RPC: pb.RPC{Publish: []*pb.Message{m}}}
	rpc.size = proto.Size(&rpc.RPC)
	return rpc
}

// newShareQueue is a whole-message queue on a window of limit (messages, or bytes when bytes is
// set) under rule; the scope is the votes and the aggregates.
func newShareQueue(limit float64, bytes bool, rule *ShareRule) (*rpcQueue, *hoseWindow) {
	cfg := HoseConfig{Target: 20 * time.Millisecond, Kp: 0.1, Init: limit, Min: limit, Max: limit, Timeout: time.Hour,
		MessageSlots: true, Bytes: bytes, Share: rule,
		MessageTopics: func(topic string) bool { return topic == testVoteTopic || topic == testAggTopic }}
	h := &hoseWindow{cfg: cfg, w: limit, wLo: limit, wHi: limit, msgID: func(m *pb.Message) string { return string(m.Data[:1]) }}
	q := newRpcQueue(64)
	q.hose = h
	return q, h
}

// popIDs pops n RPCs and returns their messages' ids (topic:id), acknowledging each at once so
// that the window never binds.
func popIDs(t *testing.T, q *rpcQueue, n int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var got []string
	for range n {
		out, err := q.Pop(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range out.Publish {
			got = append(got, m.GetTopic()+":"+string(m.Data[:1]))
			q.hoseMsgAcked(string(m.Data[:1]))
		}
	}
	return got
}

func TestSharePop(t *testing.T) {
	type push struct {
		topic string
		id    byte
	}
	mixed := []push{{testAggTopic, 'a'}, {testVoteTopic, 'v'}, {testAggTopic, 'b'}, {testVoteTopic, 'w'}}
	votesOnly := []push{{testVoteTopic, 'v'}, {testVoteTopic, 'w'}, {testVoteTopic, 'x'}}
	cases := []struct {
		name   string
		policy SharePolicy
		pushes []push
		// deadlines by id, from now; none: no deadline
		deadlines map[byte]time.Duration
		want      string
	}{
		// The negative controls: one kind eligible, every rule pops what FIFO pops.
		{"one kind, fifo", ShareFIFO, votesOnly, nil, "votes:v votes:w votes:x"},
		{"one kind, strict", ShareStrict, votesOnly, nil, "votes:v votes:w votes:x"},
		{"one kind, fair", ShareFair, votesOnly, nil, "votes:v votes:w votes:x"},
		{"one kind, edf", ShareEDF, votesOnly, map[byte]time.Duration{'v': 3 * time.Second, 'w': time.Second, 'x': 2 * time.Second},
			"votes:w votes:x votes:v"}, // EDF orders within a kind by deadline: not FIFO, by design
		{"one kind, edf, equal deadlines", ShareEDF, votesOnly, map[byte]time.Duration{'v': time.Second, 'w': time.Second, 'x': time.Second},
			"votes:v votes:w votes:x"},
		// The positive controls: both kinds eligible.
		{"both, fifo", ShareFIFO, mixed, nil, "aggs:a votes:v aggs:b votes:w"},
		{"both, strict: the votes first", ShareStrict, mixed, nil, "votes:v votes:w aggs:a aggs:b"},
		{"both, edf: the votes' earlier deadline first", ShareEDF, mixed,
			map[byte]time.Duration{'a': 9 * time.Second, 'b': 9 * time.Second, 'v': 2 * time.Second, 'w': 2 * time.Second},
			"votes:v votes:w aggs:a aggs:b"},
		{"both, edf: an aggregate with the earlier deadline goes first", ShareEDF, mixed,
			map[byte]time.Duration{'a': time.Second, 'b': 9 * time.Second, 'v': 2 * time.Second, 'w': 2 * time.Second},
			"aggs:a votes:v votes:w aggs:b"},
		{"both, edf: a message past its deadline goes after every one that is not", ShareEDF, mixed,
			map[byte]time.Duration{'a': -time.Second, 'b': 9 * time.Second, 'v': 2 * time.Second, 'w': 2 * time.Second},
			"votes:v votes:w aggs:b aggs:a"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			now := time.Now()
			rule := &ShareRule{Policy: c.policy, Kinds: 2, Kind: testShareKind}
			if c.policy == ShareEDF {
				rule.Deadline = func(m *pb.Message) (time.Time, bool) {
					d, ok := c.deadlines[m.Data[0]]
					return now.Add(d), ok
				}
			}
			q, _ := newShareQueue(8, false, rule)
			for _, p := range c.pushes {
				if err := q.Push(testMsgRPC(p.topic, p.id, 100), false); err != nil {
					t.Fatal(err)
				}
			}
			if got := strings.Join(popIDs(t, q, len(c.pushes)), " "); got != c.want {
				t.Fatalf("popped %q, want %q", got, c.want)
			}
		})
	}
	t.Run("late pops counted under every rule with deadlines", func(t *testing.T) {
		// Aggregate a past its deadline, the rest not: one late aggregate pop under each rule;
		// without a Deadline function, none.
		for _, policy := range []SharePolicy{ShareFIFO, ShareStrict, ShareFair, ShareEDF} {
			for _, withDeadline := range []bool{true, false} {
				if policy == ShareEDF && !withDeadline {
					continue // EDF needs deadlines
				}
				now := time.Now()
				rule := &ShareRule{Policy: policy, Kinds: 2, Kind: testShareKind}
				if withDeadline {
					rule.Deadline = func(m *pb.Message) (time.Time, bool) {
						if m.Data[0] == 'a' {
							return now.Add(-time.Second), true
						}
						return now.Add(9 * time.Second), true
					}
				}
				q, h := newShareQueue(8, false, rule)
				for _, p := range mixed {
					if err := q.Push(testMsgRPC(p.topic, p.id, 100), false); err != nil {
						t.Fatal(err)
					}
				}
				popIDs(t, q, len(mixed))
				want := [2]int64{0, 0}
				if withDeadline {
					want[1] = 1
				}
				if got := [2]int64{h.share.popLate[0].Load(), h.share.popLate[1].Load()}; got != want {
					t.Fatalf("%v, deadlines %v: late pops %v, want %v", policy, withDeadline, got, want)
				}
			}
		}
	})
	t.Run("fair: the kinds alternate by bytes", func(t *testing.T) {
		q, _ := newShareQueue(8, false, &ShareRule{Policy: ShareFair, Kinds: 2, Kind: testShareKind})
		// One aggregate of 4,000 bytes against votes of 1,000: after the aggregate, four votes.
		for _, p := range []struct {
			topic string
			id    byte
			n     int
		}{{testAggTopic, 'a', 4000}, {testAggTopic, 'b', 4000}, {testVoteTopic, '1', 1000}, {testVoteTopic, '2', 1000},
			{testVoteTopic, '3', 1000}, {testVoteTopic, '4', 1000}, {testVoteTopic, '5', 1000}} {
			if err := q.Push(testMsgRPC(p.topic, p.id, p.n), false); err != nil {
				t.Fatal(err)
			}
		}
		got := strings.Join(popIDs(t, q, 7), " ")
		// Ties go to the lower kind; each pop charges its kind its wire bytes (a vote 1,010, an
		// aggregate 4,009), so four votes outweigh one aggregate.
		if want := "votes:1 aggs:a votes:2 votes:3 votes:4 aggs:b votes:5"; got != want {
			t.Fatalf("popped %q, want %q", got, want)
		}
	})
	t.Run("an unscoped RPC at the head goes first, and control keeps its place", func(t *testing.T) {
		q, _ := newShareQueue(8, false, &ShareRule{Policy: ShareStrict, Kinds: 2, Kind: testShareKind})
		pushes := []*RPC{testMsgRPC(testBgTopic, 'g', 100), testMsgRPC(testAggTopic, 'a', 100),
			{RPC: pb.RPC{Control: &pb.ControlMessage{Ihave: []*pb.ControlIHave{{MessageIDs: []string{"x"}}}}}},
			testMsgRPC(testVoteTopic, 'v', 100)}
		for _, rpc := range pushes {
			if err := q.Push(rpc, false); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var got []string
		for range 4 {
			out, err := q.Pop(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(out.Publish) == 0 {
				got = append(got, "control")
				continue
			}
			got = append(got, out.Publish[0].GetTopic())
			q.hoseMsgAcked(string(out.Publish[0].Data[:1]))
		}
		if s := strings.Join(got, " "); s != "bg aggs control votes" {
			t.Fatalf("popped %q, want the background head, then the aggregate (the only scoped RPC before the control), the control, the vote", s)
		}
	})
}

func TestShareGrant(t *testing.T) {
	// Three writers wait on a window of one message whose slot is taken; each queue holds one
	// message. A freed slot goes by the rule.
	run := func(t *testing.T, policy SharePolicy, deadlines map[string]time.Duration) string {
		t.Helper()
		ctx := t.Context()
		now := time.Now()
		rule := &ShareRule{Policy: policy, Kinds: 2, Kind: testShareKind,
			Deadline: func(m *pb.Message) (time.Time, bool) {
				d, ok := deadlines[string(m.Data[:1])]
				return now.Add(d), ok
			}}
		_, h := newShareQueue(1, false, rule)
		if ok, _ := h.acquire(ctx, nil); !ok {
			t.Fatal("no first slot")
		}
		order := make(chan string, 3)
		for i, p := range []struct {
			topic string
			id    byte
		}{{testAggTopic, 'a'}, {testVoteTopic, 'v'}, {testVoteTopic, 'w'}} {
			q := newRpcQueue(8)
			q.hose = h
			if err := q.Push(testMsgRPC(p.topic, p.id, 100), false); err != nil {
				t.Fatal(err)
			}
			go func() {
				out, err := q.Pop(ctx)
				if err == nil {
					order <- out.Publish[0].GetTopic() + ":" + string(out.Publish[0].Data[:1])
				}
			}()
			waitForWaiters(t, h, i+1)
		}
		var got []string
		for range 3 {
			h.release(0, false, false)
			got = append(got, <-order)
		}
		return strings.Join(got, " ")
	}
	for _, c := range []struct {
		name      string
		policy    SharePolicy
		deadlines map[string]time.Duration
		want      string
	}{
		{"fifo: arrival order", ShareFIFO, nil, "aggs:a votes:v votes:w"},
		{"strict: the votes' writers first", ShareStrict, nil, "votes:v votes:w aggs:a"},
		{"edf: the earliest deadline's writer first", ShareEDF, map[string]time.Duration{"a": 3 * time.Second, "v": 2 * time.Second, "w": time.Second},
			"votes:w votes:v aggs:a"},
		{"fair: the kinds alternate (a tie to the lower kind)", ShareFair, nil, "votes:v aggs:a votes:w"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := run(t, c.policy, c.deadlines); got != c.want {
				t.Fatalf("granted %q, want %q", got, c.want)
			}
		})
	}
	t.Run("a better RPC queued while the writer waits re-keys it", func(t *testing.T) {
		ctx := t.Context()
		_, h := newShareQueue(1, false, &ShareRule{Policy: ShareStrict, Kinds: 2, Kind: testShareKind})
		if ok, _ := h.acquire(ctx, nil); !ok {
			t.Fatal("no first slot")
		}
		order := make(chan string, 2)
		qs := make([]*rpcQueue, 2)
		for i, id := range []byte{'a', 'b'} {
			qs[i] = newRpcQueue(8)
			qs[i].hose = h
			if err := qs[i].Push(testMsgRPC(testAggTopic, id, 100), false); err != nil {
				t.Fatal(err)
			}
			q := qs[i]
			go func() {
				out, err := q.Pop(ctx)
				if err == nil {
					order <- out.Publish[0].GetTopic() + ":" + string(out.Publish[0].Data[:1])
				}
			}()
			waitForWaiters(t, h, i+1)
		}
		if err := qs[1].Push(testMsgRPC(testVoteTopic, 'v', 100), false); err != nil {
			t.Fatal(err)
		}
		h.release(0, false, false)
		if got := <-order; got != "votes:v" {
			t.Fatalf("first grant popped %q, want the second writer's vote, queued while it waited", got)
		}
		s, _ := (&PubSub{hose: h}).ShareStats()
		if s.GrantOvertook != 1 || s.GrantContested != 1 {
			t.Fatalf("grant overtook %d contested %d, want 1 and 1", s.GrantOvertook, s.GrantContested)
		}
		h.release(0, false, false)
		<-order
	})
}

func TestHoseBytes(t *testing.T) {
	ctx := t.Context()
	t.Run("a pop goes while credit is open and is charged its bytes", func(t *testing.T) {
		q, h := newShareQueue(1000, true, nil)
		for _, id := range []byte{'a', 'b', 'c'} {
			if err := q.Push(testMsgRPC(testAggTopic, id, 600), false); err != nil {
				t.Fatal(err)
			}
		}
		size := proto.Size(testMsgRPC(testAggTopic, 'a', 600).Publish[0])
		for range 2 { // 0 < 1000 and size < 1000: both go, the second over the window
			if _, err := q.Pop(ctx); err != nil {
				t.Fatal(err)
			}
		}
		h.mu.Lock()
		inflight := h.inflight
		h.mu.Unlock()
		if inflight != 2*size {
			t.Fatalf("in flight %d, want two messages' %d bytes", inflight, 2*size)
		}
		done := make(chan struct{})
		go func() {
			_, _ = q.Pop(ctx)
			close(done)
		}()
		waitForWaiters(t, h, 1) // the third waits: no credit open
		q.hoseMsgAcked("a")
		<-done
		h.mu.Lock()
		inflight = h.inflight
		h.mu.Unlock()
		if inflight != 2*size {
			t.Fatalf("after an acknowledgement and the third pop in flight %d, want %d", inflight, 2*size)
		}
	})
	t.Run("credit returns on timeout and on close", func(t *testing.T) {
		q, h := newShareQueue(1000, true, nil)
		h.cfg.Timeout = 20 * time.Millisecond // set before any pop reads it
		if err := q.Push(testMsgRPC(testAggTopic, 'a', 300), false); err != nil {
			t.Fatal(err)
		}
		if _, err := q.Pop(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(60 * time.Millisecond)
		h.mu.Lock()
		inflight, timeouts := h.inflight, h.timeouts
		h.mu.Unlock()
		if inflight != 0 || timeouts != 1 {
			t.Fatalf("after the timeout in flight %d timeouts %d, want 0 and 1", inflight, timeouts)
		}
		q, h = newShareQueue(1000, true, nil)
		if err := q.Push(testMsgRPC(testAggTopic, 'b', 300), false); err != nil {
			t.Fatal(err)
		}
		if _, err := q.Pop(ctx); err != nil {
			t.Fatal(err)
		}
		q.queueMu.Lock()
		q.hoseCloseLocked()
		q.queueMu.Unlock()
		h.mu.Lock()
		inflight = h.inflight
		h.mu.Unlock()
		if inflight != 0 {
			t.Fatalf("after the close in flight %d, want 0", inflight)
		}
	})
	t.Run("a second copy to the same peer holds no credit; an unscoped message none", func(t *testing.T) {
		q, h := newShareQueue(100000, true, nil)
		for _, rpc := range []*RPC{testMsgRPC(testAggTopic, 'a', 300), testMsgRPC(testAggTopic, 'a', 300), testMsgRPC(testBgTopic, 'g', 300)} {
			if err := q.Push(rpc, false); err != nil {
				t.Fatal(err)
			}
		}
		for range 3 {
			if _, err := q.Pop(ctx); err != nil {
				t.Fatal(err)
			}
		}
		h.mu.Lock()
		inflight := h.inflight
		h.mu.Unlock()
		if want := proto.Size(testMsgRPC(testAggTopic, 'a', 300).Publish[0]); inflight != want {
			t.Fatalf("in flight %d, want one message's %d bytes", inflight, want)
		}
	})
}

// --- The sharing rules under HAVE dispatch (frames) ---

// testFrameRPC is frame index of group root on topic, n bytes of data in all (testIndex reads the
// group and index off the data's head).
func testFrameRPC(topic, root string, index byte, n int) *RPC {
	data := []byte(testMid(root, index))
	if len(data) < n {
		data = append(data, make([]byte, n-len(data))...)
	}
	m := &pb.Message{Data: data, Topic: &topic}
	rpc := &RPC{RPC: pb.RPC{Publish: []*pb.Message{m}}}
	rpc.size = proto.Size(&rpc.RPC)
	return rpc
}

// testFrameName is a popped frame's topic and its group's first letter and index ("votes:v1").
func testFrameName(m *pb.Message) string {
	root, index, _ := testQueueIndex(m)
	return fmt.Sprintf("%s:%c%d", m.GetTopic(), root[0], index)
}

// newShareHaveQueue is a frame queue under HAVE dispatch with rarest-first by holders (a frame's
// count by its group's first letter and its index; absent: unknown), on a frame window of limit
// (frames, or bytes when bytes is set) under rule. cancel drops at dispatch what the peer
// announced.
func newShareHaveQueue(limit float64, bytes, cancel bool, rule *ShareRule, holders map[string]int) (*rpcQueue, *hoseWindow) {
	cfg := HoseConfig{Target: 20 * time.Millisecond, Kp: 0.1, Init: limit, Min: limit, Max: limit, Timeout: time.Hour,
		FrameSlots: true, Bytes: bytes, Share: rule}
	h := &hoseWindow{cfg: cfg, w: limit, wLo: limit, wHi: limit}
	q := newRpcQueue(64)
	q.enableHave(testQueueIndex, cancel, false)
	q.enableRarest(func(m *pb.Message) (int, bool) {
		root, index, ok := testQueueIndex(m)
		if !ok {
			return 0, false
		}
		c, ok := holders[fmt.Sprintf("%c%d", root[0], index)]
		return c, ok
	})
	q.hose = h
	return q, h
}

// popFrames pops n RPCs and names their frames, acknowledging each at once so that the window
// never binds.
func popFrames(t *testing.T, q *rpcQueue, n int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var got []string
	for range n {
		out, err := q.Pop(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range out.Publish {
			got = append(got, testFrameName(m))
			root, index, _ := testQueueIndex(m)
			q.queueMu.Lock()
			q.hoseAckedLocked(root, []uint32{index}, time.Time{}, nil)
			q.queueMu.Unlock()
		}
	}
	return got
}

func TestShareHavePop(t *testing.T) {
	type push struct {
		topic, root string
		index       byte
	}
	vRoot, wRoot := strings.Repeat("v", 32), strings.Repeat("w", 32)
	aRoot := strings.Repeat("a", 32)
	// Holders: rarest-first alone pops v1 (0), a0 (1), a1 (2), v0 (3).
	holders := map[string]int{"a0": 1, "v0": 3, "a1": 2, "v1": 0, "w0": 2, "w1": 1, "w2": 2}
	mixed := []push{{testAggTopic, aRoot, 0}, {testVoteTopic, vRoot, 0}, {testAggTopic, aRoot, 1}, {testVoteTopic, vRoot, 1}}
	votesOnly := []push{{testVoteTopic, wRoot, 0}, {testVoteTopic, wRoot, 1}, {testVoteTopic, wRoot, 2}}
	cases := []struct {
		name      string
		policy    SharePolicy
		pushes    []push
		deadlines map[string]time.Duration // by group letter, from now; none: no deadline
		want      string
		overtook  int64
	}{
		// The negative controls: one kind eligible, every rule pops what rarest-first pops.
		{"one kind, fifo", ShareFIFO, votesOnly, nil, "votes:w1 votes:w0 votes:w2", 0},
		{"one kind, strict", ShareStrict, votesOnly, nil, "votes:w1 votes:w0 votes:w2", 0},
		{"one kind, fair", ShareFair, votesOnly, nil, "votes:w1 votes:w0 votes:w2", 0},
		{"one kind, edf, one deadline", ShareEDF, votesOnly, map[string]time.Duration{"w": time.Second}, "votes:w1 votes:w0 votes:w2", 0},
		// The positive controls: both kinds eligible.
		{"both, fifo: rarest-first across the kinds", ShareFIFO, mixed, nil, "votes:v1 aggs:a0 aggs:a1 votes:v0", 0},
		{"both, strict: the votes first, rarest-first within", ShareStrict, mixed, nil, "votes:v1 votes:v0 aggs:a0 aggs:a1", 1},
		{"both, edf: the votes' earlier deadline first", ShareEDF, mixed,
			map[string]time.Duration{"a": 9 * time.Second, "v": 2 * time.Second}, "votes:v1 votes:v0 aggs:a0 aggs:a1", 1},
		{"both, edf: the aggregates' earlier deadline first", ShareEDF, mixed,
			map[string]time.Duration{"a": time.Second, "v": 2 * time.Second}, "aggs:a0 aggs:a1 votes:v1 votes:v0", 2}, // v1 overtaken twice
		{"both, edf: a frame past its deadline goes after every one that is not", ShareEDF, mixed,
			map[string]time.Duration{"a": -time.Second, "v": 2 * time.Second}, "votes:v1 votes:v0 aggs:a0 aggs:a1", 1},
		{"both, edf: every one late, rarest-first", ShareEDF, mixed,
			map[string]time.Duration{"a": -time.Second, "v": -time.Second}, "votes:v1 aggs:a0 aggs:a1 votes:v0", 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			now := time.Now()
			rule := &ShareRule{Policy: c.policy, Kinds: 2, Kind: testShareKind}
			if c.deadlines != nil {
				rule.Deadline = func(m *pb.Message) (time.Time, bool) {
					d, ok := c.deadlines[string(m.Data[:1])]
					return now.Add(d), ok
				}
			}
			q, h := newShareHaveQueue(64, false, false, rule, holders)
			for _, p := range c.pushes {
				if err := q.Push(testFrameRPC(p.topic, p.root, p.index, 100), false); err != nil {
					t.Fatal(err)
				}
			}
			if got := strings.Join(popFrames(t, q, len(c.pushes)), " "); got != c.want {
				t.Fatalf("popped %q, want %q", got, c.want)
			}
			if got := h.share.popOvertook.Load(); got != c.overtook {
				t.Fatalf("overtook %d pops, want %d", got, c.overtook)
			}
			var pops int64
			for k := range shareMaxKinds {
				pops += h.share.pops[k].Load()
			}
			if pops != int64(len(c.pushes)) {
				t.Fatalf("counted %d pops, want %d", pops, len(c.pushes))
			}
		})
	}
	t.Run("fair: the kinds alternate by bytes, rarest-first within each", func(t *testing.T) {
		q, _ := newShareHaveQueue(64, false, false, &ShareRule{Policy: ShareFair, Kinds: 2, Kind: testShareKind}, holders)
		// Aggregate frames of 4,000 bytes against vote frames of 1,000: after an aggregate, four votes.
		for _, p := range []struct {
			topic, root string
			index       byte
			n           int
		}{{testAggTopic, aRoot, 0, 4000}, {testAggTopic, aRoot, 1, 4000}, {testVoteTopic, wRoot, 0, 1000}, {testVoteTopic, wRoot, 1, 1000},
			{testVoteTopic, wRoot, 2, 1000}, {testVoteTopic, vRoot, 0, 1000}, {testVoteTopic, vRoot, 1, 1000}} {
			if err := q.Push(testFrameRPC(p.topic, p.root, p.index, p.n), false); err != nil {
				t.Fatal(err)
			}
		}
		// Ties go to the lower kind; within the votes rarest-first: v1 (0), w1 (1), w0 and w2 (2,
		// FIFO), v0 (3); within the aggregates a0 (1), a1 (2).
		if got, want := strings.Join(popFrames(t, q, 7), " "), "votes:v1 aggs:a0 votes:w1 votes:w0 votes:w2 aggs:a1 votes:v0"; got != want {
			t.Fatalf("popped %q, want %q", got, want)
		}
	})
	t.Run("a choice the dispatch drops is no pop", func(t *testing.T) {
		q, h := newShareHaveQueue(64, false, true, &ShareRule{Policy: ShareStrict, Kinds: 2, Kind: testShareKind}, holders)
		var theirs haveBits
		theirs.Set(1)
		q.haveTheirs(vRoot, theirs.Bytes()) // the peer holds v1: the rule picks it, the dispatch drops it
		for _, p := range []push{{testAggTopic, aRoot, 0}, {testVoteTopic, vRoot, 1}} {
			if err := q.Push(testFrameRPC(p.topic, p.root, p.index, 100), false); err != nil {
				t.Fatal(err)
			}
		}
		if got := strings.Join(popFrames(t, q, 1), " "); got != "aggs:a0" {
			t.Fatalf("popped %q, want aggs:a0 (v1 cancelled)", got)
		}
		if v, a := h.share.pops[0].Load(), h.share.pops[1].Load(); v != 0 || a != 1 {
			t.Fatalf("pops votes %d aggregates %d, want 0 and 1", v, a)
		}
	})
	t.Run("the grant reads the rule's pick under HAVE dispatch", func(t *testing.T) {
		q, h := newShareHaveQueue(64, true, false, &ShareRule{Policy: ShareStrict, Kinds: 2, Kind: testShareKind}, holders)
		for _, p := range []push{{testAggTopic, aRoot, 0}, {testVoteTopic, vRoot, 0}} {
			if err := q.Push(testFrameRPC(p.topic, p.root, p.index, 100+int(p.index)), false); err != nil {
				t.Fatal(err)
			}
		}
		q.queueMu.Lock()
		w := q.hoseWaiterLocked()
		q.queueMu.Unlock()
		// Rarest-first alone would pick a0 (1 holder against v0's 3); strict picks the vote.
		if w.key.kind != 0 {
			t.Fatalf("the waiter's key is kind %d, want the votes' 0", w.key.kind)
		}
		_ = h
	})
	t.Run("an unscoped head goes first", func(t *testing.T) {
		q, _ := newShareHaveQueue(64, false, false, &ShareRule{Policy: ShareStrict, Kinds: 2, Kind: testShareKind}, map[string]int{})
		for _, rpc := range []*RPC{testMsgRPC(testBgTopic, 'g', 100), testFrameRPC(testAggTopic, aRoot, 0, 100), testFrameRPC(testVoteTopic, vRoot, 0, 100)} {
			if err := q.Push(rpc, false); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		out, err := q.Pop(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if out.Publish[0].GetTopic() != testBgTopic {
			t.Fatalf("popped %s first, want the unscoped bg message", out.Publish[0].GetTopic())
		}
		if got := strings.Join(popFrames(t, q, 2), " "); got != "votes:v0 aggs:a0" {
			t.Fatalf("then %q, want votes:v0 aggs:a0", got)
		}
	})
}

// TestHaveProjectionNeedByTopic: need 4 by default, 1 on the votes, fan-in 2. After one frame of a
// vote group is popped, the next of that group is projected complete (2 x 1 >= 1) and dropped; after
// one frame of an aggregate group, the next is not (2 x 1 < 4).
func TestHaveProjectionNeedByTopic(t *testing.T) {
	vRoot, aRoot := strings.Repeat("v", 32), strings.Repeat("a", 32)
	q := newRpcQueue(16)
	q.enableHave(testQueueIndex, true, false)
	q.enableProjection(4, 2, func(topic string) uint32 {
		if topic == testVoteTopic {
			return 1
		}
		return 0
	})
	for _, rpc := range []*RPC{testFrameRPC(testVoteTopic, vRoot, 0, 100), testFrameRPC(testVoteTopic, vRoot, 1, 100),
		testFrameRPC(testAggTopic, aRoot, 0, 100), testFrameRPC(testAggTopic, aRoot, 1, 100)} {
		if err := q.Push(rpc, false); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	var got []string
	for {
		out, err := q.Pop(ctx)
		if err != nil {
			break
		}
		for _, m := range out.Publish {
			got = append(got, testFrameName(m))
		}
	}
	if s := strings.Join(got, " "); s != "votes:v0 aggs:a0 aggs:a1" {
		t.Fatalf("popped %q, want votes:v0 aggs:a0 aggs:a1", s)
	}
	if p := q.projected.Load(); p != 1 {
		t.Fatalf("projected %d, want 1", p)
	}
}

// TestHoseBytesFrames: the byte window on frames under HAVE dispatch. A frame pop is charged its
// wire bytes and returns them on its acknowledgement; a frame the dispatch drops gives its credit
// back.
func TestHoseBytesFrames(t *testing.T) {
	ctx := t.Context()
	root := strings.Repeat("g", 32)
	size := proto.Size(testFrameRPC(testAggTopic, root, 0, 600).Publish[0])
	q, h := newShareHaveQueue(1000, true, true, nil, map[string]int{})
	for _, i := range []byte{0, 1, 2} {
		if err := q.Push(testFrameRPC(testAggTopic, root, i, 600), false); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 { // 0 < 1000 and size < 1000: both go, the second over the window
		if _, err := q.Pop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	inflight := func() int {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.inflight
	}
	if got := inflight(); got != 2*size {
		t.Fatalf("in flight %d, want two frames' %d bytes", got, 2*size)
	}
	done := make(chan struct{})
	go func() {
		_, _ = q.Pop(ctx)
		close(done)
	}()
	waitForWaiters(t, h, 1) // the third waits: no credit open
	q.queueMu.Lock()
	q.hoseAckedLocked(root, []uint32{0}, time.Time{}, nil)
	q.queueMu.Unlock()
	<-done
	if got := inflight(); got != 2*size {
		t.Fatalf("after an acknowledgement and the third pop in flight %d, want %d", got, 2*size)
	}
	// A frame the peer announced meanwhile: the dispatch drops it, and its grant comes back.
	q2, h2 := newShareHaveQueue(100000, true, true, nil, map[string]int{})
	var theirs haveBits
	theirs.Set(5)
	q2.haveTheirs(root, theirs.Bytes())
	for _, i := range []byte{5, 6} {
		if err := q2.Push(testFrameRPC(testAggTopic, root, i, 600), false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := q2.Pop(ctx); err != nil {
		t.Fatal(err)
	}
	h2.mu.Lock()
	got := h2.inflight
	h2.mu.Unlock()
	if got != size {
		t.Fatalf("in flight %d, want the one frame sent, %d bytes", got, size)
	}
}

func TestShareRuleValidate(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  HoseConfig
	}{
		{"a rule without the message window", HoseConfig{Share: &ShareRule{Kinds: 2, Kind: testShareKind}}},
		{"edf without deadlines", HoseConfig{MessageSlots: true, Share: &ShareRule{Policy: ShareEDF, Kinds: 2, Kind: testShareKind}}},
		{"no kinds", HoseConfig{MessageSlots: true, Share: &ShareRule{Kinds: 0, Kind: testShareKind}}},
	} {
		c.cfg.Target, c.cfg.Kp, c.cfg.Init, c.cfg.Min, c.cfg.Max, c.cfg.Timeout = time.Millisecond, 1, 1, 1, 1, time.Second
		if err := WithHoseWindow(c.cfg)(&PubSub{}); err == nil {
			t.Errorf("%s: accepted", c.name)
		}
	}
	frameRule := HoseConfig{FrameSlots: true, Share: &ShareRule{Kinds: 2, Kind: testShareKind},
		Target: time.Millisecond, Kp: 1, Init: 1, Min: 1, Max: 1, Timeout: time.Second}
	if err := WithHoseWindow(frameRule)(&PubSub{}); err != nil {
		t.Errorf("a rule on the frame window: refused: %v", err)
	}
	// With frame classes, in either order.
	gs := &GossipSubRouter{have: newHaveState(testIndex)}
	gs.have.class = func(*pb.Message) int { return 0 }
	if err := WithHoseWindow(frameRule)(&PubSub{rt: gs}); err == nil {
		t.Error("a rule after frame classes: accepted")
	}
	gs = &GossipSubRouter{have: newHaveState(testIndex)}
	gs.have.rarest, gs.have.msgIndex = true, func(*pb.Message) (string, uint32, bool) { return "", 0, false }
	ps := &PubSub{rt: gs}
	if err := WithHoseWindow(frameRule)(ps); err != nil {
		t.Fatal(err)
	}
	if err := WithFrameClass(func(string, string, uint32) int { return 0 })(ps); err == nil {
		t.Error("frame classes after a rule: accepted")
	}
}
