package pubsub

import (
	"context"
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// The queue's count of the RPCs queued with a receipt (OutboundStat's HookSends, HookReceipts and
// HookPending): an RPC is pending from its push until the writer fires its receipt, a queue that
// closes fires the receipts of those it holds, an RPC without a receipt counts for nothing, and one
// that leaves the queue without reaching the writer shows as sent with no receipt and not pending.
func TestHooksReceiptCounts(t *testing.T) {
	q := newRpcQueue(16)
	fired := 0
	withReceipt := func() *RPC {
		return &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{}}, done: func(error) { fired++ }}
	}
	check := func(when string, sends, receipts, pending int64) {
		t.Helper()
		s := q.outboundStat()
		if s.HookSends != sends || s.HookReceipts != receipts || s.HookPending != pending {
			t.Fatalf("%s: sends %d receipts %d pending %d, want %d %d %d", when, s.HookSends, s.HookReceipts, s.HookPending, sends, receipts, pending)
		}
	}
	// The writer's part (comm.go): the write, then the receipt, then its count.
	write := func(rpc *RPC) {
		if rpc.done != nil {
			rpc.done(nil)
			q.hookWritten.Add(1)
		}
	}
	ctx := context.Background()

	if err := q.Push(&RPC{RPC: pb.RPC{Control: &pb.ControlMessage{}}}, false); err != nil {
		t.Fatal(err)
	}
	if err := q.Push(withReceipt(), false); err != nil {
		t.Fatal(err)
	}
	check("two queued, one with a receipt", 1, 0, 1)
	for range 2 {
		rpc, err := q.Pop(ctx)
		if err != nil {
			t.Fatal(err)
		}
		check("popped, not yet written", 1, 0, 1)
		write(rpc)
	}
	check("both written", 1, 1, 0)

	// An RPC taken out of the queue past the writer, as a drop at dispatch would: sent, no receipt,
	// not pending.
	if err := q.UrgentPush(withReceipt(), false); err != nil {
		t.Fatal(err)
	}
	q.queueMu.Lock()
	q.queue.Pop()
	q.queueMu.Unlock()
	check("one dropped past the writer", 2, 1, 0)

	// The queue closes with one queued: its receipt fires.
	if err := q.Push(withReceipt(), false); err != nil {
		t.Fatal(err)
	}
	q.Close()
	check("closed with one queued", 3, 2, 0)
	if fired != 2 {
		t.Fatalf("receipts fired %d, want 2", fired)
	}
}
