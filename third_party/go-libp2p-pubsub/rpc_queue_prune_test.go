package pubsub

import (
	"context"
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"google.golang.org/protobuf/proto"
)

// TestRpcQueuePruneUnwanted is WithIDontWantPrunesQueue's queue half: an IDONTWANT for a message
// removes its queued copies, whole RPCs and from a multi-message RPC alike, leaves the rest in
// order, keeps an RPC that also carries control or a subscription, and keeps the byte accounting
// and the cancelled count right.
func TestRpcQueuePruneUnwanted(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		q := newRpcQueue(32)
		msg := func(id string) *pb.Message { return &pb.Message{Data: []byte(id)} }
		idOf := func(m *pb.Message) checksum { return computeChecksum(string(m.GetData())) }
		push := func(rpc *RPC) {
			rpc.size = proto.Size(&rpc.RPC)
			if err := q.Push(rpc, false); err != nil {
				t.Fatal(err)
			}
		}
		a := &RPC{RPC: pb.RPC{Publish: []*pb.Message{msg("a")}}}
		b := &RPC{RPC: pb.RPC{Publish: []*pb.Message{msg("b")}}}
		ab := &RPC{RPC: pb.RPC{Publish: []*pb.Message{msg("a"), msg("b")}}}
		withCtl := &RPC{RPC: pb.RPC{Publish: []*pb.Message{msg("a")},
			Control: &pb.ControlMessage{Ihave: []*pb.ControlIHave{{MessageIDs: []string{"x"}}}}}}
		topic, yes := "t", true
		withSub := &RPC{RPC: pb.RPC{Publish: []*pb.Message{msg("a")},
			Subscriptions: []*pb.RPC_SubOpts{{Topicid: &topic, Subscribe: &yes}}}}
		for _, r := range []*RPC{a, b, ab, withCtl, withSub} {
			push(r)
		}
		before := q.QueuedBytes()

		if n := q.pruneUnwanted(map[checksum]struct{}{computeChecksum("a"): {}}, idOf); n != 4 {
			t.Fatalf("removed %d copies of a, want 4", n)
		}
		if got := q.cancelled.Load(); got != 4 {
			t.Fatalf("cancelled %d, want 4", got)
		}
		if q.QueuedBytes() >= before {
			t.Fatalf("queued bytes %d not below %d", q.QueuedBytes(), before)
		}
		var popped []*RPC
		for range 4 {
			r, err := q.Pop(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			popped = append(popped, r)
		}
		if q.queue.Len() != 0 {
			t.Fatalf("%d RPCs left, want 0", q.queue.Len())
		}
		if popped[0] != b || len(popped[1].Publish) != 1 || string(popped[1].Publish[0].GetData()) != "b" {
			t.Fatalf("wrong order or content after the prune")
		}
		if len(popped[2].Publish) != 0 || len(popped[2].Control.GetIhave()) != 1 {
			t.Fatalf("the RPC with control lost its control or kept the message")
		}
		if len(popped[3].Publish) != 0 || len(popped[3].Subscriptions) != 1 {
			t.Fatalf("the RPC with a subscription lost it or kept the message")
		}
		if len(ab.Publish) != 2 {
			t.Fatalf("the prune mutated a shared RPC")
		}
		if q.QueuedBytes() != 0 {
			t.Fatalf("queued bytes %d after draining, want 0", q.QueuedBytes())
		}
	})
}
