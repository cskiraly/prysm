package pubsub

import (
	"context"
	"reflect"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p-pubsub/timecache"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestExpireMessages: a message past its deadline leaves the cache, the promises, the pending
// control and the queues, is refused at ingress and by the writer, and a live one is untouched.
func TestExpireMessages(t *testing.T) {
	topic := "t"
	p := peer.ID("peer")
	gs := &GossipSubRouter{mcache: NewMessageCache(3, 5), gossipTracer: newGossipTracer(),
		gossip: map[peer.ID][]*pb.ControlIHave{}, control: map[peer.ID]*pb.ControlMessage{}}
	q := newRpcQueue(16)
	ps := &PubSub{rt: gs, seenMessages: timecache.NewTimeCache(time.Minute), idGen: newMsgIdGenerator(),
		peers: map[peer.ID]*rpcQueue{p: q}, eval: make(chan func())}
	gs.p = ps
	ps.idGen.Default = func(m *pb.Message) string { return string(m.Data) }
	gs.mcache.SetMsgIdFn(ps.idGen.ID)
	dead := &pb.Message{Data: []byte("dead"), Topic: &topic}
	live := &pb.Message{Data: []byte("live"), Topic: &topic}
	gs.mcache.Put(&Message{Message: dead})
	gs.mcache.Put(&Message{Message: live})
	gs.gossipTracer.promises["dead"] = map[peer.ID]time.Time{p: time.Now()}
	gs.gossipTracer.peerPromises[p] = map[string]struct{}{"dead": {}}
	gs.control[p] = &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{"dead", "x"}}}}
	mixed := rpcWithControl([]*pb.Message{dead, live}, []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{"dead", "live"}}},
		[]*pb.ControlIWant{{MessageIDs: []string{"dead"}}}, nil, nil, nil)
	mixed.size = 1
	only := rpcWithMessages(dead)
	only.size = 1
	for _, r := range []*RPC{mixed, only} {
		if err := q.Push(r, false); err != nil {
			t.Fatal(err)
		}
	}
	if ps.expiredMsg(&Message{Message: dead}) || ps.expiry.on.Load() {
		t.Fatal("nothing is expired before the first expiry")
	}
	f0, i0, c0, pr0 := ExpiredQueuedFrames.Load(), ExpiredQueuedIDs.Load(), ExpiredCached.Load(), ExpiredPromises.Load()

	ps.expireIDs([]string{"dead"})

	if _, ok := gs.mcache.Get("dead"); ok {
		t.Fatal("the cache must not answer an IWANT for an expired message")
	}
	if _, ok := gs.mcache.Get("live"); !ok {
		t.Fatal("a live message stays in the cache")
	}
	if ids := gs.mcache.GetGossipIDs(topic); !reflect.DeepEqual(ids, []string{"live"}) {
		t.Fatalf("gossip must offer only the live message, got %v", ids)
	}
	if len(gs.gossipTracer.promises) != 0 || len(gs.gossipTracer.peerPromises) != 0 {
		t.Fatal("the promise for an expired message must be void")
	}
	if ids := gs.control[p].Iwant[0].MessageIDs; !reflect.DeepEqual(ids, []string{"x"}) {
		t.Fatalf("pending control keeps only live ids, got %v", ids)
	}
	if !ps.seenMessage("dead") || ps.seenMessage("live") {
		t.Fatal("an expired id is marked seen (no IWANT for its IHAVE); a live one is not")
	}
	if !ps.expiredMsg(&Message{Message: &pb.Message{Data: []byte("dead"), Topic: &topic}}) ||
		ps.expiredMsg(&Message{Message: &pb.Message{Data: []byte("live"), Topic: &topic}}) {
		t.Fatal("a copy of the expired message is refused at ingress, a live one is not")
	}
	out, err := q.Pop(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Publish) != 1 || out.Publish[0] != live || !reflect.DeepEqual(out.Control.Ihave[0].MessageIDs, []string{"live"}) ||
		len(out.Control.Iwant) != 0 {
		t.Fatalf("the queued RPC keeps only the live frame and ids, got %v", out)
	}
	if len(mixed.Publish) != 2 {
		t.Fatal("a queued RPC is shared: it must be copied, not changed")
	}
	if len(q.queue.priority)+len(q.queue.normal) != 0 {
		t.Fatal("an RPC of the expired frame alone leaves the queue")
	}
	if d := [4]int64{ExpiredQueuedFrames.Load() - f0, ExpiredQueuedIDs.Load() - i0, ExpiredCached.Load() - c0, ExpiredPromises.Load() - pr0}; d != [4]int64{2, 3, 1, 1} {
		t.Fatalf("counters (queued frames, queued ids, cached, promises): got %v, want [2 3 1 1]", d)
	}
	w0 := ExpiredWriterFrames.Load()
	if ps.expireWrite(rpcWithMessages(&pb.Message{Data: []byte("dead"), Topic: &topic})) != nil || ExpiredWriterFrames.Load()-w0 != 1 {
		t.Fatal("the writer drops a frame that reached it after expiry, and counts it")
	}
	if r := rpcWithMessages(live); ps.expireWrite(r) != r {
		t.Fatal("the writer leaves an RPC without expired content as it is")
	}
}
