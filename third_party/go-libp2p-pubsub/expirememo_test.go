package pubsub

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"strings"
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// expireMemoWorld is one router with queues to several peers, holding frames and ids of many
// groups, built the same way for the same seed.
type expireMemoWorld struct {
	gs    *GossipSubRouter
	peers []peer.ID
	calls int // the id function's calls
	roots []string
}

func newExpireMemoWorld(seed int64, groups, chunks, npeers, rpcs int) *expireMemoWorld {
	w := &expireMemoWorld{}
	rng := rand.New(rand.NewSource(seed))
	topic := "t"
	index := func(mid string) (string, uint32, bool) {
		if len(mid) != haveRootLen+1 {
			return "", 0, false
		}
		return mid[:haveRootLen], uint32(mid[haveRootLen]), true
	}
	ps := &PubSub{idGen: newMsgIdGenerator(), peers: map[peer.ID]*rpcQueue{}}
	ps.idGen.Default = func(m *pb.Message) string { w.calls++; return string(m.Data) }
	w.gs = &GossipSubRouter{p: ps, have: newHaveState(index), v05: &specV05{ctr: &SpecV05Counters{}}}
	var frames []*pb.Message
	for g := 0; g < groups; g++ {
		root := fmt.Sprintf("%0*d", haveRootLen, g)
		w.roots = append(w.roots, root)
		for c := 0; c < chunks; c++ {
			frames = append(frames, &pb.Message{Data: []byte(root + string(rune('a'+c))), Topic: &topic})
		}
	}
	pick := func(n int) []*pb.Message {
		var out []*pb.Message
		for i := 0; i < n; i++ {
			out = append(out, frames[rng.Intn(len(frames))])
		}
		return out
	}
	ids := func(n int) []string {
		var out []string
		for _, m := range pick(n) {
			out = append(out, string(m.Data))
		}
		return out
	}
	// Some RPCs are queued to several peers, as a queued RPC is shared across peers.
	var shared []*RPC
	for i := 0; i < rpcs/2; i++ {
		r := rpcWithControl(pick(1+rng.Intn(4)), []*pb.ControlIHave{{TopicID: &topic, MessageIDs: ids(rng.Intn(6))}},
			[]*pb.ControlIWant{{MessageIDs: ids(rng.Intn(3))}}, nil, nil, nil)
		r.size = 100 + rng.Intn(1000)
		shared = append(shared, r)
	}
	for i := 0; i < npeers; i++ {
		p := peer.ID(fmt.Sprintf("peer%d", i))
		w.peers = append(w.peers, p)
		q := newRpcQueue(10 * rpcs)
		ps.peers[p] = q
		for j := 0; j < rpcs; j++ {
			var r *RPC
			if j%2 == 0 {
				r = shared[rng.Intn(len(shared))]
			} else {
				r = rpcWithControl(pick(rng.Intn(5)), []*pb.ControlIHave{{TopicID: &topic, MessageIDs: ids(rng.Intn(6))}},
					nil, nil, nil, nil)
				r.size = 100 + rng.Intn(1000)
			}
			var err error
			if rng.Intn(5) == 0 {
				err = q.UrgentPush(r, false)
			} else {
				err = q.RankedPush(r, rng.Intn(3), false)
			}
			if err != nil {
				panic(err)
			}
		}
		q.owedAnswers = append(q.owedAnswers, pick(rng.Intn(8))...)
	}
	return w
}

// dump is everything the expiry can change in the queues, in order.
func (w *expireMemoWorld) dump() string {
	var b strings.Builder
	rpc := func(r *RPC) {
		fmt.Fprintf(&b, " rpc size %d urgent %v:", r.size, r.urgent)
		for _, m := range r.Publish {
			fmt.Fprintf(&b, " f%q", m.Data)
		}
		for _, ih := range r.GetControl().GetIhave() {
			fmt.Fprintf(&b, " ihave%q", ih.GetMessageIDs())
		}
		for _, iw := range r.GetControl().GetIwant() {
			fmt.Fprintf(&b, " iwant%q", iw.GetMessageIDs())
		}
	}
	for _, p := range w.peers {
		q := w.gs.p.peers[p]
		fmt.Fprintf(&b, "%s bytes %d owed", p, q.queuedBytes)
		for _, m := range q.owedAnswers {
			fmt.Fprintf(&b, " %q", m.Data)
		}
		b.WriteString("\n priority")
		for _, r := range q.queue.priority {
			rpc(r)
		}
		b.WriteString("\n normal")
		for _, e := range q.queue.normal {
			fmt.Fprintf(&b, " rank %d key %v", e.rank, e.key)
			rpc(e.rpc)
		}
		b.WriteString("\n")
	}
	var tomb []string
	for r, n := range w.gs.have.tomb {
		tomb = append(tomb, fmt.Sprintf("%s:%d", r, n))
	}
	sort.Strings(tomb)
	fmt.Fprintf(&b, "tomb %v expired %d discards %d\n", tomb, w.gs.v05.ctr.Expired.Load(), w.gs.v05.ctr.ExpiredDiscards.Load())
	return b.String()
}

// TestExpireGroupMemoSame: expiring many groups with one memo of the frames' ids (expireIDs) leaves
// the queues, the tombstones and the counters exactly as expiring them one by one without it
// (the heartbeat's expireGroup, the code before the memo), and computes each frame's id once.
func TestExpireGroupMemoSame(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		a := newExpireMemoWorld(seed, 40, 3, 6, 60)
		b := newExpireMemoWorld(seed, 40, 3, 6, 60)
		if a.dump() != b.dump() {
			t.Fatal("the two worlds differ before expiry")
		}
		frames := map[*pb.Message]bool{}
		for _, q := range b.gs.p.peers {
			for _, m := range q.owedAnswers {
				frames[m] = true
			}
			for _, r := range q.queue.priority {
				for _, m := range r.Publish {
					frames[m] = true
				}
			}
			for _, e := range q.queue.normal {
				for _, m := range e.rpc.Publish {
					frames[m] = true
				}
			}
		}
		a.calls, b.calls = 0, 0
		memo := make(map[*pb.Message]string)
		for i, root := range a.roots {
			if i%3 == 2 { // two groups of three expire, one lives
				continue
			}
			a.gs.expireGroup(root)
			b.gs.expireGroupMemo(root, memo)
		}
		da, db := a.dump(), b.dump()
		if da != db {
			t.Fatalf("seed %d: the memo changed the outcome\nwithout:\n%s\nwith:\n%s", seed, da, db)
		}
		if a.gs.v05.ctr.ExpiredDiscards.Load() == 0 || !reflect.DeepEqual(len(memo), len(frames)) || b.calls != len(frames) {
			t.Fatalf("seed %d: discards %d; memo %d ids, %d id calls, for %d distinct frames (without the memo %d calls)",
				seed, a.gs.v05.ctr.ExpiredDiscards.Load(), len(memo), b.calls, len(frames), a.calls)
		}
		if seed == 1 {
			t.Logf("seed 1: %d groups expired, %d discards; id calls %d without the memo, %d with it (%d distinct frames)",
				a.gs.v05.ctr.Expired.Load(), a.gs.v05.ctr.ExpiredDiscards.Load(), a.calls, b.calls, len(frames))
		}
	}
}
