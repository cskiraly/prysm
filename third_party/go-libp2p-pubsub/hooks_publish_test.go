package pubsub

import (
	"context"
	"strings"
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// A topic the hooks claim is theirs to publish: the router's Publish and PublishBatch leave its
// messages alone, here a SEACAST type's on the same topic, whose source state and accept would
// otherwise open on them. A message on another topic still takes the path (the positive control).
func TestHooksClaimedPublishLeft(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		claimed, other := "seg/col/0", "seg/col/1"
		T := &testObjectType{name: "col", params: TypeParams{Eager: true, RNode: 2}, topics: []string{claimed, other}}
		hb := &recHooks{topics: map[string]bool{claimed: true}}
		hosts := getDefaultHosts(t, 1)
		ps := getGossipsub(ctx, hosts[0],
			WithMessageIdFn(seacastTestID),
			WithHaveBitmaps(seacastTestIndex),
			WithPhaseForwarding(func(topic string) bool { return topic != claimed && topic != other }, 2),
			WithSeacast([]ObjectType{T}, nil),
			WithRouterHooks(hb))
		gs := ps.rt.(*GossipSubRouter)
		msg := func(topic string, root byte, index byte) *Message {
			data := append([]byte(strings.Repeat(string(root), haveRootLen)+string(index)), strings.Repeat("x", 64)...)
			return &Message{Message: &pb.Message{Topic: &topic, Data: data}, ReceivedFrom: hosts[0].ID()}
		}
		loop := func(f func()) {
			done := make(chan struct{})
			ps.eval <- func() { f(); close(done) }
			<-done
		}
		batch := func(msgs ...*Message) {
			gs.PublishBatch(msgs, &BatchPublishOptions{Strategy: &RoundRobinMessageIDScheduler{}})
		}
		ctr := gs.seacast.ctr

		loop(func() {
			gs.Publish(msg(claimed, 'a', 0))
			batch(msg(claimed, 'b', 0), msg(claimed, 'b', 1))
		})
		loop(func() {
			if n := ctr.Accepted.Load(); n != 0 {
				t.Errorf("accepted %d of the claimed topic's publications, want 0", n)
			}
			if n := len(gs.seacast.origin); n != 0 {
				t.Errorf("source state open for %d groups of the claimed topic, want 0", n)
			}
		})

		loop(func() {
			gs.Publish(msg(other, 'c', 0))
			batch(msg(claimed, 'd', 0), msg(other, 'e', 0))
		})
		loop(func() {
			if n := ctr.Accepted.Load(); n != 1 {
				t.Errorf("accepted %d publications, want 1: the other topic's Publish", n)
			}
			for _, root := range []byte{'a', 'b', 'd'} {
				if gs.seacast.origin[strings.Repeat(string(root), haveRootLen)] != nil {
					t.Errorf("source state open for the claimed topic's group %c", root)
				}
			}
			for _, root := range []byte{'c', 'e'} {
				if gs.seacast.origin[strings.Repeat(string(root), haveRootLen)] == nil {
					t.Errorf("no source state for the other topic's group %c", root)
				}
			}
		})
	})
}
