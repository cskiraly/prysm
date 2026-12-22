package pubsub

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestPhaseAnnounceAllJoined checks the option end to end and its selection. A source feeds one
// relay, the relay's other peers are leaves joined to the topic and connected to it alone, and
// heartbeat gossip is off, so a leaf outside the relay's mesh can learn of a message only from the
// relay's offer at forward time. Without the option such leaves are never reached; with it every
// leaf is. Then, inside the relay's router: the offers go to the joined peers outside the mesh only,
// leaving out one known to hold the message, and a link filter does not narrow them (it colours mesh
// links; a peer outside the mesh is in no push relation).
func TestPhaseAnnounceAllJoined(t *testing.T) {
	const (
		leaves = 20
		msgs   = 10
	)
	run := func(t *testing.T, all bool) (reached int) {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hosts := getDefaultHosts(t, leaves+2)
			params := DefaultGossipSubParams()
			params.Dlazy = 0
			params.GossipFactor = 0
			psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
				opts := []Option{WithGossipSubParams(params), WithPhaseForwarding(func(string) bool { return true }, 2)}
				if all {
					opts = append(opts, WithPhaseAnnounceAllJoined())
				}
				return opts
			})
			subs := make([]*Subscription, len(psubs))
			for i, ps := range psubs {
				s, err := ps.Subscribe("t")
				if err != nil {
					t.Fatal(err)
				}
				subs[i] = s
			}
			connect(t, hosts[0], hosts[1])
			for _, h := range hosts[2:] {
				connect(t, hosts[1], h)
			}
			time.Sleep(2 * time.Second)

			for i := range msgs {
				if err := psubs[0].Publish("t", fmt.Appendf(nil, "msg %d", i)); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(2 * time.Second)
			for _, s := range subs[2:] {
				rctx, rcancel := context.WithTimeout(ctx, 10*time.Millisecond)
				if _, err := s.Next(rctx); err == nil {
					reached++
				}
				rcancel()
			}

			if !all {
				return
			}
			// The selection, on the relay's own router: every joined peer outside the mesh but the
			// sender, less one marked as a holder, whatever the link filter says of the others.
			ps := psubs[1]
			gs := ps.rt.(*GossipSubRouter)
			done := make(chan struct{})
			ps.eval <- func() {
				defer close(done)
				mesh, joined := gs.mesh["t"], gs.p.topics["t"]
				var outside []peer.ID
				for p := range joined {
					if _, in := mesh[p]; !in && p != hosts[0].ID() {
						outside = append(outside, p)
					}
				}
				slices.Sort(outside)
				if len(outside) < 2 {
					t.Errorf("only %d joined peers outside the relay's mesh, want at least 2", len(outside))
					return
				}
				const mid = "probe"
				csum := computeChecksum(mid)
				held := outside[0]
				gs.markUnwanted(held, csum)
				gs.linkFilter = func(_, _ peer.ID, _ string) bool { return false }
				defer func() { gs.linkFilter = nil }()
				got := gs.phaseForward.joinedOffers(gs, mid, csum, mesh, joined, hosts[0].ID(), hosts[0].ID())
				want := outside[1:]
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Errorf("offers %v, want the %d joined peers outside the mesh less the holder, the filter ignored", got, len(want))
				}
			}
			<-done
		})
		return reached
	}

	mesh, all := run(t, false), run(t, true)
	dhi := DefaultGossipSubParams().Dhi
	t.Logf("leaves reached with heartbeat gossip off: mesh-scoped announce %d, all joined %d of %d (Dhi %d)", mesh, all, leaves, dhi)
	if mesh >= leaves {
		t.Fatalf("mesh-scoped announce reached all %d leaves; the topology no longer isolates the leaves outside the relay's mesh", leaves)
	}
	if all != leaves {
		t.Fatalf("announce to all joined reached %d of %d leaves", all, leaves)
	}
}

// TestPhaseAnnounceAllJoinedExcludesMeshless checks the exclusion in both option orders: the
// meshless phase moves the push off the mesh, which announce to all joined must not.
func TestPhaseAnnounceAllJoinedExcludesMeshless(t *testing.T) {
	for _, order := range [][]Option{
		{WithPhaseAnnounceAllJoined(), WithPhaseMeshless(0)},
		{WithPhaseMeshless(0), WithPhaseAnnounceAllJoined()},
	} {
		ps := &PubSub{rt: &GossipSubRouter{phaseForward: &phaseForwarding{}}}
		var err error
		for _, opt := range order {
			if err = opt(ps); err != nil {
				break
			}
		}
		if err == nil {
			t.Fatal("announce to all joined and the meshless phase were accepted together")
		}
	}
}
