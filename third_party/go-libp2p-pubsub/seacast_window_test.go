package pubsub

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// seacastWindowCell is two routers on one owned topic, every root of slots placed by the type, B's
// validator counting its calls; A publishes, B is read.
type seacastWindowCell struct {
	a, b       *PubSub
	gsA, gsB   *GossipSubRouter
	stores     []*MapCellStore
	validated  atomic.Int64
	hosts      []host.Host
	breaks     atomic.Int64
	parks      atomic.Int64
	withPull   bool
	pubsubs    []*PubSub
	cancelFunc context.CancelFunc
}

func newSeacastWindowCell(t *testing.T, slots map[string]uint64, withPull bool) *seacastWindowCell {
	t.Helper()
	c := &seacastWindowCell{withPull: withPull}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancelFunc = cancel
	t.Cleanup(cancel)
	c.stores = make([]*MapCellStore, 2)
	c.hosts = getDefaultHosts(t, 2)
	params := DefaultGossipSubParams()
	params.IDontWantMessageThreshold = 1
	c.pubsubs = getGossipsubsOptFn(ctx, c.hosts, func(i int, h host.Host) []Option {
		c.stores[i] = NewMapCellStore()
		T := &testObjectType{name: "col", params: TypeParams{Eager: true, RNode: 2}, topics: []string{"seg/col/0"}, store: c.stores[i], slots: slots}
		opts := []Option{
			WithGossipSubParams(params),
			WithMessageIdFn(seacastTestID),
			WithHaveBitmaps(seacastTestIndex),
			WithPhaseForwarding(func(topic string) bool { return topic != "seg/col/0" }, 2),
		}
		if withPull {
			// The pull discipline, promises and parks, the offer table and v0.5's retry and expiry,
			// as the harness's cells run them: what the window has to drop.
			opts = append(opts,
				WithIWantDiscipline(200*time.Millisecond),
				WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, &c.breaks, &c.parks),
				WithIHaveParkPerGroup(nil),
				WithOfferTable(nil),
			)
		}
		opts = append(opts, WithSeacast([]ObjectType{T}, nil))
		if withPull {
			opts = append(opts, WithSpecV05(SpecV05{LastResort: true, Expiry: true, CloseWithConn: true}, nil))
		}
		return opts
	})
	c.a, c.b = c.pubsubs[0], c.pubsubs[1]
	c.gsA, c.gsB = c.a.rt.(*GossipSubRouter), c.b.rt.(*GossipSubRouter)
	if err := c.b.RegisterTopicValidator("seg/col/0", func(context.Context, peer.ID, *Message) ValidationResult {
		c.validated.Add(1)
		return ValidationAccept
	}); err != nil {
		t.Fatal(err)
	}
	for _, ps := range c.pubsubs {
		if _, err := ps.Subscribe("seg/col/0"); err != nil {
			t.Fatal(err)
		}
	}
	connect(t, c.hosts[0], c.hosts[1])
	time.Sleep(2 * time.Second)
	return c
}

func (c *seacastWindowCell) read(gs *GossipSubRouter, f func()) {
	done := make(chan struct{})
	gs.p.eval <- func() { f(); close(done) }
	<-done
}

func seacastCell(root string, index byte) []byte {
	return append([]byte(root+string(index)), []byte(strings.Repeat("x", 64))...)
}

// TestSeacastWindowRefusesBeforeValidation: at B's slot 5 with a window of 2, a chunk of a group at
// slot 3 is refused at admission (B's validator never runs, nothing is held); one at slot 4 is
// validated and filled; one at slot 9 is ignored as a chunk of a future slot and makes no state,
// and is admitted once B's slot reaches 9.
func TestSeacastWindowRefusesBeforeValidation(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		r3, r4, r9 := strings.Repeat("3", haveRootLen), strings.Repeat("4", haveRootLen), strings.Repeat("9", haveRootLen)
		c := newSeacastWindowCell(t, map[string]uint64{r3: 3, r4: 4, r9: 9}, false)
		ctrB := c.gsB.seacast.ctr
		c.b.SeacastAdvanceSlot(5)
		if s, ok := c.b.SeacastSlot(); !ok || s != 5 {
			t.Fatalf("B's slot %d %v, want 5 true", s, ok)
		}

		if err := c.a.Publish("seg/col/0", seacastCell(r3, 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		var held int
		c.read(c.gsB, func() { held = c.stores[1].Len() })
		// Refused at admission, before Preprocess: not an arrival, never validated, nothing held.
		if ctrB.ExpiredDropped.Load() != 1 || c.validated.Load() != 0 || held != 0 || ctrB.Arrived.Load() != 0 {
			t.Fatalf("a chunk of slot 3 at slot 5: expired-dropped %d, validated %d, held %d, arrived %d; want 1 0 0 0", ctrB.ExpiredDropped.Load(), c.validated.Load(), held, ctrB.Arrived.Load())
		}
		c.read(c.gsB, func() {
			if m := c.gsB.have.mine[r3]; m != nil {
				t.Errorf("B made holdings for a group out of the window")
			}
		})

		if err := c.a.Publish("seg/col/0", seacastCell(r4, 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		c.read(c.gsB, func() { held = c.stores[1].Len() })
		if c.validated.Load() != 1 || held != 1 || ctrB.Accepted.Load() != 1 {
			t.Fatalf("a chunk of slot 4 at slot 5: validated %d, held %d, accepted %d; want 1 1 1", c.validated.Load(), held, ctrB.Accepted.Load())
		}

		if err := c.a.Publish("seg/col/0", seacastCell(r9, 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		c.read(c.gsB, func() { held = c.stores[1].Len() })
		if ctrB.Future.Load() != 1 || c.validated.Load() != 1 || held != 1 {
			t.Fatalf("a chunk of slot 9 at slot 5: future %d, validated %d, held %d; want 1 1 1", ctrB.Future.Load(), c.validated.Load(), held)
		}
		c.read(c.gsB, func() {
			if m := c.gsB.have.mine[r9]; m != nil {
				t.Errorf("B made holdings for a group of a future slot")
			}
		})

		c.b.SeacastAdvanceSlot(9)
		if err := c.a.Publish("seg/col/0", seacastCell(r9, 2)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		c.read(c.gsB, func() { held = c.stores[1].Len() })
		if c.validated.Load() != 2 || held != 2 || ctrB.Accepted.Load() != 2 || ctrB.Future.Load() != 1 {
			t.Fatalf("a chunk of slot 9 at slot 9: validated %d, held %d, accepted %d, future %d; want 2 2 2 1", c.validated.Load(), held, ctrB.Accepted.Load(), ctrB.Future.Load())
		}
	})
}

// TestSeacastWindowTombstone: a group the application expires at slot 5 leaves a tombstone that keeps
// its later copies out; when B's slot reaches 6 the window has passed the group's slot 4, the
// tombstone goes, and the window keeps the group out from then on.
func TestSeacastWindowTombstone(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		r4 := strings.Repeat("4", haveRootLen)
		c := newSeacastWindowCell(t, map[string]uint64{r4: 4}, false)
		ctrB := c.gsB.seacast.ctr
		c.b.SeacastAdvanceSlot(5)
		if err := c.a.Publish("seg/col/0", seacastCell(r4, 1)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if ctrB.Accepted.Load() != 1 {
			t.Fatalf("accepted %d, want 1", ctrB.Accepted.Load())
		}
		c.b.SeacastExpire([]string{r4})
		time.Sleep(100 * time.Millisecond)
		if n := c.b.SeacastTombstones(); n != 1 {
			t.Fatalf("tombstones after the expiry %d, want 1", n)
		}
		if err := c.a.Publish("seg/col/0", seacastCell(r4, 2)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if ctrB.ExpiredDropped.Load() != 1 || c.validated.Load() != 1 {
			t.Fatalf("a copy after the expiry: expired-dropped %d, validated %d; want 1 1", ctrB.ExpiredDropped.Load(), c.validated.Load())
		}

		c.b.SeacastAdvanceSlot(6)
		time.Sleep(100 * time.Millisecond)
		if n := c.b.SeacastTombstones(); n != 0 || ctrB.TombstonesDropped.Load() != 1 {
			t.Fatalf("tombstones once the window passed slot 4: %d (dropped %d), want 0 (1)", n, ctrB.TombstonesDropped.Load())
		}
		if err := c.a.Publish("seg/col/0", seacastCell(r4, 3)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if ctrB.ExpiredDropped.Load() != 2 || c.validated.Load() != 1 || ctrB.WindowExpired.Load() != 0 {
			t.Fatalf("a copy after the tombstone went: expired-dropped %d, validated %d, window-expired %d; want 2 1 0", ctrB.ExpiredDropped.Load(), c.validated.Load(), ctrB.WindowExpired.Load())
		}
	})
}

// TestSeacastWindowMonotone: the node's slot never goes back; and WithSeacastLimits sets the window
// after WithSeacast, refusing a zero window or an order without the path.
func TestSeacastWindowMonotone(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		c := newSeacastWindowCell(t, map[string]uint64{}, false)
		c.b.SeacastAdvanceSlot(7)
		c.b.SeacastAdvanceSlot(5)
		s, ok := c.b.SeacastSlot()
		if !ok || s != 7 || c.gsB.seacast.ctr.SlotRegress.Load() != 1 {
			t.Fatalf("slot %d %v, regressions %d; want 7 true 1", s, ok, c.gsB.seacast.ctr.SlotRegress.Load())
		}
		if err := WithSeacastLimits(SeacastLimits{PendingPerPeer: 8, LiveWindow: 3})(c.b); err != nil {
			t.Fatal(err)
		}
		var lim SeacastLimits
		c.read(c.gsB, func() { lim = c.gsB.seacast.limits })
		if lim.PendingPerPeer != 8 || lim.LiveWindow != 3 {
			t.Fatalf("limits %+v, want pending 8 window 3", lim)
		}
		if err := WithSeacastLimits(SeacastLimits{PendingPerPeer: 8})(c.b); err == nil {
			t.Fatal("a zero window was accepted")
		}
	})
}

// TestSeacastWindowDropsPullState: B has asked A for a chunk A announced and never serves (the
// promise open, the offer recorded). When B's slot moves so the group's slot leaves the window, the
// group's pull state goes at once: the promise's deadline and the retry fire on nothing (no break,
// no park, no new ask), and the offer is gone. The control, without the advance: the promise breaks.
func TestSeacastWindowDropsPullState(t *testing.T) {
	for _, advance := range []bool{false, true} {
		synctestTest(t, func(t *testing.T) {
			r4 := strings.Repeat("4", haveRootLen)
			c := newSeacastWindowCell(t, map[string]uint64{r4: 4}, true)
			ctrB := c.gsB.seacast.ctr
			c.b.SeacastAdvanceSlot(5)
			mid := r4 + string(byte(5))
			topic := "seg/col/0"
			peerB := c.hosts[1].ID()
			// A's offer of a cell it does not hold, as an IHAVE.
			c.read(c.gsA, func() {
				c.gsA.sendRPC(peerB, rpcWithControl(nil, []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{mid}}}, nil, nil, nil, nil), false)
			})
			time.Sleep(100 * time.Millisecond)
			var asked, promised, offered bool
			c.read(c.gsB, func() {
				_, asked = c.gsB.iwantAsked[mid]
				_, promised = c.gsB.iwantPromised[mid][c.hosts[0].ID()]
				_, offered = c.gsB.offerTable[mid]
			})
			if !asked || !promised || !offered {
				t.Fatalf("after A's offer: asked %v promised %v offered %v, want all true", asked, promised, offered)
			}
			if advance {
				c.b.SeacastAdvanceSlot(6) // slot 4 leaves the window
				time.Sleep(10 * time.Millisecond)
				if ctrB.WindowExpired.Load() != 1 {
					t.Fatalf("window-expired %d, want 1", ctrB.WindowExpired.Load())
				}
			}
			time.Sleep(2 * time.Second) // past the promise (400 ms), the retry and a heartbeat
			c.read(c.gsB, func() {
				_, asked = c.gsB.iwantAsked[mid]
				_, promised = c.gsB.iwantPromised[mid][c.hosts[0].ID()]
				_, offered = c.gsB.offerTable[mid]
			})
			if advance {
				if c.breaks.Load() != 0 || c.parks.Load() != 0 || asked || promised || offered {
					t.Fatalf("after the window passed: breaks %d parks %d asked %v promised %v offered %v; want 0 0 false false false", c.breaks.Load(), c.parks.Load(), asked, promised, offered)
				}
			} else if c.breaks.Load() < 1 || c.parks.Load() != 1 {
				// The promise breaks and A is parked (k = 1); the last resort then asks the parked
				// announcer once more and that promise breaks too, so breaks are at least one.
				t.Fatalf("control, no advance: breaks %d parks %d, want >= 1 and 1", c.breaks.Load(), c.parks.Load())
			}
		})
	}
}
