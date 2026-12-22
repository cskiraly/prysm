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

// seacastAskCell is n routers on one owned topic with the gate open, the pull discipline (a 200 ms
// window), promises and parks (k = 1, a 400 ms promise), the offer table, v0.5's retry and the
// request ledger, which counts the asks per peer. Every host is connected to the last one, the
// asker.
type seacastAskCell struct {
	pubsubs []*PubSub
	hosts   []host.Host
	breaks  atomic.Int64
	parks   atomic.Int64
}

func newSeacastAskCell(t *testing.T, n int) *seacastAskCell {
	t.Helper()
	c := &seacastAskCell{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.hosts = getDefaultHosts(t, n)
	params := DefaultGossipSubParams()
	params.IDontWantMessageThreshold = 1
	c.pubsubs = getGossipsubsOptFn(ctx, c.hosts, func(i int, h host.Host) []Option {
		T := &testObjectType{name: "col", params: TypeParams{Eager: true, RNode: 2}, topics: []string{"seg/col/0"}, store: NewMapCellStore()}
		return []Option{
			WithGossipSubParams(params),
			WithMessageIdFn(seacastTestID),
			WithHaveBitmaps(seacastTestIndex),
			WithPhaseForwarding(func(topic string) bool { return topic != "seg/col/0" }, 2),
			WithIWantDiscipline(200 * time.Millisecond),
			WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, &c.breaks, &c.parks),
			WithIHaveParkPerGroup(nil),
			WithOfferTable(nil),
			WithRequestObservation(),
			WithSpecV05(SpecV05{LastResort: true, Expiry: true, CloseWithConn: true}, nil),
			WithSeacast([]ObjectType{T}, nil),
		}
	})
	for _, ps := range c.pubsubs {
		if _, err := ps.Subscribe("seg/col/0"); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n-1; i++ {
		connect(t, c.hosts[i], c.hosts[n-1])
	}
	time.Sleep(2 * time.Second)
	return c
}

func (c *seacastAskCell) gs(i int) *GossipSubRouter { return c.pubsubs[i].rt.(*GossipSubRouter) }

// offer sends, from router i to the asker, an IHAVE naming mid.
func (c *seacastAskCell) offer(i int, mid string) {
	topic := "seg/col/0"
	to := c.hosts[len(c.hosts)-1].ID()
	gs := c.gs(i)
	done := make(chan struct{})
	gs.p.eval <- func() {
		gs.sendRPC(to, rpcWithControl(nil, []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{mid}}}, nil, nil, nil, nil), false)
		close(done)
	}
	<-done
	time.Sleep(50 * time.Millisecond)
}

// asksTo counts the asker's asks of mid to peer p, from the request ledger.
func (c *seacastAskCell) asksTo(mid string, p peer.ID) int {
	gs := c.gs(len(c.hosts) - 1)
	n := 0
	done := make(chan struct{})
	gs.p.eval <- func() {
		if r := gs.reqLedger[mid]; r != nil {
			for _, a := range r.Asks {
				if a.Peer == p {
					n++
				}
			}
		}
		close(done)
	}
	<-done
	return n
}

// TestSeacastNoSecondAskOfAPeer: A offers a cell it never serves and B asks it once. A's second
// offer draws no second ask, and the retry after the 200 ms window, with A's promise still open,
// asks nobody (it looks again later) where the code before the rule asked A again. Once the
// promise breaks A is parked and the last resort asks it once more, a new ask after the first closed.
func TestSeacastNoSecondAskOfAPeer(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		root := strings.Repeat("a", haveRootLen)
		c := newSeacastAskCell(t, 2) // A = 0, B = 1
		mid := root + string(byte(9))
		A := c.hosts[0].ID()
		ctrB := c.gs(1).seacast.ctr
		c.offer(0, mid)
		if n := c.asksTo(mid, A); n != 1 {
			t.Fatalf("after A's offer: %d asks to A, want 1", n)
		}
		c.offer(0, mid) // A offers again while B's ask of it is open
		if n := c.asksTo(mid, A); n != 1 || ctrB.AskOutstanding.Load() != 1 {
			t.Fatalf("after A's second offer: %d asks to A, passed over %d; want 1 1", n, ctrB.AskOutstanding.Load())
		}
		time.Sleep(200 * time.Millisecond) // past the ask window (at about 300 ms), the promise (400 ms) still open
		if n := c.asksTo(mid, A); n != 1 || ctrB.RetryDeferred.Load() < 1 {
			t.Fatalf("after the window with A's promise open: %d asks to A, retries deferred %d; want 1 and >= 1", n, ctrB.RetryDeferred.Load())
		}
		time.Sleep(2 * time.Second) // the promise breaks, A is parked, the last resort asks it once more
		if n := c.asksTo(mid, A); n != 2 || c.breaks.Load() < 1 || c.parks.Load() != 1 {
			t.Fatalf("after the promise broke: %d asks to A, breaks %d, parks %d; want 2, >= 1, 1", n, c.breaks.Load(), c.parks.Load())
		}
	})
}

// TestSeacastRetryPicksFreeAnnouncer: with A's ask open, C's later offer is not asked for inside
// the window, and the retry after it asks C, not A.
func TestSeacastRetryPicksFreeAnnouncer(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		root := strings.Repeat("b", haveRootLen)
		c := newSeacastAskCell(t, 3) // A = 0, C = 1, B = 2
		mid := root + string(byte(9))
		A, C := c.hosts[0].ID(), c.hosts[1].ID()
		c.offer(0, mid)
		c.offer(1, mid)
		if a, cc := c.asksTo(mid, A), c.asksTo(mid, C); a != 1 || cc != 0 {
			t.Fatalf("inside the window: asks to A %d, to C %d; want 1 0", a, cc)
		}
		time.Sleep(200 * time.Millisecond)
		if a, cc := c.asksTo(mid, A), c.asksTo(mid, C); a != 1 || cc != 1 {
			t.Fatalf("after the window: asks to A %d, to C %d; want 1 1", a, cc)
		}
	})
}
