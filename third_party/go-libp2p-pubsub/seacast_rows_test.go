package pubsub

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestSeacastRowsPullOnly is a pull-only type (EAGER false, SERVE_LIMIT 64, ALL_JOINED; the
// rows) on three routers: A publishes 80 cells of one group under a source push degree that
// would push each to its two mesh peers; nothing is pushed (the dispatch turns the pushes into
// offers, counted), B and C pull by index and A serves each 64 and refuses the 65th distinct
// held index at the limit; no arrival at B or C is unsolicited, and a copy sent by hand to C of
// a cell never offered is (the counter's positive control).
func TestSeacastRowsPullOnly(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const topic = "seg/row/1"
		root := strings.Repeat("L", haveRootLen)
		hosts := getDefaultHosts(t, 3)
		params := DefaultGossipSubParams()
		params.IDontWantMessageThreshold = 1
		params.MaxIHaveMessages = 1000 // the IHAVE limits are not under test: every offer asked at once
		psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
			T := &testObjectType{name: "row", params: TypeParams{Eager: false, ServeLimit: 64, AnnounceExtra: AnnounceAllJoined}, topics: []string{topic},
				store: NewMapCellStore(), indexCount: 96, threshold: 48,
				topicOf: func(r string) (string, bool) { return topic, r == root }}
			return []Option{
				WithGossipSubParams(params),
				WithValidateQueueSize(1024),     // 64 answers land at once: the default queue of 32 would drop the rest before validation
				WithPeerOutboundQueueSize(1024), // 80 offers and holdings to a peer in a burst: the default queue of 32 RPCs would drop offers (the harness's Q)
				WithMessageSignaturePolicy(StrictNoSign),
				WithMessageIdFn(seacastTestID),
				WithHaveBitmaps(seacastTestIndex),
				WithPhaseForwarding(func(tp string) bool { return !strings.HasPrefix(tp, "seg/") }, 2),
				WithPhaseSourcePushDegree(2), // a source would push two: the type's rule must win
				WithSeacast([]ObjectType{T}, nil),
			}
		})
		seacastOrdZeroAtEnd(t, psubs)
		for _, ps := range psubs {
			if _, err := ps.Subscribe(topic); err != nil {
				t.Fatal(err)
			}
		}
		connect(t, hosts[0], hosts[1])
		connect(t, hosts[0], hosts[2])
		time.Sleep(2 * time.Second)
		a, c := psubs[0], psubs[2]
		gsA, gsB, gsC := a.rt.(*GossipSubRouter), psubs[1].rt.(*GossipSubRouter), c.rt.(*GossipSubRouter)
		cell := func(i byte) []byte {
			return append([]byte(root+string(rune(i))), bytes.Repeat([]byte{'a' + i%26}, 64)...)
		}
		read := func(gs *GossipSubRouter, f func()) {
			done := make(chan struct{})
			gs.p.eval <- func() { f(); close(done) }
			<-done
		}
		held := func(gs *GossipSubRouter) (n int) {
			read(gs, func() {
				if m := gs.have.mine[root]; m != nil {
					for i := range 96 {
						if m.bits.Has(uint32(i)) {
							n++
						}
					}
				}
			})
			return
		}
		for i := range 80 {
			if err := a.Publish(topic, cell(byte(i))); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(3 * time.Second)
		if n := gsA.seacast.ctr.Pushed.Load(); n != 0 {
			t.Fatalf("A pushed %d on the pull-only topic, want 0", n)
		}
		if n := gsA.seacast.ctr.NonEagerPushesHeld.Load(); n != 160 {
			t.Fatalf("A held %d pushes on the pull-only topic, want 160 (two mesh peers for each of 80 cells under the source's push degree)", n)
		}
		if n := gsA.seacast.ctr.Offered.Load(); n < 160 {
			t.Fatalf("A offered %d, want at least 160", n)
		}
		for _, x := range []struct {
			name string
			gs   *GossipSubRouter
		}{{"B", gsB}, {"C", gsC}} {
			if n := held(x.gs); n != 64 {
				t.Fatalf("%s holds %d cells, want 64 (the serving limit per peer and group)", x.name, n)
			}
			if n := x.gs.seacast.ctr.NonEagerUnsolicited.Load(); n != 0 {
				t.Fatalf("%s counts %d unsolicited arrivals, want 0", x.name, n)
			}
		}
		if n := gsA.seacast.ctr.ServedNonEager.Load(); n != 128 {
			t.Fatalf("A served %d under the pull-only type, want 128 (64 to each peer: the limit's own count)", n)
		}
		// Each peer's asks past its 64 are refused at the limit; how many of the 16 reach A inside
		// the window is the pull discipline's (its hedges and re-drives), so the count is bounded,
		// not exact: at least one refusal per peer, at most the 32 distinct held indices past 64.
		if n := gsA.seacast.ctr.ServeLimited.Load(); n < 2 || n > 32 {
			t.Fatalf("A refused %d asks at the limit, want between 2 and 32", n)
		}
		// The positive control: a cell never offered, sent to C by hand as a push would be.
		tp := topic
		read(gsA, func() { gsA.sendRPC(hosts[2].ID(), rpcWithMessages(&pb.Message{Data: cell(90), Topic: &tp}), false) })
		time.Sleep(time.Second)
		if n := gsC.seacast.ctr.NonEagerUnsolicited.Load(); n != 1 {
			t.Fatalf("C counts %d unsolicited arrivals after the copy sent by hand, want 1", n)
		}
		if n := held(gsC); n != 65 {
			t.Fatalf("C holds %d cells after the copy, want 65 (the copy is still accepted and filled)", n)
		}
		_ = peer.ID("")
	})
}

// TestSeacastCrossAnnounce is the announce on the chunk's other axis (§4.4)
// on three routers with the cross-fill fixture's cells: a column form B publishes is
// cross-filled at A and offered under the row id to D, joined on the row topic alone, which pulls
// the row form from A's store; nothing is pushed on the row topic and D's arrival is solicited.
// With A's own duty on the row type NONE (a role table), A offers nothing and D never learns.
func TestSeacastCrossAnnounce(t *testing.T) {
	for _, dutyNone := range []bool{false, true} {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			const colTopic, rowTopic = "seg/col/0", "seg/row/0"
			hosts := getDefaultHosts(t, 3)
			params := DefaultGossipSubParams()
			params.IDontWantMessageThreshold = 1
			stores := make([]*crossTestStore, 3)
			colCross := func(root string, index uint32) (GroupIndex, string, bool) {
				if root != crossTestColRoot || index > 9 {
					return GroupIndex{}, "", false
				}
				rr := crossTestRowRoot(byte(index))
				return GroupIndex{Root: rr, Index: 0}, rr + string(rune(0)), true
			}
			rowCross := func(root string, index uint32) (GroupIndex, string, bool) {
				r, ok := crossTestRowOf(root)
				if !ok || index != 0 {
					return GroupIndex{}, "", false
				}
				return GroupIndex{Root: crossTestColRoot, Index: uint32(r)}, crossTestColRoot + string(rune(r)), true
			}
			var table *MapRoleTable
			if dutyNone {
				table = &MapRoleTable{Joins: map[peer.ID]map[string]Join{}}
				for i, h := range hosts {
					duty := DutyForward
					if i == 0 {
						duty = DutyNone
					}
					table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestAll, Duty: DutyForward}, "row": {Interest: InterestAll, Duty: duty}}
				}
			}
			psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
				stores[i] = &crossTestStore{}
				col := &testObjectType{name: "col", params: TypeParams{Eager: true, RNode: 3}, topics: []string{colTopic},
					topicOf: func(root string) (string, bool) { return colTopic, root == crossTestColRoot }, cross: colCross}
				row := &testObjectType{name: "row", params: TypeParams{Eager: false, ServeLimit: 64, AnnounceExtra: AnnounceAllJoined}, topics: []string{rowTopic},
					topicOf: func(root string) (string, bool) { _, ok := crossTestRowOf(root); return rowTopic, ok }, cross: rowCross, threshold: 16}
				opts := []Option{
					WithGossipSubParams(params),
					WithMessageSignaturePolicy(StrictNoSign),
					WithMessageIdFn(seacastTestID),
					WithHaveBitmaps(seacastTestIndex),
					WithPhaseForwarding(func(topic string) bool { return !strings.HasPrefix(topic, "seg/") }, 2),
					WithSeacast([]ObjectType{&crossStoreType{col, stores[i]}, &crossStoreType{row, stores[i]}}, nil),
				}
				if table != nil {
					opts = append(opts, WithSeacastRoles(table))
				}
				return opts
			})
			seacastOrdZeroAtEnd(t, psubs)
			a, b, d := psubs[0], psubs[1], psubs[2]
			gsA, gsD := a.rt.(*GossipSubRouter), d.rt.(*GossipSubRouter)
			for i, ps := range psubs {
				for _, topic := range []string{colTopic, rowTopic} {
					if i == 2 && topic == colTopic {
						continue // D: the row topic alone
					}
					if _, err := ps.Subscribe(topic); err != nil {
						t.Fatal(err)
					}
				}
			}
			connect(t, hosts[0], hosts[1]) // A–B: both topics
			connect(t, hosts[0], hosts[2]) // A–D: the row topic
			time.Sleep(2 * time.Second)
			read := func(gs *GossipSubRouter, f func()) {
				done := make(chan struct{})
				gs.p.eval <- func() { f(); close(done) }
				<-done
			}
			holds := func(gs *GossipSubRouter, root string, index uint32) (held bool) {
				read(gs, func() {
					if m := gs.have.mine[root]; m != nil && m.bits.Has(index) {
						held = true
					}
				})
				return
			}
			colForm := func(r byte) []byte { return append([]byte(crossTestColRoot+string(rune(r))), crossTestPayload(r)...) }
			if err := b.Publish(colTopic, colForm(5)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			if !holds(gsA, crossTestRowRoot(5), 0) {
				t.Fatal("A does not hold the cell under the row id")
			}
			if dutyNone {
				if n := gsA.seacast.ctr.CrossAnnounced.Load(); n != 0 {
					t.Fatalf("A with row duty NONE announced %d on the row axis, want 0", n)
				}
				if holds(gsD, crossTestRowRoot(5), 0) {
					t.Fatal("D holds the cell although A announces nothing on the row axis")
				}
				return
			}
			if n := gsA.seacast.ctr.CrossAnnounced.Load(); n != 1 {
				t.Fatalf("A announced %d on the row axis, want 1 (D; B is the sender)", n)
			}
			if !holds(gsD, crossTestRowRoot(5), 0) {
				t.Fatal("D did not pull the row form after A's offer")
			}
			if n := gsA.seacast.ctr.ServedFromStore.Load(); n != 1 {
				t.Fatalf("A served %d from the store, want 1 (the row form)", n)
			}
			if n := gsA.seacast.ctr.ServedNonEager.Load(); n != 1 {
				t.Fatalf("A served %d under the pull-only type, want 1", n)
			}
			if n := gsD.seacast.ctr.NonEagerUnsolicited.Load(); n != 0 {
				t.Fatalf("D counts %d unsolicited arrivals, want 0 (its pull)", n)
			}
			if n := gsA.seacast.ctr.NonEagerPushesHeld.Load(); n != 0 {
				t.Fatalf("A held %d pushes, want 0 (nothing to push: the row form was never dispatched)", n)
			}
			if !holds(gsD, crossTestColRoot, 5) {
				t.Fatal("D does not hold the cell under the column id after the row form (the cross back)")
			}
		})
	}
}
