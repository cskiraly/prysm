package pubsub

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The cross-fill fixture's cells: one column (root crossTestColRoot, topic seg/col/0) whose cell
// at index r is index 0 of row r (root crossTestRowRoot(r), every row on topic seg/row/0). A
// form's data is root ‖ index ‖ payload, as seacastTestID reads it, so the column form of the
// cell (c = 0, r) is colRoot ‖ r ‖ payload and the row form rowRoot(r) ‖ 0 ‖ payload.
var crossTestColRoot = strings.Repeat("c", haveRootLen)

func crossTestRowRoot(r byte) string { return strings.Repeat("r", haveRootLen-1) + string(rune('0'+r)) }

func crossTestRowOf(root string) (byte, bool) {
	if len(root) != haveRootLen || root[0] != 'r' {
		return 0, false
	}
	return root[haveRootLen-1] - '0', true
}

func crossTestPayload(r byte) []byte { return bytes.Repeat([]byte{'a' + r}, 64) }

// crossTestStore is the fixture's cell store shared by the two types: the canonical cell once
// under (column, row), answered under either root as that axis's form (the harness's store for
// the rows does the same with the stub proof over the row prefix).
type crossTestStore struct {
	mu    sync.Mutex
	cells map[[2]uint32][]byte
	puts  int
}

func (s *crossTestStore) key(root string, index uint32) ([2]uint32, string, bool) {
	if root == crossTestColRoot {
		return [2]uint32{0, index}, "seg/col/0", true
	}
	if r, ok := crossTestRowOf(root); ok {
		return [2]uint32{index, uint32(r)}, "seg/row/0", true
	}
	return [2]uint32{}, "", false
}

func (s *crossTestStore) Put(_ string, _ uint32, msg *Message) {
	data := msg.GetData()
	if len(data) < haveRootLen+1 {
		return
	}
	k, _, ok := s.key(string(data[:haveRootLen]), uint32(data[haveRootLen]))
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cells == nil {
		s.cells = map[[2]uint32][]byte{}
	}
	s.cells[k] = bytes.Clone(data[haveRootLen+1:])
	s.puts++
}

func (s *crossTestStore) Get(root string, index uint32) (*Message, bool) {
	k, topic, ok := s.key(root, index)
	if !ok {
		return nil, false
	}
	s.mu.Lock()
	payload, held := s.cells[k]
	s.mu.Unlock()
	if !held {
		return nil, false
	}
	data := append([]byte(root+string(rune(index))), payload...)
	return &Message{Message: &pb.Message{Data: data, Topic: &topic}}, true
}

func (s *crossTestStore) held() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.cells)
}

// crossTestValidator counts a node's validations per topic and index and rejects the indices told.
type crossTestValidator struct {
	mu     sync.Mutex
	calls  map[string]map[uint32]int
	reject map[uint32]bool
}

func (v *crossTestValidator) fn(topic string) func(context.Context, peer.ID, *Message) ValidationResult {
	return func(_ context.Context, _ peer.ID, msg *Message) ValidationResult {
		data := msg.GetData()
		if len(data) < haveRootLen+1 {
			return ValidationReject
		}
		root, index := string(data[:haveRootLen]), uint32(data[haveRootLen])
		// The cell's canonical row, whichever form carries it: the column form's index is the row.
		row := index
		if r, ok := crossTestRowOf(root); ok {
			row = uint32(r)
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		if v.calls == nil {
			v.calls = map[string]map[uint32]int{}
		}
		if v.calls[topic] == nil {
			v.calls[topic] = map[uint32]int{}
		}
		v.calls[topic][row]++
		if v.reject[row] {
			return ValidationReject
		}
		return ValidationAccept
	}
}

func (v *crossTestValidator) count(topic string, row uint32) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls[topic][row]
}

// TestSeacastCrossFill is the fill on the chunk's other axis (§4.2, R4)
// on five routers: A, B, E and F run both types on both topics, D the row topic
// alone (the column type registered, not joined). A cell published by B in its column form is
// held by A under both ids and served under the row id as the row form to D's ask (the store's
// form, the message cache never had it); D's acceptance of the row form fills its column group
// too (the cross back), and the row form D forwards is a duplicate at E, acknowledged and not
// validated again (the alias). A cell A's column validator rejects is rejected under its row id
// too. A row form that waits at F's closed row gate is resolved by the column form's acceptance
// (one acceptance, nothing released at the header), and the column form of a cell held through
// its row form is a duplicate at A. A standing row WANT registered before the column arrival is
// served at it, with the row form.
func TestSeacastCrossFill(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const colTopic, rowTopic = "seg/col/0", "seg/row/0"
		hosts := getDefaultHosts(t, 5)
		params := DefaultGossipSubParams()
		params.IDontWantMessageThreshold = 1
		stores := make([]*crossTestStore, 5)
		vals := make([]*crossTestValidator, 5)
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
		psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
			stores[i] = &crossTestStore{}
			vals[i] = &crossTestValidator{reject: map[uint32]bool{}}
			// Both types announce nothing here (ANNOUNCE_EXTRA NONE): this fixture is the fill's
			// mechanics, and the cross-fill's offer on the other axis has its own
			// (TestSeacastCrossAnnounce); with offers on, a peer on both axes pulls the row form
			// while the column push is on its way to it, a cost the design carries, and the pulls
			// below would not be the ones named. The row type pushes in this fixture (Eager), so
			// that a copy reaches a holder of the other form; the rows' pull-only discipline is
			// step 2's fixture.
			col := &testObjectType{name: "col", params: TypeParams{Eager: true, RNode: 3, AnnounceExtra: AnnounceNone}, topics: []string{colTopic}, store: nil,
				topicOf: func(root string) (string, bool) { return colTopic, root == crossTestColRoot }, cross: colCross}
			row := &testObjectType{name: "row", params: TypeParams{Eager: true, RNode: 3, AnnounceExtra: AnnounceNone}, topics: []string{rowTopic}, store: nil,
				topicOf: func(root string) (string, bool) { _, ok := crossTestRowOf(root); return rowTopic, ok }, cross: rowCross, threshold: 16,
				gateClosed: i == 4}
			return []Option{
				WithGossipSubParams(params),
				WithMessageSignaturePolicy(StrictNoSign), // the store's forms carry no signature, as the harness's cells do not
				WithMessageIdFn(seacastTestID),
				WithHaveBitmaps(seacastTestIndex),
				WithPhaseForwarding(func(topic string) bool { return !strings.HasPrefix(topic, "seg/") }, 2),
				WithSeacast([]ObjectType{&crossStoreType{col, stores[i]}, &crossStoreType{row, stores[i]}}, nil),
			}
		})
		seacastOrdZeroAtEnd(t, psubs)
		a, b, d, e, f := psubs[0], psubs[1], psubs[2], psubs[3], psubs[4]
		gsA, gsB, gsD, gsE, gsF := a.rt.(*GossipSubRouter), b.rt.(*GossipSubRouter), d.rt.(*GossipSubRouter), e.rt.(*GossipSubRouter), f.rt.(*GossipSubRouter)
		for i, ps := range psubs {
			for _, topic := range []string{colTopic, rowTopic} {
				if i == 2 && topic == colTopic {
					continue // D: the row topic alone
				}
				if err := ps.RegisterTopicValidator(topic, vals[i].fn(topic)); err != nil {
					t.Fatal(err)
				}
				if _, err := ps.Subscribe(topic); err != nil {
					t.Fatal(err)
				}
			}
		}
		connect(t, hosts[0], hosts[1]) // A–B: both topics
		connect(t, hosts[0], hosts[2]) // A–D: the row topic
		connect(t, hosts[0], hosts[3]) // A–E: both
		connect(t, hosts[2], hosts[3]) // D–E: the row topic
		connect(t, hosts[2], hosts[4]) // D–F: the row topic
		connect(t, hosts[1], hosts[4]) // B–F: both
		time.Sleep(2 * time.Second)
		read := func(gs *GossipSubRouter, f func()) {
			done := make(chan struct{})
			gs.p.eval <- func() { f(); close(done) }
			<-done
		}
		holds := func(gs *GossipSubRouter, root string, index uint32) (held bool, id string) {
			read(gs, func() {
				if m := gs.have.mine[root]; m != nil && m.bits.Has(index) {
					held = true
				}
				if ids := gs.have.mids[root]; ids != nil {
					id = ids.ids[index]
				}
			})
			return
		}
		colForm := func(r byte) []byte { return append([]byte(crossTestColRoot+string(rune(r))), crossTestPayload(r)...) }
		rowForm := func(r byte) []byte {
			return append([]byte(crossTestRowRoot(r)+string(rune(0))), crossTestPayload(r)...)
		}
		hostA := hosts[0].ID()

		// 1. B publishes cell (0, 5) in its column form: A accepts it, holds it under both ids with
		// the row form's id learned, and files the cell once; B's own publication fills both axes too;
		// D, on the row topic alone, learns A's row holding.
		if err := b.Publish(colTopic, colForm(5)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := vals[0].count(colTopic, 5); n != 1 {
			t.Fatalf("A validated the column form %d times, want 1", n)
		}
		if held, id := holds(gsA, crossTestRowRoot(5), 0); !held || id != crossTestRowRoot(5)+string(rune(0)) {
			t.Fatalf("A under the row id after the column arrival: held %v id %q", held, id)
		}
		if held, _ := holds(gsA, crossTestColRoot, 5); !held {
			t.Fatal("A does not hold the cell under the column id")
		}
		if n := stores[0].held(); n != 1 {
			t.Fatalf("A's store holds %d cells, want 1 (the canonical cell once)", n)
		}
		if n := gsA.seacast.ctr.CrossFilled.Load(); n != 1 {
			t.Fatalf("A cross-filled %d, want 1", n)
		}
		if held, _ := holds(gsB, crossTestRowRoot(5), 0); !held {
			t.Fatal("B's own publication did not fill its row group")
		}
		var dSees bool
		read(gsD, func() { dSees = gs_peerHolds(gsD, hostA, crossTestRowRoot(5), 0) })
		if !dSees {
			t.Fatal("D did not learn A's row holding of (row 5, 0)")
		}

		// 2. D asks A for (row 5, 0) by index: A answers from the store with the row form (the
		// cache never had it); D validates it once on the row topic, accepts it, and fills its column
		// group too. D's forward of the row form does not reach E, whose row holding D has (the
		// dispatch's cancel), so a copy is sent to E by hand, as a sender that missed the holding
		// would: at E, which holds the cell through the column form, it is a duplicate, acknowledged
		// and not validated.
		if !d.SeacastWant(hostA, crossTestRowRoot(5), 0, false, 0) {
			t.Fatal("D's WANT not sent")
		}
		time.Sleep(time.Second)
		if n := gsA.seacast.ctr.ServedFromStore.Load(); n != 1 {
			t.Fatalf("A served %d from the store, want 1 (the row form)", n)
		}
		if n := vals[2].count(rowTopic, 5); n != 1 {
			t.Fatalf("D validated the row form %d times, want 1", n)
		}
		if held, id := holds(gsD, crossTestColRoot, 5); !held || id != crossTestColRoot+string(rune(5)) {
			t.Fatalf("D under the column id after the row arrival: held %v id %q (the cross back)", held, id)
		}
		if n := gsD.seacast.ctr.CrossFilled.Load(); n != 1 {
			t.Fatalf("D cross-filled %d, want 1", n)
		}
		force := func(from *GossipSubRouter, to peer.ID, topic string, data []byte) {
			tp := topic
			read(from, func() { from.sendRPC(to, rpcWithMessages(&pb.Message{Data: data, Topic: &tp}), false) })
		}
		force(gsD, hosts[3].ID(), rowTopic, rowForm(5))
		time.Sleep(time.Second)
		if n := vals[3].count(rowTopic, 5); n != 0 {
			t.Fatalf("E validated the row form %d times, want 0 (the alias is seen)", n)
		}
		if n := gsE.seacast.ctr.DupAcked.Load(); n < 1 {
			t.Fatalf("E acknowledged %d duplicates, want at least 1 (the row form of a cell it holds)", n)
		}
		if n := gsE.seacast.ctr.CrossDupEager.Load() + gsE.seacast.ctr.CrossDupNonEager.Load(); n != 1 {
			t.Fatalf("E counts %d cross-axis duplicates, want 1 (the row copy of a cell filled through the column form)", n)
		}
		if n := gsE.seacast.ctr.CrossFilled.Load(); n != 1 {
			t.Fatalf("E cross-filled %d, want 1 (the column arrival alone)", n)
		}

		// 3. A rejects cell (0, 6)'s column form: the row form's id is rejected with it.
		vals[0].reject[6] = true
		if err := b.Publish(colTopic, colForm(6)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		var rejectedAlias bool
		read(gsA, func() { _, rejectedAlias = gsA.seacast.rejected[crossTestRowRoot(6)+string(rune(0))] })
		if !rejectedAlias || gsA.seacast.ctr.CrossRejected.Load() != 1 {
			t.Fatalf("A's rejection of the column form did not reject the row form's id (alias rejected %v, counter %d)", rejectedAlias, gsA.seacast.ctr.CrossRejected.Load())
		}
		if held, _ := holds(gsA, crossTestRowRoot(6), 0); held {
			t.Fatal("A holds a rejected cell under its row id")
		}

		// 4. D publishes cell (0, 7) in its row form: F keeps it pending (its row gate is closed), A
		// accepts it and fills its column group. B then publishes the column form: at F accepted, and
		// the pending row copy is resolved by it, so the header's validation releases nothing and the
		// row form is never validated at F; a copy sent to A by hand (B has A's column holding and
		// pushes nothing itself) is a duplicate, not validated.
		if err := d.Publish(rowTopic, rowForm(7)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := f.SeacastPending(); n != 1 {
			t.Fatalf("F keeps %d copies pending, want 1 (the row form at its closed gate)", n)
		}
		if n := vals[0].count(rowTopic, 7); n != 1 {
			t.Fatalf("A validated the row form of (0, 7) %d times, want 1", n)
		}
		if held, _ := holds(gsA, crossTestColRoot, 7); !held {
			t.Fatal("A does not hold cell (0, 7) under the column id after its row form")
		}
		if err := b.Publish(colTopic, colForm(7)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		dupsA := gsA.seacast.ctr.DupAcked.Load()
		force(gsB, hostA, colTopic, colForm(7))
		time.Sleep(time.Second)
		if n := vals[0].count(colTopic, 7); n != 0 {
			t.Fatalf("A validated the column form of (0, 7) %d times, want 0 (a duplicate of the row form)", n)
		}
		if n := gsA.seacast.ctr.DupAcked.Load(); n != dupsA+1 {
			t.Fatalf("A acknowledged %d duplicates after the column copy, want %d", n, dupsA+1)
		}
		if n := gsA.seacast.ctr.CrossDupEager.Load(); n != 1 {
			t.Fatalf("A counts %d cross-axis duplicates of the eager type, want 1 (the column copy of a cell filled through the row form)", n)
		}
		if n := vals[4].count(colTopic, 7); n != 1 {
			t.Fatalf("F validated the column form of (0, 7) %d times, want 1", n)
		}
		if n := f.SeacastPending(); n != 0 {
			t.Fatalf("F keeps %d copies pending after the column form's acceptance, want 0", n)
		}
		if held, _ := holds(gsF, crossTestRowRoot(7), 0); !held {
			t.Fatal("F does not hold cell (0, 7) under the row id after the column form")
		}
		f.SeacastHeaderValidated([]string{crossTestRowRoot(7)})
		time.Sleep(time.Second)
		if n := vals[4].count(rowTopic, 7); n != 0 {
			t.Fatalf("F validated the row form of (0, 7) %d times, want 0 (resolved by the column form)", n)
		}

		// 5. A standing row WANT registered before the column arrival: D asks A for (row 8, 0) while
		// A holds nothing of it; B publishes the column form; A's fill on the row axis serves D the
		// row form (the standing service, ahead of any offer).
		if !d.SeacastWant(hostA, crossTestRowRoot(8), 0, true, 0) {
			t.Fatal("D's standing WANT not sent")
		}
		time.Sleep(time.Second)
		if n := gsA.seacast.ctr.StandingKept.Load(); n != 1 {
			t.Fatalf("A keeps %d standing requests, want 1", n)
		}
		if err := b.Publish(colTopic, colForm(8)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := gsA.seacast.ctr.StandingServed.Load(); n != 1 {
			t.Fatalf("A served %d standing requests, want 1 (the row form at the column's arrival)", n)
		}
		if n := vals[2].count(rowTopic, 8); n != 1 {
			t.Fatalf("D validated the row form of (0, 8) %d times, want 1", n)
		}
		if held, _ := holds(gsD, crossTestColRoot, 8); !held {
			t.Fatal("D does not hold cell (0, 8) under the column id after the served row form")
		}
		_ = gsB
	})
}

// crossStoreType gives a testObjectType the fixture's shared store (Store returns an interface,
// and a nil *MapCellStore would be a non-nil interface).
type crossStoreType struct {
	*testObjectType
	s *crossTestStore
}

func (c *crossStoreType) Store() CellStore { return c.s }

// gs_peerHolds is havePeerHolds read on the router goroutine (the caller's eval).
func gs_peerHolds(gs *GossipSubRouter, p peer.ID, root string, index uint32) bool {
	return gs.havePeerHolds(p, root, index)
}
