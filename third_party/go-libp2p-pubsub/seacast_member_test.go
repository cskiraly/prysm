package pubsub

import (
	"context"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// TestSeacastMemberCheck is owed_missing (protocol-v2 §4.6, R5, the member check) on two axes: a row
// whose cell c lies in column group c; the node custodies column 1 only. A missing cell of the row
// is owed when its column is in the node's custody and only then; once held it is owed no more.
func TestSeacastMemberCheck(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rowRoot := strings.Repeat("R", haveRootLen)
		colRoot := func(c uint32) string { return strings.Repeat(string(rune('a'+c)), haveRootLen) }
		hosts := getDefaultHosts(t, 1)
		self := hosts[0].ID()
		table := &MapRoleTable{Joins: map[peer.ID]map[string]Join{self: {
			"row": {Interest: InterestAll, Duty: DutyForward},
			"col": {Interest: InterestDerived, CustodyCount: 1, Duty: DutyForward},
		}}, IDs: map[peer.ID]NodeID{self: {1}}}
		row := &testObjectType{name: "row", topics: []string{"seg/row"}, store: NewMapCellStore(), indexCount: 4, threshold: 2,
			topicOf: func(r string) (string, bool) { return "seg/row", r == rowRoot },
			cross: func(r string, i uint32) (GroupIndex, string, bool) {
				return GroupIndex{Root: colRoot(i), Index: 0}, colRoot(i) + "\x00", r == rowRoot
			}}
		col := &testObjectType{name: "col", topics: []string{"seg/col/0", "seg/col/1", "seg/col/2", "seg/col/3"}, store: NewMapCellStore(), indexCount: 4,
			topicOf: func(r string) (string, bool) {
				for c := uint32(0); c < 4; c++ {
					if r == colRoot(c) {
						return "seg/col/" + string(rune('0'+c)), true
					}
				}
				return "", false
			},
			derived: func(r string, _ NodeID, _ Join) ([]uint32, bool) { return nil, r == colRoot(1) }}
		psubs := getGossipsubsOptFn(ctx, hosts, func(int, host.Host) []Option {
			return []Option{WithMessageSignaturePolicy(StrictNoSign), WithMessageIdFn(seacastTestID), WithHaveBitmaps(seacastTestIndex),
				WithPhaseForwarding(func(tp string) bool { return !strings.HasPrefix(tp, "seg/") }, 2),
				WithSeacast([]ObjectType{row, col}, nil), WithSeacastRoles(table), WithSeacastMachine()}
		})
		seacastOrdZeroAtEnd(t, psubs)
		gs := psubs[0].rt.(*GossipSubRouter)
		run := func(f func()) {
			done := make(chan struct{})
			gs.p.eval <- func() { f(); close(done) }
			<-done
		}
		hold := func(i uint32) {
			e := gs.have.mine[rowRoot]
			if e == nil {
				e = &haveEntry{}
				gs.have.mine[rowRoot] = e
			}
			e.bits.Set(i)
		}
		var owedAll, owedOther, owedNone bool
		run(func() {
			hold(0)
			hold(3)
			owedAll = gs.seacastOwedMissing(row, rowRoot) // lacks 1 (custody) and 2 (not)
			hold(1)
			owedOther = gs.seacastOwedMissing(row, rowRoot) // lacks 2 only, outside custody
			hold(2)
			owedNone = gs.seacastOwedMissing(row, rowRoot)
		})
		if !owedAll || owedOther || owedNone {
			t.Fatalf("owed: lacking a custody cell %v (want true), lacking only a cell outside custody %v (want false), lacking nothing %v (want false)", owedAll, owedOther, owedNone)
		}
	})
}
