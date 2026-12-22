package pubsub

import (
	"math/rand/v2"
	"slices"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// --- The repair sample (protocol-v2 §4.6's repair_verdict and ask_custodian; R5, an option) ---
//
// After a verified claim and a passed member check, a member samples the repair: S1 cells of the
// row it lacks, each asked of a custodian of the cell's column that is not a claimant, then, after
// SAMPLE_WAIT, at most L1 of them missing ends the duty; otherwise the sample is extended to S2
// cells containing the first (IncrementalDAS), and so on; a lost cell is re-asked of another
// custodian when REPAIR_REASK is on, the last step waiting once more for its re-asks; more than the
// last step's L missing rebuilds. TypeParams.RepairSample nil: the option is off.

// SampleStep is one step of REPAIR_SAMPLE: S cells sampled in all, at most L of them missing.
type SampleStep struct{ S, L int }

const (
	seacastRepaired uint8 = iota
	seacastAsked
	seacastNotRepaired
)

// seacastRSample is one group's repair sample.
type seacastRSample struct {
	cells []uint32
	step  int
	final bool
	asked map[uint32]map[peer.ID]bool
}

// seacastRepairVerdict is repair_verdict(g). Router goroutine.
func (gs *GossipSubRouter) seacastRepairVerdict(T ObjectType, root string, g *seacastGroup) uint8 {
	sc := gs.seacast
	p := T.Params()
	steps := p.RepairSample
	if g.rsample == nil {
		g.rsample = &seacastRSample{asked: map[uint32]map[peer.ID]bool{}}
	}
	rs := g.rsample
	ask := sc.askCustodian
	if ask == nil {
		ask = gs.seacastAskCustodian
	}
	if k := rs.step; k > 0 {
		var lost []uint32
		for _, i := range rs.cells {
			if !gs.seacastHeld(root, i) {
				lost = append(lost, i)
			}
		}
		if len(lost) <= steps[k-1].L {
			sc.ctr.SampleRepaired.Add(1)
			return seacastRepaired // at most L_k of S_k missing: the repair followed
		}
		if k == len(steps) && rs.final {
			sc.ctr.SampleNotRepaired.Add(1)
			return seacastNotRepaired // the last re-asks were waited for
		}
		var reasked []uint32
		if p.RepairReask {
			for _, i := range lost {
				if ask(T, root, i, rs) {
					reasked = append(reasked, i) // a silent custodian is not a missing repair
				}
			}
		}
		if k == len(steps) {
			if len(reasked) == 0 {
				sc.ctr.SampleNotRepaired.Add(1)
				return seacastNotRepaired
			}
			rs.final = true
			sc.ctr.SampleAsked.Add(1) // every ASKED verdict counted, as the toy's (node.py:403)
			return seacastAsked       // the last step: one more wait, for the re-asks only
		}
	}
	want := steps[rs.step].S - len(rs.cells) // extend the sample, never a fresh one
	var cands []uint32
	for i := range T.IndexCount(root) {
		idx := uint32(i) // lint:ignore uintcast -- an index below the group's count.
		if !gs.seacastHeld(root, idx) && !slices.Contains(rs.cells, idx) {
			cands = append(cands, idx)
		}
	}
	rand.Shuffle(len(cands), func(a, b int) { cands[a], cands[b] = cands[b], cands[a] })
	for _, i := range cands {
		if want == 0 {
			break
		}
		if ask(T, root, i, rs) {
			rs.cells = append(rs.cells, i)
			want--
		}
	}
	rs.step++
	if len(rs.cells) == 0 {
		sc.ctr.SampleNothing.Add(1) // no cell to sample: the draft's REPAIRED, counted apart (f6)
		return seacastRepaired
	}
	sc.ctr.SampleAsked.Add(1)
	return seacastAsked
}

// seacastAskCustodian is ask_custodian(g, i): cell i of the row, of a custodian of its column (by
// interest, among the column type's links) not yet asked for it and not a claimant; an expired
// column is not asked for. An ordinary-lane WANT with no promise (f4: the writer opens none for
// it). Router goroutine.
func (gs *GossipSubRouter) seacastAskCustodian(T ObjectType, root string, i uint32, rs *seacastRSample) bool {
	sc := gs.seacast
	other, _, ok := T.Cross(root, i)
	if !ok {
		return false
	}
	if expired, _ := gs.seacastRootState(other.Root); expired {
		return false
	}
	T2 := gs.seacastRepairType(other.Root)
	if T2 == nil {
		return false
	}
	topic, placed := T2.TopicOf(other.Root)
	if !placed {
		return false
	}
	claimants := gs.seacastClaimants(root)
	var qs []peer.ID
	for _, q := range gs.seacastLinksOf(T2) {
		if slices.Contains(claimants, q) || rs.asked[i][q] {
			continue
		}
		if want := gs.seacastInterestOfPeerT(q, T2, other.Root, topic); want != nil && want.Has(other.Index) {
			qs = append(qs, q)
		}
	}
	if len(qs) == 0 {
		return false
	}
	q := qs[rand.IntN(len(qs))]
	if rs.asked[i] == nil {
		rs.asked[i] = map[peer.ID]bool{}
	}
	rs.asked[i][q] = true
	mid := encodeWantV2(other.Root, other.Index, false, 0)
	if sc.probeAsks == nil {
		sc.probeAsks = map[string]struct{}{}
	}
	sc.probeAsks[mid] = struct{}{} // past stop_pull, no promise at write (f4)
	sc.registerAsk(other.Root, other.Index, q)
	gs.sendRPC(q, rpcWithControl(nil, nil, []*pb.ControlIWant{{MessageIDs: []string{mid}}}, nil, nil, nil), false)
	sc.ctr.SampleCellsAsked.Add(1)
	return true
}
