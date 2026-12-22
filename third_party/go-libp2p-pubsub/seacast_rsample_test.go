package pubsub

import (
	"strings"
	"testing"
)

// TestSeacastRepairVerdict is repair_verdict's step logic (protocol-v2 §4.6, R5),
// with ask_custodian stood in for: REPAIR_SAMPLE (3, 1), (6, 2) over a group of 8 the node lacks.
func TestSeacastRepairVerdict(t *testing.T) {
	root := strings.Repeat("r", haveRootLen)
	setup := func(reask bool, asks func(i uint32, rs *seacastRSample) bool) (*GossipSubRouter, ObjectType, *seacastGroup) {
		gs := &GossipSubRouter{have: newHaveState(seacastTestIndex)}
		gs.seacast = &seacast{ctr: &SeacastCounters{}}
		gs.seacast.askCustodian = func(_ ObjectType, _ string, i uint32, rs *seacastRSample) bool { return asks(i, rs) }
		T := &testObjectType{name: "row", indexCount: 8, threshold: 4,
			params: TypeParams{RepairSample: []SampleStep{{3, 1}, {6, 2}}, RepairReask: reask}}
		return gs, T, &seacastGroup{}
	}
	hold := func(gs *GossipSubRouter, idx ...uint32) {
		e := gs.have.mine[root]
		if e == nil {
			e = &haveEntry{}
			gs.have.mine[root] = e
		}
		for _, i := range idx {
			e.bits.Set(i)
		}
	}
	always := func(uint32, *seacastRSample) bool { return true }
	t.Run("the first step passes with at most L1 missing", func(t *testing.T) {
		gs, T, g := setup(false, always)
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastAsked || len(g.rsample.cells) != 3 {
			t.Fatalf("first call: %d with %d cells, want ASKED with 3", v, len(g.rsample.cells))
		}
		hold(gs, g.rsample.cells[0], g.rsample.cells[1])
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastRepaired {
			t.Fatalf("one of three missing: %d, want REPAIRED", v)
		}
	})
	t.Run("the extension contains the first sample, and passes at L2", func(t *testing.T) {
		gs, T, g := setup(false, always)
		gs.seacastRepairVerdict(T, root, g)
		first := append([]uint32(nil), g.rsample.cells...)
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastAsked || len(g.rsample.cells) != 6 {
			t.Fatalf("three missing of three: %d with %d cells, want ASKED, the sample extended to 6", v, len(g.rsample.cells))
		}
		for k, i := range first {
			if g.rsample.cells[k] != i {
				t.Fatal("the extension does not keep the first sample")
			}
		}
		hold(gs, g.rsample.cells[0], g.rsample.cells[2], g.rsample.cells[3], g.rsample.cells[5])
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastRepaired {
			t.Fatalf("two of six missing: %d, want REPAIRED", v)
		}
	})
	t.Run("the last step re-asks once and then rebuilds", func(t *testing.T) {
		gs, T, g := setup(true, always)
		gs.seacastRepairVerdict(T, root, g)
		gs.seacastRepairVerdict(T, root, g) // extended to 6, nothing held
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastAsked || !g.rsample.final {
			t.Fatalf("six missing at the last step with re-asks: %d final %v, want ASKED and the final wait", v, g.rsample.final)
		}
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastNotRepaired {
			t.Fatalf("still six missing after the final wait: %d, want NOT_REPAIRED", v)
		}
	})
	t.Run("re-asks with nobody left: rebuilt at once", func(t *testing.T) {
		calls := 0
		gs, T, g := setup(true, func(uint32, *seacastRSample) bool { calls++; return calls <= 6 })
		gs.seacastRepairVerdict(T, root, g)
		gs.seacastRepairVerdict(T, root, g)
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastNotRepaired {
			t.Fatalf("no custodian for a re-ask: %d, want NOT_REPAIRED", v)
		}
	})
	t.Run("nothing to sample: the draft's REPAIRED, counted apart", func(t *testing.T) {
		gs, T, g := setup(false, func(uint32, *seacastRSample) bool { return false })
		if v := gs.seacastRepairVerdict(T, root, g); v != seacastRepaired || gs.seacast.ctr.SampleNothing.Load() != 1 {
			t.Fatalf("no custodian at all: %d, nothing counted %d; want REPAIRED and 1", v, gs.seacast.ctr.SampleNothing.Load())
		}
	})
}
