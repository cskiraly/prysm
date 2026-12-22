package segmentintegrationtest

import (
	"fmt"
	"os"
	"strconv"
	"testing"
)

// TestDasGateManifest prints, for part 4's gate, the n = 500 cells'
// populations at seeds 7 to 9, from the draws a cell makes (newDasState; no network is built):
// per arm, the cohorts (ordinary, reconstructors, supernodes; honest and faulty), their custody
// (node, column) pairs and their withheld custody cells (rows × withheld columns in custody), known
// answer 7b's exact counts; and each row subnet's members and reconstructors, for the empty-subnet
// check; and the custody pairs with no withheld column, what a proxy arm without supernodes (which
// rebuilds nothing withheld) can have whole. Runs with SEGMENT_DAS_MANIFEST=1 only.
func TestDasGateManifest(t *testing.T) {
	if os.Getenv("SEGMENT_DAS_MANIFEST") == "" {
		t.Skip("SEGMENT_DAS_MANIFEST unset")
	}
	const n = 500
	arms := []struct {
		name               string
		sup, recon, faulty int
	}{
		{"sup5", 5, 0, 0},
		{"rec10", 0, 10, 0},
		{"rec10_fault20", 0, 10, 20},
	}
	for _, seed := range []uint64{7, 8, 9} {
		for _, a := range arms {
			t.Setenv("SEGMENT_SEED", strconv.FormatUint(seed, 10))
			fault, pct := "", ""
			if a.faulty > 0 {
				fault, pct = "claim", strconv.Itoa(a.faulty)
			}
			t.Setenv("SEGMENT_DAS_FAULT", fault)
			t.Setenv("SEGMENT_FAIL_WITHHOLD_PCT", pct)
			cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1,
				seacast: true, machine: true, withhold: 64, superPct: a.sup, reconPct: a.recon}
			d := newDasState(t, cfg, n, seed)
			var nodes [2][3]int    // [fault][cohort]
			var pairs [2][3]int    // custody (node, column) pairs
			var withheld [2][3]int // withheld custody cells: rows × custody columns at or above 128 − withhold
			var clear [2][3]int    // custody pairs with no withheld column: the proxy's whole pairs without supernodes
			members, recons := make([]int, cfg.rowSubnets), make([]int, cfg.rowSubnets)
			for i := 1; i < n; i++ {
				if d.sampler[i] {
					continue
				}
				k := 0
				switch {
				case d.super[i]:
					k = 2
				case d.recon[i]:
					k = 1
				}
				f := 0
				if d.faulty[i] {
					f = 1
				}
				nodes[f][k]++
				pairs[f][k] += len(d.custody[i])
				for _, c := range d.custody[i] {
					if c >= dasColumns-cfg.withhold {
						withheld[f][k] += cfg.rows
					} else {
						clear[f][k]++
					}
				}
				if s := d.rowSubnet[i]; s >= 0 {
					members[s]++
					if d.recon[i] {
						recons[s]++
					}
				}
			}
			minM, maxM, empty, noRecon := n, 0, []int{}, 0
			for s := range cfg.rowSubnets {
				minM, maxM = min(minM, members[s]), max(maxM, members[s])
				if members[s] == 0 {
					empty = append(empty, s)
				}
				if recons[s] == 0 {
					noRecon++
				}
			}
			fmt.Printf("manifest seed %d %s: nodes honest %v faulty %v (ordinary, reconstructors, supernodes); custody pairs honest %v (total %d) faulty %v (total %d); withheld custody cells honest %v (total %d) faulty %v (total %d); pairs without a withheld column honest %v faulty %v; row subnets: members min %d max %d, empty %v, without a reconstructor %d; members %v; reconstructors %v\n",
				seed, a.name, nodes[0], nodes[1], pairs[0], pairs[0][0]+pairs[0][1]+pairs[0][2], pairs[1], pairs[1][0]+pairs[1][1]+pairs[1][2],
				withheld[0], withheld[0][0]+withheld[0][1]+withheld[0][2], withheld[1], withheld[1][0]+withheld[1][1]+withheld[1][2], clear[0], clear[1],
				minM, maxM, empty, noRecon, members, recons)
		}
	}
}
