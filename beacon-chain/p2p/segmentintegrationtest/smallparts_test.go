package segmentintegrationtest

import (
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// smallParts reads SMSG_PARTS=<K> and SMSG_WINDOW_US and returns K and the window,
// or 0 for a cell in one bubble.
//
// With K, the cell's nodes run in K partitions, node i in partition i mod K, each its own synctest
// bubble with its own clock, so the cell uses K cores. An exchange passes every packet between
// partitions at its exact delivery time; that is exact when the window (SMSG_WINDOW_US, default
// 6,000) is below every one-way latency between two nodes of different partitions, which this
// checks. Each partition builds, dials from, subscribes, drains and publishes for its own nodes;
// the steps over the whole network (the mesh check, each slot's resets and report) happen at
// meetings of every partition at the same virtual instant (gossipsim.Network.Global).
//
// What differs from a cell in one bubble: the identities come from the seed rather than at random,
// and the edges are dialled all at once and done by a fixed instant (gossipsim.DialsBy) rather than
// one after another. The arms and instruments that read across nodes outside those meetings are
// refused.
func smallParts(t *testing.T, cfg smallConfig, v *q6Variant, p diffusionParams) (int, time.Duration) {
	t.Helper()
	k := 0
	if s := os.Getenv("SMSG_PARTS"); s != "" {
		var err error
		if k, err = strconv.Atoi(s); err != nil || k < 1 {
			t.Fatalf("bad SMSG_PARTS %q: a number of partitions, at least 1", s)
		}
	}
	if k == 0 {
		if os.Getenv("SMSG_WINDOW_US") != "" {
			t.Fatal("SMSG_WINDOW_US needs SMSG_PARTS")
		}
		return 0, 0
	}
	window := 6 * time.Millisecond
	if s := os.Getenv("SMSG_WINDOW_US"); s != "" {
		us, err := strconv.Atoi(s)
		if err != nil || us < 1 {
			t.Fatalf("bad SMSG_WINDOW_US %q", s)
		}
		window = time.Duration(us) * time.Microsecond
	}
	if cfg.subBatches > 1 {
		t.Fatal("SMSG_PARTS cannot run with SMSG_SUB_BATCHES: a batch ends at a count over every node")
	}
	// These read the network q6Variant.setup records, or write the variant at its settle, and a
	// partition's run (partRun) does neither. (The publish replay and the ask and spy traces, which
	// also need setup's state, smallRefuse refuses in every mode.)
	for _, e := range []string{"SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER", "SEGMENT_PAIR", "SEGMENT_TOPO_DUMP"} {
		if os.Getenv(e) != "" {
			t.Fatalf("SMSG_PARTS cannot run with %s", e)
		}
	}
	// The hose reads node i's own connections, through the network its partition stores for it
	// (partRun, q6Variant.nwOf). The proof guard's demotions (SEGMENT_PHASE_SEL_GUARD_MS) are
	// counted under a mutex, by peer ids setup records; TestSmallMessages never reports them, and
	// the guard's decisions are pubsub's own, so a partition's run leaves the ids unrecorded.
	v.partNw = make([]atomic.Pointer[simNetwork], p.n)
	n := p.n
	smallest := p.latency
	if os.Getenv("SEGMENT_LATENCY_MODEL") == "geo" {
		_, _, pair := geoLatencyPair(t, meshGraphSeed(t), n)
		smallest = time.Hour
		for i := range n {
			for j := range n {
				if i%k != j%k {
					smallest = min(smallest, pair(i, j))
				}
			}
		}
	}
	if k > 1 && window >= smallest {
		t.Fatalf("SMSG_WINDOW_US: the window %v is not below the smallest one-way latency between partitions, %v", window, smallest)
	}
	t.Logf("      partitions (SMSG_PARTS): %d, node i in partition i mod %d, window %v (smallest one-way latency between partitions %v); identities from the seed, every edge dialled at once and done by %v",
		k, k, window, smallest, gossipsimDialsBy)
	return k, window
}

// partRun is q6Variant.setup's share for one partition of a cell (SMSG_PARTS): the run's topic
// joined and subscribed to on the partition's own nodes, and their network stored for their hose
// (nwOf). Every partition's bubble shares the variant, and setup writes it (the network, the
// latency model, the publisher's ID, the stem, routes and tracers' message), so a partition's run
// writes nothing else to it: smallRefuse and smallParts refuse the knobs that read that state.
func (v *q6Variant) partRun(t *testing.T, nw *simNetwork) *q6Run {
	for i := range nw.Len() {
		if nw.Owns(i) {
			v.partNw[i].Store(nw)
		}
	}
	topics, subs, cancelSubs := joinAndSubscribeAll(t, nw, false)
	return &q6Run{v: v, nw: nw, topics: topics, subs: subs, cancelSubs: cancelSubs, n: nw.Len()}
}

// nwOf is the network node i's hose reads its connections through: the one setup recorded, or in
// a partitioned cell the one node i's partition stored (partRun). Nil before either, as v.nw is
// before setup.
func (v *q6Variant) nwOf(i int) *simNetwork {
	if v.partNw == nil {
		return v.nw
	}
	return v.partNw[i].Load()
}

// settlePart is q6Run.settle for a partition's run: the mesh checked over the whole network, at a
// meeting of every partition (awaitMeshOn), and nothing written to the shared variant (settle sets
// its tracers).
func (r *q6Run) settlePart(t *testing.T, tracers []*recordingTracer) string {
	return summariseMesh(awaitMeshOn(t, r.nw, tracers, false))
}
