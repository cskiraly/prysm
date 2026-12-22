package segmentintegrationtest

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/x/simlibp2p"
)

// smallPairDigests hashes what makes two arms' cells a pair: the graph of peers, each node's tier, the
// workload's draws and schedule, and the network. The draws are each message's kind, topic, publisher and
// release, and each kind's members (Wavetank computes the same three).
// The schedule is each kind's release, cutoff, publishers' rule and slots= mask, so a recovery cell and
// a cell of steady maximum blocks differ. The network is net, the
// slot's length, the number of slots, the latency and each node's uplink and downlink rates
// (smallPairNet). It leaves out how a message is cut, which differs between the arms by design. Two
// cells of one seed and one workload print equal digests in every arm; the line is checked before
// their results are read together.
func smallPairDigests(edges []edge, w *smallWorkload, net []int64) (graph, tiers, draws, schedule, network string) {
	sum := func(h hash.Hash) string { return fmt.Sprintf("%x", h.Sum(nil))[:16] }
	put := func(h hash.Hash, xs ...int64) {
		var b [8]byte
		for _, x := range xs {
			binary.BigEndian.PutUint64(b[:], uint64(x)) // lint:ignore uintcast -- a bit pattern for the hash.
			h.Write(b[:])
		}
	}
	es := slices.Clone(edges)
	slices.SortFunc(es, func(a, b edge) int {
		if a.A != b.A {
			return a.A - b.A
		}
		return a.B - b.B
	})
	g := sha256.New()
	for _, e := range es {
		put(g, int64(e.A), int64(e.B))
	}
	c := sha256.New()
	for _, name := range w.class {
		c.Write([]byte(name))
		c.Write([]byte{0})
	}
	d, sc := sha256.New(), sha256.New()
	for k := range w.pub {
		put(d, int64(w.kind[k]), int64(w.subnet[k]), int64(w.pub[k]), int64(w.offset[k]))
	}
	for _, kd := range w.kinds {
		d.Write([]byte(kd.spec.name))
		put(d, int64(kd.spec.topics), int64(kd.spec.count), int64(kd.spec.bytes))
		sc.Write([]byte(kd.spec.name))
		sc.Write([]byte{0})
		put(sc, int64(kd.spec.at), int64(kd.spec.cutoff))
		sc.Write([]byte(kd.spec.pubs))
		sc.Write([]byte{0})
		slots := make([]int, 0, len(kd.spec.slots))
		for sl := range kd.spec.slots {
			slots = append(slots, sl)
		}
		slices.Sort(slots)
		put(sc, int64(len(slots)))
		for _, sl := range slots {
			put(sc, int64(sl))
		}
		for _, row := range kd.member {
			for _, in := range row {
				if in {
					d.Write([]byte{1})
				} else {
					d.Write([]byte{0})
				}
			}
		}
	}
	nw := sha256.New()
	put(nw, net...)
	return sum(g), sum(c), sum(d), sum(sc), sum(nw)
}

// smallPairNet is the network's part of the digests: the slot's length and the number of slots, each tier's
// count and uplink and downlink rates in bits a second, and the latency every pair of nodes gets: with
// SEGMENT_LATENCY_MODEL=geo the synthetic geography's one-way delay of every ordered pair (as
// newSimNetwork applies it), otherwise the static latency; and SEGMENT_TIER_DELAY's spec, which adds
// each tier's egress delay on top.
func smallPairNet(t *testing.T, cfg smallConfig, n int, latency time.Duration, links []simlibp2p.NodeLinkSettingsAndCount) []int64 {
	t.Helper()
	out := []int64{int64(cfg.slot), int64(cfg.slots)}
	for _, l := range links {
		out = append(out, int64(l.Count), int64(l.LinkSettings.Uplink.BitsPerSecond), int64(l.LinkSettings.Downlink.BitsPerSecond))
	}
	switch os.Getenv("SEGMENT_LATENCY_MODEL") {
	case "geo":
		_, _, pair := geoLatencyPair(t, meshGraphSeed(t), n)
		out = append(out, 1)
		for i := range n {
			for j := range n {
				if i != j {
					out = append(out, int64(pair(i, j)))
				}
			}
		}
	default:
		out = append(out, 0, int64(latency))
	}
	for _, b := range []byte(os.Getenv("SEGMENT_TIER_DELAY")) {
		out = append(out, int64(b))
	}
	return out
}

// smallPairLine is the digests' log line.
func smallPairLine(t *testing.T, w *smallWorkload, n int, net []int64) string {
	t.Helper()
	g, c, d, sc, nw := smallPairDigests(meshGraph(t, n), w, net)
	return fmt.Sprintf("pairing digests (equal across the arms of one seed and workload): graph %s, tiers %s, draws %s, schedule %s, network %s", g, c, d, sc, nw)
}

func TestSmallPairDigests(t *testing.T) {
	w := &smallWorkload{
		class:  []string{"pools", "vps", "home"},
		pub:    []int{0, 1, 2},
		offset: []time.Duration{0, 1, 2},
		subnet: []int{0, 0, 0},
		kind:   []int{0, 0, 1},
		kinds:  []smallKind{{spec: smallKindSpec{name: "votes", topics: 1, count: 2, bytes: 10}, member: [][]bool{{true, true, true}}}},
	}
	es := []edge{{A: 0, B: 1}, {A: 1, B: 2}}
	net := []int64{12e9, 4, 50e6, 1, 1e9, 1e9}
	g1, c1, d1, _, _ := smallPairDigests(es, w, net)
	// The edges' order does not matter, and the cut of a message is not hashed.
	g2, c2, d2, _, _ := smallPairDigests([]edge{{A: 1, B: 2}, {A: 0, B: 1}}, w, net)
	if g1 != g2 || c1 != c2 || d1 != d2 {
		t.Fatalf("the digests depend on the edges' order: %s %s %s against %s %s %s", g1, c1, d1, g2, c2, d2)
	}
	w.msgs = [][][]byte{{{1}}, {{2}, {3}}, {{4}}}
	if _, _, d, _, _ := smallPairDigests(es, w, net); d != d1 {
		t.Fatal("the digest depends on the messages' cut")
	}
	// A different publisher, member or edge changes its digest.
	w.pub[2] = 0
	if _, _, d, _, _ := smallPairDigests(es, w, net); d == d1 {
		t.Fatal("a different publisher left the draws' digest unchanged")
	}
	w.pub[2] = 2
	w.kinds[0].member[0][1] = false
	if _, _, d, _, _ := smallPairDigests(es, w, net); d == d1 {
		t.Fatal("a different member left the draws' digest unchanged")
	}
	if g, _, _, _, _ := smallPairDigests([]edge{{A: 0, B: 2}, {A: 1, B: 2}}, w, net); g == g1 {
		t.Fatal("a different edge left the graph's digest unchanged")
	}
	// The schedule: a slots= mask, a cutoff, a release; and the network: a rate, the slot's length.
	w.kinds[0].member[0][1] = true
	_, _, d0, s0, n0 := smallPairDigests(es, w, net)
	// The schedule changes its own digest and leaves the draws' alone.
	sched := func(what string) {
		t.Helper()
		_, _, d, sc, _ := smallPairDigests(es, w, net)
		if sc == s0 {
			t.Fatalf("%s left the schedule's digest unchanged", what)
		}
		if d != d0 {
			t.Fatalf("%s changed the draws' digest", what)
		}
	}
	w.kinds[0].spec.slots = map[int]bool{4: true}
	sched("a slots= mask")
	w.kinds[0].spec.slots = map[int]bool{3: true}
	sched("another slots= mask")
	w.kinds[0].spec.slots = nil
	w.kinds[0].spec.cutoff = time.Second
	sched("a cutoff")
	w.kinds[0].spec.cutoff = 0
	w.kinds[0].spec.at = time.Second
	sched("a release")
	w.kinds[0].spec.at = 0
	w.kinds[0].spec.pubs = "uniform"
	sched("a publishers' rule")
	w.kinds[0].spec.pubs = ""
	if _, _, d, sc, _ := smallPairDigests(es, w, net); d != d0 || sc != s0 {
		t.Fatal("the digests did not come back with the schedule")
	}
	for i := range net {
		m := slices.Clone(net)
		m[i]++
		if _, _, _, _, x := smallPairDigests(es, w, m); x == n0 {
			t.Fatalf("network value %d left the network's digest unchanged", i)
		}
	}
}

// TestSmallBGSlots: slots= names the slots a background kind is sent in; without it, every slot.
func TestSmallBGSlots(t *testing.T) {
	t.Setenv("SMSG_BG", "block topics=1 count=1 bytes=100 at=0 cutoff=3000 pubs=proposer:pools members=all slots=2,4;"+
		"ptc topics=1 count=32 bytes=10 at=9000 cutoff=12000 pubs=uniform members=all")
	bg := smallBGFromEnv(t, 12*time.Second)
	if len(bg) != 2 {
		t.Fatalf("%d kinds, want 2", len(bg))
	}
	if got := bg[0].slots; len(got) != 2 || !got[2] || !got[4] || got[1] || got[3] {
		t.Errorf("block's slots %v, want 2 and 4", got)
	}
	if bg[1].slots != nil {
		t.Errorf("ptc's slots %v, want nil (every slot)", bg[1].slots)
	}
}

// smallNodeReady counts the nodes ready for a kind's next duty: of the nodes with in(i) that are members of
// at least one of messages [first, last) sent (msgIn) by someone else, those that hold every such message by
// the cutoff, and by the report (the slot's end). A node's own messages don't count. Pairs hide this: a tier
// at 99 % of pairs can have every node missing one message, or one node missing all of them.
func smallNodeReady(w smallWorkload, rec *smallRecords, first, last, n int, msgIn, in func(int) bool, cutoff int64) (nodes, byCutoff, byEnd int) {
	for i := range n {
		if !in(i) {
			continue
		}
		needs, cut, end := false, true, true
		for k := first; k < last; k++ {
			if !msgIn(k) || i == w.pub[k] || !w.isMember(i, k) {
				continue
			}
			needs = true
			at := rec.arr[i][k].Load()
			if rec.pub[k].Load() == 0 || at == 0 {
				cut, end = false, false
				break
			}
			if at > cutoff {
				cut = false
			}
		}
		if !needs {
			continue
		}
		nodes++
		if cut {
			byCutoff++
		}
		if end {
			byEnd++
		}
	}
	return nodes, byCutoff, byEnd
}

// smallNodeReadyReport logs, for each kind of slot s and each tier, how many nodes are ready by the kind's
// cutoff and by the slot's end (smallNodeReady). Its lines start "nodes ready", a form no reader parsed before.
func smallNodeReadyReport(t *testing.T, w smallWorkload, rec *smallRecords, first int, slotStart time.Time, n int) {
	t.Helper()
	for _, kd := range w.kinds {
		kFirst := first + kd.first
		kLast := kFirst + kd.spec.topics*kd.spec.count
		cutoff := slotStart.Add(kd.spec.cutoff).UnixNano()
		sent := func(x int) bool { return !rec.skipped[x].Load() }
		parts := []string{}
		classes := w.classes
		if len(classes) == 0 {
			classes = []string{""}
		}
		for _, name := range classes {
			in := func(i int) bool { return name == "" || w.class[i] == name }
			nodes, cut, end := smallNodeReady(w, rec, kFirst, kLast, n, sent, in, cutoff)
			parts = append(parts, fmt.Sprintf("%s %d/%d by the cutoff, %d/%d by the slot's end", name, cut, nodes, end, nodes))
		}
		t.Logf("        nodes ready, kind %s (cutoff %v after the slot's start; every message of the kind it is a member of): %s",
			kd.spec.name, kd.spec.cutoff, strings.Join(parts, "; "))
	}
}
