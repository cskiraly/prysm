package segmentintegrationtest

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// linkTier is one tier of SEGMENT_TIERS: count nodes on one access link.
type linkTier struct {
	name     string
	count    int
	down, up int // bits per second
}

// tierKnobsRefused are the link knobs SEGMENT_TIERS replaces: each sets some node's link, and the
// tiers set every node's.
var tierKnobsRefused = []string{"SEGMENT_UP_MBPS", "SEGMENT_DOWN_MBPS", "SEGMENT_MESH_MBPS", "SEGMENT_BUILDER_UP_MBPS",
	"SEGMENT_DATACENTER_PCT", "SEGMENT_DATACENTER_MBPS", "SEGMENT_SLOW_PCT", "SEGMENT_SLOW_UP_MBPS", "SEGMENT_SLOW_DOWN_MBPS",
	"SEGMENT_UPLINK_SIGMA"}

// tiersFromEnv reads SEGMENT_TIERS=name:count:down/up,... (down and up in whole Mbps): the network
// as tiers of nodes, each tier on one access link, placed by index in blocks in the order given
// (the first tier from node 0). The random-regular graph and the geo model's regions are drawn
// apart from the index, so a block is scattered through the topology as SEGMENT_DATACENTER_PCT's
// is. The counts must sum to the network's size. Every other link knob is refused with it. nil
// when unset.
func tiersFromEnv(t *testing.T, n int) []linkTier {
	t.Helper()
	spec := os.Getenv("SEGMENT_TIERS")
	if spec == "" {
		return nil
	}
	for _, k := range tierKnobsRefused {
		if os.Getenv(k) != "" {
			t.Fatalf("SEGMENT_TIERS sets every node's link: %s cannot be set with it", k)
		}
	}
	tiers, err := parseTiers(spec, n)
	if err != nil {
		t.Fatalf("bad SEGMENT_TIERS %q: %v", spec, err)
	}
	return tiers
}

// parseTiers is tiersFromEnv's parse on its own.
func parseTiers(spec string, n int) ([]linkTier, error) {
	var out []linkTier
	seen := map[string]bool{}
	sum := 0
	mbps := func(s string) (int, error) {
		k, err := strconv.Atoi(s)
		if err != nil || k <= 0 {
			return 0, fmt.Errorf("rate %q is not a whole number of Mbps above 0", s)
		}
		return k * simlibp2p.OneMbps, nil
	}
	for _, part := range strings.Split(spec, ",") {
		f := strings.Split(strings.TrimSpace(part), ":")
		if len(f) != 3 {
			return nil, fmt.Errorf("tier %q is not name:count:down/up", part)
		}
		name := f[0]
		if name == "" || strings.ContainsAny(name, " /=") {
			return nil, fmt.Errorf("tier %q: a name is one word", part)
		}
		if seen[name] {
			return nil, fmt.Errorf("tier %q named twice", name)
		}
		seen[name] = true
		count, err := strconv.Atoi(f[1])
		if err != nil || count < 1 {
			return nil, fmt.Errorf("tier %q: count %q is not a whole number above 0", name, f[1])
		}
		d, u, ok := strings.Cut(f[2], "/")
		if !ok {
			return nil, fmt.Errorf("tier %q: link %q is not down/up", name, f[2])
		}
		down, err := mbps(d)
		if err != nil {
			return nil, fmt.Errorf("tier %q: %v", name, err)
		}
		up, err := mbps(u)
		if err != nil {
			return nil, fmt.Errorf("tier %q: %v", name, err)
		}
		out = append(out, linkTier{name: name, count: count, down: down, up: up})
		sum += count
	}
	if sum != n {
		return nil, fmt.Errorf("the tiers count %d nodes, the network %d", sum, n)
	}
	return out, nil
}

// tierLinks is the tiers as meshLinks's blocks, in order.
func tierLinks(tiers []linkTier) []simlibp2p.NodeLinkSettingsAndCount {
	out := make([]simlibp2p.NodeLinkSettingsAndCount, 0, len(tiers))
	for _, tr := range tiers {
		out = append(out, simlibp2p.NodeLinkSettingsAndCount{
			LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: tr.down},
				Uplink:   simnet.LinkSettings{BitsPerSecond: tr.up},
			},
			Count: tr.count,
		})
	}
	return out
}

// tierOf is each node's tier index under the tiers' blocks.
func tierOf(tiers []linkTier) []int {
	var out []int
	for k, tr := range tiers {
		for range tr.count {
			out = append(out, k)
		}
	}
	return out
}

// tierRange is the index block [lo, hi) of the tier named name; ok false if there is none.
func tierRange(tiers []linkTier, name string) (lo, hi int, ok bool) {
	for _, tr := range tiers {
		if tr.name == name {
			return lo, lo + tr.count, true
		}
		lo += tr.count
	}
	return 0, 0, false
}

func tiersLine(tiers []linkTier) string {
	parts := make([]string, 0, len(tiers))
	lo := 0
	for _, tr := range tiers {
		parts = append(parts, fmt.Sprintf("%s %d (nodes %d-%d) %d/%d Mbps", tr.name, tr.count, lo, lo+tr.count-1,
			tr.down/simlibp2p.OneMbps, tr.up/simlibp2p.OneMbps))
		lo += tr.count
	}
	return "link tiers (down/up): " + strings.Join(parts, ", ")
}

// TestSegmentTiers is SEGMENT_TIERS's known answer: meshLinks gives every node its tier's link, in
// blocks by index in the order given, the counts summing to n; and the parse refuses what it should.
func TestSegmentTiers(t *testing.T) {
	const spec = "pools:100:10000/10000,vps:600:500/500,upper:100:200/100,mid:100:100/50,home:100:50/25"
	const n = 1000
	t.Setenv("SEGMENT_TIERS", spec)
	tiers := tiersFromEnv(t, n)
	ups := nodeUplinks(meshLinks(t, n, defaultRate))
	if len(ups) != n {
		t.Fatalf("%d uplinks for %d nodes", len(ups), n)
	}
	downs := make([]int, 0, n)
	for _, l := range meshLinks(t, n, defaultRate) {
		for range l.Count {
			downs = append(downs, l.LinkSettings.Downlink.BitsPerSecond)
		}
	}
	want := []struct {
		lo, hi   int
		down, up int
	}{{0, 100, 10000, 10000}, {100, 700, 500, 500}, {700, 800, 200, 100}, {800, 900, 100, 50}, {900, 1000, 50, 25}}
	of := tierOf(tiers)
	for k, w := range want {
		lo, hi, ok := tierRange(tiers, tiers[k].name)
		if !ok || lo != w.lo || hi != w.hi {
			t.Errorf("tier %s: range [%d, %d) %v, want [%d, %d)", tiers[k].name, lo, hi, ok, w.lo, w.hi)
		}
		for i := w.lo; i < w.hi; i++ {
			if ups[i] != w.up*simlibp2p.OneMbps || downs[i] != w.down*simlibp2p.OneMbps || of[i] != k {
				t.Fatalf("node %d: %d/%d bps in tier %d, want %d/%d Mbps in tier %d", i, downs[i], ups[i], of[i], w.down, w.up, k)
			}
		}
	}
	if _, _, ok := tierRange(tiers, "dc"); ok {
		t.Error("a tier named dc found")
	}
	for _, bad := range []string{"a:11:5/5", "a:5:5/5,a:5:5/5", "a:5:5/5,b:4:5/5", "a:10:5", "a:10:0/5", "a:0:5/5,b:10:5/5",
		"a b:10:5/5", ":10:5/5", "a:10:5/5:1", "a:x:5/5", "a:10:5.5/5"} {
		if _, err := parseTiers(bad, 10); err == nil {
			t.Errorf("parseTiers(%q, 10) accepted", bad)
		}
	}
	if got, err := parseTiers("a:3:5/2,b:7:20/20", 10); err != nil || len(got) != 2 || got[1].count != 7 || got[0].up != 2*simlibp2p.OneMbps {
		t.Errorf("parseTiers: %+v %v", got, err)
	}
}
