package segmentintegrationtest

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/testing/gossipsim"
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

// tierDelayFromEnv reads SEGMENT_TIER_DELAY=<tier>:<ms>[:<jitter ms>],... (whole milliseconds) and
// wraps base so that every packet a node of a named tier sends takes d(i, j) more, as the devnets'
// tc netem on each node's egress interface adds delay to what the node sends. d(i, j) is drawn once
// for each ordered pair from node i to node j, uniform over [ms - jitter, ms + jitter] in
// microseconds, from the seed: netem draws per packet and so reorders packets on a link, which a
// draw per pair avoids while keeping the cell deterministic. Tiers not named add nothing. It needs
// SEGMENT_TIERS. base nil is uniform DefaultLatency. Returns base unchanged and "" when unset.
func tierDelayFromEnv(t *testing.T, base simlibp2p.LatencyFunc, n int, seed uint64) (simlibp2p.LatencyFunc, string) {
	t.Helper()
	spec := os.Getenv("SEGMENT_TIER_DELAY")
	if spec == "" {
		return base, ""
	}
	tiers := tiersFromEnv(t, n)
	if tiers == nil {
		t.Fatal("SEGMENT_TIER_DELAY needs SEGMENT_TIERS")
	}
	delay, summary, err := parseTierDelay(spec, tiers, n, seed)
	if err != nil {
		t.Fatalf("bad SEGMENT_TIER_DELAY %q: %v", spec, err)
	}
	if base == nil {
		base = simnet.StaticLatency(gossipsim.DefaultLatency)
	}
	return func(p *simnet.Packet) time.Duration {
		d := base(p)
		i, j := gossipsim.NodeIndex(p.From), gossipsim.NodeIndex(p.To)
		if i < 0 || i >= n || j < 0 || j >= n {
			return d
		}
		return d + delay(i, j)
	}, summary
}

// parseTierDelay is tierDelayFromEnv's parse and draw on their own: the added delay from node i to
// node j, and a line naming each tier's delay.
func parseTierDelay(spec string, tiers []linkTier, n int, seed uint64) (func(i, j int) time.Duration, string, error) {
	addUs := make([]int64, n)
	jitUs := make([]int64, n)
	seen := map[string]bool{}
	var parts []string
	for _, part := range strings.Split(spec, ",") {
		f := strings.Split(strings.TrimSpace(part), ":")
		if len(f) != 2 && len(f) != 3 {
			return nil, "", fmt.Errorf("part %q is not <tier>:<ms>[:<jitter ms>]", part)
		}
		lo, hi, ok := tierRange(tiers, f[0])
		if !ok || seen[f[0]] {
			return nil, "", fmt.Errorf("part %q: want a SEGMENT_TIERS tier, each once", part)
		}
		seen[f[0]] = true
		ms, err := strconv.Atoi(f[1])
		if err != nil || ms < 0 {
			return nil, "", fmt.Errorf("part %q: delay %q is not a whole number of ms", part, f[1])
		}
		jit := 0
		if len(f) == 3 {
			jit, err = strconv.Atoi(f[2])
			if err != nil || jit < 0 || jit > ms {
				return nil, "", fmt.Errorf("part %q: jitter %q is not a whole number of ms at most the delay", part, f[2])
			}
		}
		for i := lo; i < hi; i++ {
			addUs[i], jitUs[i] = int64(ms)*1000, int64(jit)*1000
		}
		parts = append(parts, fmt.Sprintf("%s (nodes %d-%d) +%d ms ± %d ms", f[0], lo, hi-1, ms, jit))
	}
	delay := func(i, j int) time.Duration {
		us := addUs[i]
		if w := jitUs[i]; w > 0 {
			// uniform over [-w, w] microseconds, by the ordered pair
			us += int64(gossipsim.GeoMix(seed^0xde1a_7e9c^uint64(i)<<24^uint64(j))%uint64(2*w+1)) - w // lint:ignore uintcast -- w is a few thousand.
		}
		return time.Duration(us) * time.Microsecond
	}
	return delay, "added delay on each sending node's egress: " + strings.Join(parts, ", "), nil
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

// TestSegmentTierDelay is SEGMENT_TIER_DELAY's known answer on pq-devnet-2's classes: a packet from
// a node of a named tier takes its tier's delay more, within the jitter, the same for one ordered
// pair every time; a packet from an unnamed tier takes nothing more; and the parse refuses what it
// should.
func TestSegmentTierDelay(t *testing.T) {
	const n = 182
	t.Setenv("SEGMENT_TIERS", "super:127:1000/1000,large:30:100/50,small:25:50/15")
	tiers := tiersFromEnv(t, n)
	delay, line, err := parseTierDelay("large:15:5,small:40:10", tiers, n, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(line)
	var sumL, sumS time.Duration
	minL, maxL, minS, maxS := time.Hour, time.Duration(0), time.Hour, time.Duration(0)
	for i := range n {
		for j := range n {
			d := delay(i, j)
			if d != delay(i, j) {
				t.Fatalf("pair %d->%d draws twice differently", i, j)
			}
			switch {
			case i < 127:
				if d != 0 {
					t.Fatalf("super node %d -> %d: %v added, want 0", i, j, d)
				}
			case i < 157:
				sumL += d
				minL, maxL = min(minL, d), max(maxL, d)
			default:
				sumS += d
				minS, maxS = min(minS, d), max(maxS, d)
			}
		}
	}
	if minL < 10*time.Millisecond || maxL > 20*time.Millisecond || minS < 30*time.Millisecond || maxS > 50*time.Millisecond {
		t.Fatalf("ranges large [%v, %v], small [%v, %v]; want within [10, 20] and [30, 50] ms", minL, maxL, minS, maxS)
	}
	meanL, meanS := sumL/time.Duration(30*n), sumS/time.Duration(25*n)
	if meanL < 14500*time.Microsecond || meanL > 15500*time.Microsecond || meanS < 39*time.Millisecond || meanS > 41*time.Millisecond {
		t.Fatalf("means large %v, small %v; want about 15 and 40 ms", meanL, meanS)
	}
	if maxL-minL < 9*time.Millisecond || maxS-minS < 19*time.Millisecond {
		t.Fatalf("the jitter does not spread: large [%v, %v], small [%v, %v]", minL, maxL, minS, maxS)
	}
	if delay(130, 5) == delay(5, 130) && delay(131, 6) == delay(6, 131) {
		t.Fatal("the delay is symmetric; only the sender's egress adds it")
	}
	for _, bad := range []string{"large:15:20", "none:5", "large:15,large:20", "large:x", "large", "large:1:2:3", "large:-1"} {
		if _, _, err := parseTierDelay(bad, tiers, n, 1024); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
	// the wrapper adds the sender's delay to the base latency
	base := func(*simnet.Packet) time.Duration { return 7 * time.Millisecond }
	t.Setenv("SEGMENT_TIER_DELAY", "small:40")
	fn, _ := tierDelayFromEnv(t, base, n, 1024)
	addr := func(i int) *net.UDPAddr { return &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 1} }
	if got := fn(&simnet.Packet{From: addr(170), To: addr(3)}); got != 47*time.Millisecond {
		t.Fatalf("small -> super: %v, want 47ms", got)
	}
	if got := fn(&simnet.Packet{From: addr(3), To: addr(170)}); got != 7*time.Millisecond {
		t.Fatalf("super -> small: %v, want 7ms", got)
	}
}

// TestSmallMembersPermille is the p<permille> rule's known answer: each node of the tier in each
// topic on its own, near the given share over many draws, the other tiers as their rules say.
func TestSmallMembersPermille(t *testing.T) {
	const n = 182
	t.Setenv("SEGMENT_TIERS", "super:127:1000/1000,large:30:100/50,small:25:50/15")
	tiers := tiersFromEnv(t, n)
	m, all := smallMembers(t, "test", "super:all,large:p125,small:p125", 16, tiers, n, 1024, 0x5a11_0004)
	if all {
		t.Fatal("reported every node in every topic")
	}
	in := 0
	for s := range 16 {
		for i := range n {
			switch {
			case i < 127 && !m[s][i]:
				t.Fatalf("super node %d not in topic %d", i, s)
			case i >= 127 && m[s][i]:
				in++
			}
		}
	}
	// 55 nodes x 16 topics x 0.125 = 110; the draw's sd is about 9.8
	if in < 80 || in > 140 {
		t.Fatalf("%d (node, topic) pairs of large and small, want about 110", in)
	}
	m2, _ := smallMembers(t, "test", "super:all,large:p125,small:p125", 16, tiers, n, 1024, 0x5a11_0004)
	for s := range 16 {
		for i := range n {
			if m[s][i] != m2[s][i] {
				t.Fatal("the draw is not the seed's")
			}
		}
	}
	m0, _ := smallMembers(t, "test", "super:all,large:p0,small:p1000", 4, tiers, n, 1024, 1)
	for s := range 4 {
		for i := 127; i < n; i++ {
			if m0[s][i] != (i >= 157) {
				t.Fatalf("p0 and p1000: node %d topic %d is %v", i, s, m0[s][i])
			}
		}
	}
}
