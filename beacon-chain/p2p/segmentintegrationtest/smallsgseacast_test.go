package segmentintegrationtest

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
)

// The SEACAST row beside the gs arm: SMSG_SG_KINDS beside SEGMENT_ARMS=whole without SMSG_SG_WOOF
// runs one kind on seacast-go's Waggle binding configured as SEACAST, with the Q6 arm's node settings (nodeConfig) as
// network 4's sp2 arm ran them, and push degrees from its own knobs, since the whole arm gives none:
//   - SMSG_SG_R=<r>: a node's push degree (seacast.Config.RNode, and the source's, SourceR, unless SEGMENT_SG_SOURCE_R
//     sets it above 0), as SEGMENT_A_PHASE_R in sp2 (the binding never reads SEGMENT_A_PHASE_R_SOURCE);
//   - SMSG_SG_R_FAST=<r> with SMSG_SG_FAST_MBPS=<m> (500 unset): the push degree of a node whose own uplink is at least
//     m Mbps, as SEGMENT_A_PHASE_R_FAST and SEGMENT_A_PHASE_R_FAST_MBPS in sp2, whose small-messages cells push at it
//     from node 0 too (fastNode0);
//   - the kind is the binding's lone type, so the nodes run without relations (seacast.Config.LoneType): every link is
//     joined and a relation both ways, where network 4's sp2 ran every kind on one binding with relations;
//   - the aggregates keep pq-silver's rule, as in every cell that carries them on the binding.
//
// sp2's values are SMSG_SG_R=2 SMSG_SG_R_FAST=6, the fast class at the default 500 Mbps, SEGMENT_SG_SOURCE_R=2: the
// published sp2 (the phase arm) pushed a source's own messages at SEGMENT_A_PHASE_R_SOURCE=2, where
// network 4's left its binding's sources at their degree (the kit's cell.sh: the knob acts on the phase arm only).

// smallSGSeacast is the SEACAST row's push degrees: r, and rFast at a node whose own uplink is at least fastMbps Mbps
// (rFast 0: every node at r).
type smallSGSeacast struct {
	r, rFast, fastMbps int
}

// smallSGSeacastFromEnv reads SMSG_SG_R, SMSG_SG_R_FAST and SMSG_SG_FAST_MBPS through getenv; nil without SMSG_SG_R.
func smallSGSeacastFromEnv(getenv func(string) string) (*smallSGSeacast, error) {
	whole := func(name string) (int, error) {
		v := getenv(name)
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return 0, fmt.Errorf("bad %s %q (want a whole number >= 1)", name, v)
		}
		return n, nil
	}
	if getenv("SMSG_SG_R") == "" {
		for _, k := range []string{"SMSG_SG_R_FAST", "SMSG_SG_FAST_MBPS"} {
			if getenv(k) != "" {
				return nil, fmt.Errorf("%s is a push degree of the SEACAST row, and needs SMSG_SG_R", k)
			}
		}
		return nil, nil
	}
	sc := &smallSGSeacast{}
	var err error
	if sc.r, err = whole("SMSG_SG_R"); err != nil {
		return nil, err
	}
	switch {
	case getenv("SMSG_SG_R_FAST") != "":
		if sc.rFast, err = whole("SMSG_SG_R_FAST"); err != nil {
			return nil, err
		}
		sc.fastMbps = 500
		if getenv("SMSG_SG_FAST_MBPS") != "" {
			if sc.fastMbps, err = whole("SMSG_SG_FAST_MBPS"); err != nil {
				return nil, err
			}
		}
	case getenv("SMSG_SG_FAST_MBPS") != "":
		return nil, errors.New("SMSG_SG_FAST_MBPS is the uplink of SMSG_SG_R_FAST's nodes, and needs it")
	}
	return sc, nil
}

// smallSGSeacastCheck refuses the SEACAST row (sc) where it can't run: beside an arm other than the whole arm, which
// gives no push degree; with SMSG_SG_WOOF, whose degrees are the WOOF preset's; on anything but the aggregates alone,
// since the row is the binding's lone type, whose nodes keep no relations and send no JOIN, which more than one kind
// and the votes' and the columns' custody need; and with SEGMENT_GOSSIP_PACE, which would pace the whole arm's
// router too (gossipPaceOpts), where the row's nodes take theirs from SMSG_SG_GOSSIP_PACE. kinds is SMSG_SG_KINDS'
// kinds, and getenv reads the environment.
func smallSGSeacastCheck(sc *smallSGSeacast, armName string, woof bool, kinds map[string]bool, getenv func(string) string) error {
	switch {
	case sc == nil:
		return nil
	case armName != "whole":
		return fmt.Errorf("SMSG_SG_R sets the push degrees of the SEACAST row beside the whole arm; the %s arm gives its own", armName)
	case woof:
		return errors.New("SMSG_SG_R sets the SEACAST row's push degrees, and SMSG_SG_WOOF the WOOF arm's: one of them")
	case len(kinds) != 1 || !kinds["aggregates"]:
		return errors.New("the SEACAST row (SMSG_SG_R) runs the aggregates alone (SMSG_SG_KINDS=aggregates): its nodes " +
			"keep no relations and send no JOIN, which more than one kind and the votes' and the columns' custody need")
	case getenv("SEGMENT_GOSSIP_PACE") != "":
		return errors.New("SEGMENT_GOSSIP_PACE would pace the whole arm's router too: the SEACAST row's nodes take their " +
			"pace from SMSG_SG_GOSSIP_PACE")
	}
	return nil
}

// degree is the row's push degree at a node whose own uplink is bps.
func (sc *smallSGSeacast) degree(bps int) int {
	if sc.rFast > 0 && bps >= sc.fastMbps*simlibp2p.OneMbps {
		return sc.rFast
	}
	return sc.r
}

// seacastSetup is the SEACAST row's settings for the cell's setup lines, with uplinks the nodes' own and sample a
// node's settings as nodeConfig makes them at push degree 0 (so its SourceR is SEGMENT_SG_SOURCE_R's override, 0
// without one); "" without the row.
func (sg *smallSG) seacastSetup(uplinks []int, sample seacast.Config) string {
	sc := sg.seacast
	if sc == nil {
		return ""
	}
	degrees := fmt.Sprintf("push degree %d (SMSG_SG_R), every node", sc.r)
	if sc.rFast > 0 {
		fast := 0
		for _, bps := range uplinks {
			if bps >= sc.fastMbps*simlibp2p.OneMbps {
				fast++
			}
		}
		degrees = fmt.Sprintf("push degree %d (SMSG_SG_R), %d at an uplink of at least %d Mbps (SMSG_SG_R_FAST, SMSG_SG_FAST_MBPS): %d nodes at %d, %d at %d",
			sc.r, sc.rFast, sc.fastMbps, fast, sc.rFast, len(uplinks)-fast, sc.r)
	}
	source := "a source pushes at its node's degree (no SEGMENT_SG_SOURCE_R above 0)"
	if sample.SourceR > 0 {
		source = fmt.Sprintf("a source pushes at %d (SEGMENT_SG_SOURCE_R)", sample.SourceR)
	}
	var names []string
	for _, kd := range sg.w.kinds {
		if kd.sg {
			names = append(names, kd.spec.name)
		}
	}
	rule := "no aggregate rule (the kind isn't the aggregates)"
	switch {
	case sg.aggs != nil && sg.aggNoHold:
		rule = "pq-silver's rule attached without its hold (SMSG_SG_AGG_RULE=off: it ranks each group and writes the claim, " +
			"and holds none)"
	case sg.aggs != nil:
		rule = "pq-silver's rule attached"
	}
	return fmt.Sprintf("seacast-go configured as SEACAST on the %s beside the whole arm: %s; %s; no relations (the binding's lone type: "+
		"every link joined and a relation both ways, seacast.Config.LoneType), so a relay pushes each chunk to as many of its "+
		"links as its degree and offers it to the others, a node's heartbeat gossips to no link, and a source's pool is every "+
		"link; %s; every other setting the Q6 arm's (nodeConfig), as network 4's sp2 had them, where sp2 ran every kind on one "+
		"binding with relations: ask window %v, promise %v, park TTL %v, IHAVE limit %d a heartbeat (SEGMENT_IWANT_DISCIPLINE_MS, "+
		"SEGMENT_IHAVE_PARK_PROMISE_MS, SEGMENT_IHAVE_PARK_TTL_MS, SEGMENT_MAX_IHAVE_MESSAGES)",
		strings.Join(names, ", "), degrees, source, rule, sample.Window, sample.Promise, sample.ParkTTL, sample.MaxIHaveMessages)
}

// TestSmallSGSeacastFromEnv checks the SEACAST row's knobs: none without SMSG_SG_R, the fast degree and its uplink
// read and defaulted, and each bad or orphaned value refused.
func TestSmallSGSeacastFromEnv(t *testing.T) {
	env := func(kv ...string) func(string) string {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) string { return m[k] }
	}
	for _, c := range []struct {
		name string
		env  func(string) string
		want *smallSGSeacast
		bad  string
	}{
		{"unset", env(), nil, ""},
		{"r alone", env("SMSG_SG_R", "2"), &smallSGSeacast{r: 2}, ""},
		{"sp2's", env("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "6"), &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}, ""},
		{"fast at 200 Mbps", env("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "6", "SMSG_SG_FAST_MBPS", "200"), &smallSGSeacast{r: 2, rFast: 6, fastMbps: 200}, ""},
		{"r 0", env("SMSG_SG_R", "0"), nil, "bad SMSG_SG_R"},
		{"r not a number", env("SMSG_SG_R", "two"), nil, "bad SMSG_SG_R"},
		{"fast 0", env("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "0"), nil, "bad SMSG_SG_R_FAST"},
		{"Mbps 0", env("SMSG_SG_R", "2", "SMSG_SG_R_FAST", "6", "SMSG_SG_FAST_MBPS", "0"), nil, "bad SMSG_SG_FAST_MBPS"},
		{"fast without r", env("SMSG_SG_R_FAST", "6"), nil, "needs SMSG_SG_R"},
		{"Mbps without r", env("SMSG_SG_FAST_MBPS", "500"), nil, "needs SMSG_SG_R"},
		{"Mbps without fast", env("SMSG_SG_R", "2", "SMSG_SG_FAST_MBPS", "500"), nil, "needs it"},
	} {
		got, err := smallSGSeacastFromEnv(c.env)
		switch {
		case c.bad != "":
			if err == nil || !strings.Contains(err.Error(), c.bad) {
				t.Errorf("%s: %+v, %v; want an error naming %q", c.name, got, err, c.bad)
			}
		case err != nil || (got == nil) != (c.want == nil) || (got != nil && *got != *c.want):
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, c.want)
		}
	}
}

// TestSmallSGSeacastCheck checks where the SEACAST row runs: beside the whole arm, without SMSG_SG_WOOF, on the
// aggregates alone (not with another kind, nor on the payload, the votes, the columns or the PTC alone), without
// SEGMENT_GOSSIP_PACE; and that without the row nothing is refused here.
func TestSmallSGSeacastCheck(t *testing.T) {
	sc := &smallSGSeacast{r: 2}
	agg := map[string]bool{"aggregates": true}
	none := func(string) string { return "" }
	paced := func(k string) string {
		if k == "SEGMENT_GOSSIP_PACE" {
			return "16"
		}
		return ""
	}
	alone := "runs the aggregates alone"
	for _, c := range []struct {
		name   string
		sc     *smallSGSeacast
		arm    string
		woof   bool
		kinds  map[string]bool
		getenv func(string) string
		bad    string
	}{
		{"the row", sc, "whole", false, agg, none, ""},
		{"no row, phase", nil, "phase", false, map[string]bool{"aggregates": true, "payload": true}, paced, ""},
		{"beside the phase arm", sc, "phase", false, agg, none, "the phase arm gives its own"},
		{"with WOOF", sc, "whole", true, agg, none, "one of them"},
		{"two kinds", sc, "whole", false, map[string]bool{"aggregates": true, "ptc": true}, none, alone},
		{"the payload alone", sc, "whole", false, map[string]bool{"payload": true}, none, alone},
		{"the votes alone", sc, "whole", false, map[string]bool{"votes": true}, none, alone},
		{"the columns alone", sc, "whole", false, map[string]bool{"columns": true}, none, alone},
		{"the PTC alone", sc, "whole", false, map[string]bool{"ptc": true}, none, alone},
		{"SEGMENT_GOSSIP_PACE", sc, "whole", false, agg, paced, "would pace the whole arm's router too"},
	} {
		err := smallSGSeacastCheck(c.sc, c.arm, c.woof, c.kinds, c.getenv)
		switch {
		case c.bad == "" && err != nil:
			t.Errorf("%s: refused (%v), want it to run", c.name, err)
		case c.bad != "" && (err == nil || !strings.Contains(err.Error(), c.bad)):
			t.Errorf("%s: %v, want a refusal naming %q", c.name, err, c.bad)
		}
	}
}

// TestSmallSGSeacastDegree checks the row's degrees by uplink: the fast degree from the threshold up, r below it and
// without a fast degree.
func TestSmallSGSeacastDegree(t *testing.T) {
	sc := &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}
	for _, c := range []struct{ mbps, want int }{{10000, 6}, {500, 6}, {499, 2}, {50, 2}} {
		if got := sc.degree(c.mbps * simlibp2p.OneMbps); got != c.want {
			t.Errorf("at %d Mbps: degree %d, want %d", c.mbps, got, c.want)
		}
	}
	if got := (&smallSGSeacast{r: 3}).degree(10000 * simlibp2p.OneMbps); got != 3 {
		t.Errorf("without a fast degree, at 10000 Mbps: %d, want 3", got)
	}
}

// TestSmallSGSeacastOpts checks the row's node settings, as opts makes them for a slow and a fast node beside the
// whole arm (push degree 0 from the arm): the row's degrees as RNode and SourceR, relations off, and nothing of the
// WOOF preset (no SendOnce, no OneAskPerPeer, the Q6 arm's window).
func TestSmallSGSeacastOpts(t *testing.T) {
	t.Setenv("SEGMENT_SG_SOURCE_R", "")
	w := smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "aggregates"}, sg: true}}}
	sg := &smallSG{cp: newSeacastGoPath(t, 2), w: &w, n: 2, born: make([]time.Time, 2), offersOnly: make([]bool, 2),
		cfgs: make([]waggle.Config, 2), types: []seacast.TypeID{smallSGTypeAggregate}, seacast: &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500},
		stripe: -1, aggs: make([]*smallSGAggregate, 2)}
	sg.opts(0, 0, 50*simlibp2p.OneMbps)
	sg.opts(1, 0, 10000*simlibp2p.OneMbps)
	for i, want := range []int{2, 6} {
		nc, wc := sg.cfgs[i].Driver.Node, sg.cfgs[i].Driver.Writer
		if nc.RNode != want || nc.SourceR != want || nc.Relations || wc.SendOnce || nc.OneAskPerPeer || nc.Window != 200*time.Millisecond {
			t.Errorf("node %d: RNode %d, SourceR %d, relations %v, SendOnce %v, OneAskPerPeer %v, window %v; want %d, %d, false, false, false, 200ms",
				i, nc.RNode, nc.SourceR, nc.Relations, wc.SendOnce, nc.OneAskPerPeer, nc.Window, want, want)
		}
	}
}

// TestSmallSGSeacastKinds checks that the SEACAST row reads beside the whole arm on the aggregates alone, without
// SMSG_SG_WOOF, as sp2's degrees.
func TestSmallSGSeacastKinds(t *testing.T) {
	for k, v := range map[string]string{"SMSG_SG_KINDS": "aggregates", "SMSG_SG_R": "2", "SMSG_SG_R_FAST": "6", "SMSG_SG_GOSSIP_PACE": "16",
		"SMSG_SG_WOOF": "", "SEGMENT_STRUCTURED_IDS": "", "SEGMENT_WHOLE_PHASE_R": "", "SMSG_T0_KINDS": "", "SMSG_SG_FAST_MBPS": ""} {
		t.Setenv(k, v)
	}
	cfg := smallConfig{bg: []smallKindSpec{{name: "aggregates"}}}
	smallSGKindsFromEnv(t, &cfg, "whole")
	if cfg.sgWoof || cfg.sgSeacast == nil || *cfg.sgSeacast != (smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}) || !cfg.sgKinds["aggregates"] || cfg.sgPace != 16 {
		t.Errorf("WOOF %v, row %+v, kinds %v, pace %d; want no WOOF, sp2's degrees, the aggregates and 16", cfg.sgWoof, cfg.sgSeacast, cfg.sgKinds, cfg.sgPace)
	}
}

// TestSmallSGSeacastSetup checks the row's setup line: "configured as SEACAST", the degrees and how many nodes push at
// each (by uplink, also when the two degrees are equal), the source's degree (an override only above 0, as
// seacastGoPullKnobs takes it), no relations and what that does, pq-silver's rule, and the node settings nodeConfig
// reads from the environment; and that the WOOF arm's line stays empty.
func TestSmallSGSeacastSetup(t *testing.T) {
	w := smallWorkload{kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "aggregates"}, sg: true}}}
	sg := &smallSG{w: &w, aggs: make([]*smallSGAggregate, 3), seacast: &smallSGSeacast{r: 2, rFast: 6, fastMbps: 500}}
	uplinks := []int{10000 * simlibp2p.OneMbps, 50 * simlibp2p.OneMbps, 500 * simlibp2p.OneMbps}
	t.Setenv("SEGMENT_IHAVE_PARK_PROMISE_MS", "400")
	t.Setenv("SEGMENT_MAX_IHAVE_MESSAGES", "16830")
	t.Setenv("SEGMENT_IWANT_DISCIPLINE_MS", "")
	t.Setenv("SEGMENT_IHAVE_PARK_TTL_MS", "")
	for _, sourceR := range []string{"", "0"} {
		t.Setenv("SEGMENT_SG_SOURCE_R", sourceR)
		got := sg.seacastSetup(uplinks, newSeacastGoPath(t, 1).nodeConfig(0, 0, 0))
		for _, want := range []string{"seacast-go configured as SEACAST on the aggregates beside the whole arm: ",
			"push degree 2 (SMSG_SG_R), 6 at an uplink of at least 500 Mbps (SMSG_SG_R_FAST, SMSG_SG_FAST_MBPS): 2 nodes at 6, 1 at 2; ",
			"a source pushes at its node's degree (no SEGMENT_SG_SOURCE_R above 0); ", "no relations (the binding's lone type",
			"so a relay pushes each chunk to as many of its links as its degree and offers it to the others, a node's heartbeat " +
				"gossips to no link, and a source's pool is every link; ",
			"; pq-silver's rule attached; ",
			"ask window 200ms, promise 400ms, park TTL 30s, IHAVE limit 16830 a heartbeat (SEGMENT_IWANT_DISCIPLINE_MS, "} {
			if !strings.Contains(got, want) {
				t.Errorf("SEGMENT_SG_SOURCE_R %q: the setup line has no %q:\n%s", sourceR, want, got)
			}
		}
	}
	t.Setenv("SEGMENT_SG_SOURCE_R", "4")
	if got := sg.seacastSetup(uplinks, newSeacastGoPath(t, 1).nodeConfig(0, 0, 0)); !strings.Contains(got, "a source pushes at 4 (SEGMENT_SG_SOURCE_R)") {
		t.Errorf("with SEGMENT_SG_SOURCE_R=4: %s", got)
	}
	noHold := &smallSG{w: &w, aggs: sg.aggs, aggNoHold: true, seacast: sg.seacast}
	if got := noHold.seacastSetup(uplinks, seacast.Config{}); !strings.Contains(got, "; pq-silver's rule attached without its hold (SMSG_SG_AGG_RULE=off: ") {
		t.Errorf("SMSG_SG_AGG_RULE=off: the setup line doesn't say the rule holds nothing:\n%s", got)
	}
	same := &smallSG{w: &w, aggs: sg.aggs, seacast: &smallSGSeacast{r: 2, rFast: 2, fastMbps: 500}}
	if got := same.seacastSetup(uplinks, seacast.Config{}); !strings.Contains(got, ": 2 nodes at 2, 1 at 2; ") {
		t.Errorf("equal degrees: the fast nodes are not counted by uplink:\n%s", got)
	}
	if l := sg.woofSetup(); l != "" {
		t.Errorf("the WOOF arm's line beside the row: %q, want none", l)
	}
	if l := (&smallSG{}).seacastSetup(uplinks, seacast.Config{}); l != "" {
		t.Errorf("without the row: %q, want none", l)
	}
}
