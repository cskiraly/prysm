package segmentintegrationtest

import (
	"fmt"
	"strconv"
	"strings"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// orderingLine is the fork's ordering checks (seacast_order.go) summed over the nodes, at the
// horizon where the machine's snapshot was taken, live after the run otherwise (labelled): each
// honest count want 0; a faulty node's own acts apart (part 7, step 2b).
func (d *dasState) orderingLine() string {
	at, tot := "live", d.machAt
	if tot != nil {
		at = strconv.FormatInt(d.horizonAt.Milliseconds(), 10) + "ms"
	} else {
		tot = d.seacastTotal()
	}
	return fmt.Sprintf("ordering@%s: honest nodes (want 0 each): (i) before the header %d; (ii) holdings of nothing held %d, claim_all short of K %d; (iii) rebuilt cells sent before their decode %d; (iv) probes before the claim %d; decodes short of K %d, on a whole group %d; rebuilt cells sent after the expiry %d; faulty nodes: %d, %d, %d, %d, %d, %d, %d, %d",
		at, tot.OrdBeforeHeader.Load(), tot.OrdHoldingUnheld.Load(), tot.OrdClaimShort.Load(), tot.OrdRebuiltEarly.Load(), tot.OrdProbeBeforeClaim.Load(),
		tot.OrdDecodeShort.Load(), tot.OrdDecodeWhole.Load(), tot.OrdRebuiltExpired.Load(),
		tot.OrdFBeforeHeader.Load(), tot.OrdFHoldingUnheld.Load(), tot.OrdFClaimShort.Load(), tot.OrdFRebuiltEarly.Load(), tot.OrdFProbeBeforeClaim.Load(),
		tot.OrdFDecodeShort.Load(), tot.OrdFDecodeWhole.Load(), tot.OrdFRebuiltExpired.Load())
}

// Known answer 12, the defences case by case (part 7, step 2b): the group machine's events
// (WithSeacastEvents) per block, row subnet, event kind and the node's class in that row, counted
// from the node's router goroutine and snapshot at the horizon. The case of a subnet is the dump's
// structure: (a) an honest reconstructor on it, (b) only faulty ones, (c) none. The rows' map to
// subnets is each side's own draw (d11), so the comparison is per subnet, not per row.

// The node's class in a row, for the events.
const (
	ka12HonestRecon = iota
	ka12FaultyRecon
	ka12HonestMember
	ka12FaultyMember
	ka12Super
	ka12Other
	ka12Classes
)

type ka12Key struct{ sub, kind, cls int }

// noteMachineEvent counts one machine event of node i for root. Router goroutine of node i.
func (d *dasState) noteMachineEvent(i int, kind pubsub.SeacastEvent, root string) {
	// Under d.mu throughout: the root resolves and the event counts against the same block's map,
	// which newMessage swaps, and clears the events, under the same lock.
	d.mu.Lock()
	defer d.mu.Unlock()
	row, ok := d.rootRow[root]
	sub := -1
	if ok && row < len(d.rowMap) {
		sub = d.rowMap[row]
	}
	if sub < 0 {
		return // not a row of the current block (a column, or a group of another block)
	}
	own := i < len(d.rowSubnet) && d.rowSubnet[i] == sub
	faulty := d.faulty != nil && d.faulty[i]
	cls := ka12Other
	switch {
	case d.super[i]:
		cls = ka12Super
	case own && d.recon != nil && d.recon[i] && faulty:
		cls = ka12FaultyRecon
	case own && d.recon != nil && d.recon[i]:
		cls = ka12HonestRecon
	case own && faulty:
		cls = ka12FaultyMember
	case own:
		cls = ka12HonestMember
	}
	d.ka12Mu.Lock()
	if d.ka12 == nil {
		d.ka12 = map[ka12Key]int{}
	}
	d.ka12[ka12Key{sub, int(kind), cls}]++
	d.ka12Mu.Unlock()
}

// ka12Snapshot takes the events at the horizon. Any goroutine.
func (d *dasState) ka12Snapshot() map[ka12Key]int {
	d.ka12Mu.Lock()
	defer d.ka12Mu.Unlock()
	out := make(map[ka12Key]int, len(d.ka12))
	for k, v := range d.ka12 {
		out[k] = v
	}
	return out
}

// ka12Reset clears the events at a block's start. Any goroutine.
func (d *dasState) ka12Reset() {
	d.ka12Mu.Lock()
	d.ka12 = nil
	d.verdicts = nil
	d.ka12Mu.Unlock()
}

// noteVerdict counts one probe verdict (protocol-v2 §4.6, R5) on a row of the current block, by
// the claimant's class (faulty or not) and whether its own copy passed it. Router goroutine of
// the asking node.
func (d *dasState) noteVerdict(root string, claimant peer.ID, passed bool) {
	// Under d.mu throughout, as noteMachineEvent: the root resolves and the verdict counts against
	// the same block, which newMessage swaps and resets under the same lock.
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, current := d.rootRow[root]; !current {
		return
	}
	f := 0
	if j, ok := d.peerIdx[claimant]; ok && d.faulty != nil && d.faulty[j] {
		f = 1
	}
	p := 1
	if passed {
		p = 0
	}
	d.ka12Mu.Lock()
	if d.verdicts == nil {
		d.verdicts = &[2][2]int{}
	}
	d.verdicts[f][p]++
	d.ka12Mu.Unlock()
}

// verdictsSnapshot takes the verdicts at the horizon. Any goroutine.
func (d *dasState) verdictsSnapshot() *[2][2]int {
	d.ka12Mu.Lock()
	defer d.ka12Mu.Unlock()
	out := &[2][2]int{}
	if d.verdicts != nil {
		*out = *d.verdicts
	}
	return out
}

// verdictsLine is the probe's verdicts at the horizon (protocol-v2 §4.6, R5): passed and failed
// (penalised) by honest and by faulty claimants, over the block's rows.
func (d *dasState) verdictsLine() string {
	v, at := d.verdictsAt, strconv.FormatInt(d.horizonAt.Milliseconds(), 10)+"ms"
	if v == nil {
		v, at = d.verdictsSnapshot(), "live"
	}
	return fmt.Sprintf("probe verdicts@%s: honest claimants passed %d, failed %d; faulty claimants passed %d, failed %d",
		at, v[0][0], v[0][1], v[1][0], v[1][1])
}

// rowsByCaseLine is known answer 12's per-subnet record at the horizon: per subnet its case, the
// reconstructors honest and faulty on it, and the events: decodes by class (the honest
// reconstructors that decoded, the faulty, the honest and faulty members, supernodes), the probes
// asked, answered and broken, the member checks failed, the claims verified, the penalties, and
// the honest members' late decodes.
func (d *dasState) rowsByCaseLine() string {
	ev := d.ka12At
	at := strconv.FormatInt(d.horizonAt.Milliseconds(), 10) + "ms"
	if ev == nil {
		ev, at = d.ka12Snapshot(), "live"
	}
	S := d.cfg.rowSubnets
	hr, fr, hm := make([]int, S), make([]int, S), make([]int, S)
	for i := 1; i < d.n; i++ {
		if i >= len(d.rowSubnet) || d.super[i] || d.rowSubnet[i] < 0 || d.rowSubnet[i] >= S {
			continue
		}
		faulty := d.faulty != nil && d.faulty[i]
		switch {
		case d.recon != nil && d.recon[i] && faulty:
			fr[d.rowSubnet[i]]++
		case d.recon != nil && d.recon[i]:
			hr[d.rowSubnet[i]]++
		case !faulty:
			hm[d.rowSubnet[i]]++ // an honest member of the subnet, not a reconstructor
		}
	}
	sum := func(s int, k pubsub.SeacastEvent) int {
		n := 0
		for c := 0; c < ka12Classes; c++ {
			n += ev[ka12Key{s, int(k), c}]
		}
		return n
	}
	var b strings.Builder
	fmt.Fprintf(&b, "rows by case@%s: per subnet: case (a: an honest reconstructor, b: only faulty ones, c: none), reconstructors honest/faulty, honest members, decodes done by honest reconstructors/faulty reconstructors/honest members/faulty members/supernodes, probes asked/answered/broken, probes asked by honest members, member checks failed, verified, penalties, honest members' late decodes:", at)
	for s := 0; s < S; s++ {
		c := "c"
		if hr[s] > 0 {
			c = "a"
		} else if fr[s] > 0 {
			c = "b"
		}
		dd := int(pubsub.SeacastEvDecodeDone)
		fmt.Fprintf(&b, " s%d %s r%d/%d e%d d%d/%d/%d/%d/%d p%d/%d/%d q%d m%d v%d n%d l%d;", s, c, hr[s], fr[s], hm[s],
			ev[ka12Key{s, dd, ka12HonestRecon}], ev[ka12Key{s, dd, ka12FaultyRecon}], ev[ka12Key{s, dd, ka12HonestMember}],
			ev[ka12Key{s, dd, ka12FaultyMember}], ev[ka12Key{s, dd, ka12Super}],
			sum(s, pubsub.SeacastEvProbeAsked), sum(s, pubsub.SeacastEvProbeAnswered), sum(s, pubsub.SeacastEvProbeBroken),
			ev[ka12Key{s, int(pubsub.SeacastEvProbeAsked), ka12HonestMember}],
			sum(s, pubsub.SeacastEvMemberFailed), sum(s, pubsub.SeacastEvVerified), sum(s, pubsub.SeacastEvPenalty),
			ev[ka12Key{s, int(pubsub.SeacastEvLateDecode), ka12HonestMember}])
	}
	return strings.TrimSuffix(b.String(), ";")
}
