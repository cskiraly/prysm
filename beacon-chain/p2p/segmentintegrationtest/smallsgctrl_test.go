package segmentintegrationtest

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// The control messages each node reads on seacast-go, by message and by kind: how much of a node's download its offers,
// holdings and asks of each kind take, beside the kinds' data (the tracers' rxKind). A message counts at its reader;
// over the network what was read is what was sent and arrived.
const (
	smallSGCtrlOffer   = iota // a HAVE with its offer flag
	smallSGCtrlHolding        // a HAVE without it
	smallSGCtrlAsk            // a WANT
	smallSGCtrlJoin
	smallSGCtrlGraft
	smallSGCtrlPrune
	smallSGCtrlOther
	smallSGCtrlClasses
)

var smallSGCtrlNames = [smallSGCtrlClasses]string{"offers", "holdings", "asks", "joins", "grafts", "prunes", "other"}

// smallSGCtrl is every node's control reads, by class and by the message's type: msgs and bytes by node, at
// [class*(len(types)+1)+t], t the type's place in types or len(types) for another type; sent is the same bytes by the
// node that sent them, as its reader counted them. writes is each node's chunks written, at
// [kind*(len(types)+1)+t], kind seacastGoWriteKind's. rNode and sourceR are each node's push budgets as its binding
// runs them (sourceR the effective one: SourceR, else RNode). base, sentBase and writesBase are what the lines last
// reported.
type smallSGCtrl struct {
	types        []seacast.TypeID
	msgs, bytes  [][]atomic.Int64
	sent, writes [][]atomic.Int64
	rNode        []atomic.Int32
	sourceR      []atomic.Int32
	base         [][2][]int64
	sentBase     [][]int64
	writesBase   [][]int64
}

func newSmallSGCtrl(n int, types []seacast.TypeID) *smallSGCtrl {
	c := &smallSGCtrl{types: types, msgs: make([][]atomic.Int64, n), bytes: make([][]atomic.Int64, n),
		sent: make([][]atomic.Int64, n), writes: make([][]atomic.Int64, n), rNode: make([]atomic.Int32, n),
		sourceR: make([]atomic.Int32, n), base: make([][2][]int64, n), sentBase: make([][]int64, n), writesBase: make([][]int64, n)}
	w, ww := smallSGCtrlClasses*(len(types)+1), seacastGoWriteKinds*(len(types)+1)
	for i := range n {
		c.msgs[i], c.bytes[i], c.sent[i] = make([]atomic.Int64, w), make([]atomic.Int64, w), make([]atomic.Int64, w)
		c.writes[i] = make([]atomic.Int64, ww)
		c.base[i] = [2][]int64{make([]int64, w), make([]int64, w)}
		c.sentBase[i], c.writesBase[i] = make([]int64, w), make([]int64, ww)
	}
	return c
}

// place is type ty's place in types, len(types) for another type.
func (c *smallSGCtrl) place(ty seacast.TypeID) int {
	if p := slices.Index(c.types, ty); p >= 0 {
		return p
	}
	return len(c.types)
}

// count counts control message m of size bytes that node i read from node from (-1: not a node of the cell).
func (c *smallSGCtrl) count(i, from int, m wire.Message, size int) {
	if c == nil {
		return
	}
	class, t := smallSGCtrlOther, len(c.types)
	switch m := m.(type) {
	case wire.Have:
		class, t = smallSGCtrlHolding, c.place(m.Group.Type())
		if m.Offer {
			class = smallSGCtrlOffer
		}
	case wire.Want:
		class, t = smallSGCtrlAsk, c.place(m.Group.Type())
	case wire.Join:
		class, t = smallSGCtrlJoin, c.place(m.ObjectType)
	case wire.Graft:
		class, t = smallSGCtrlGraft, c.place(m.ObjectType)
	case wire.Prune:
		class, t = smallSGCtrlPrune, c.place(m.ObjectType)
	}
	at := class*(len(c.types)+1) + t
	c.msgs[i][at].Add(1)
	c.bytes[i][at].Add(int64(size))
	if from >= 0 {
		c.sent[from][at].Add(int64(size))
	}
}

// wroteChunk counts a chunk of type ty that node i wrote, of write kind kind (seacastGoWriteKind), when the binding
// reports its batch written: a chunk in a batch whose write fails is not counted, and one written just before a
// slot's line, in a batch that completes after it, counts in the next slot.
func (c *smallSGCtrl) wroteChunk(i int, ty seacast.TypeID, kind int) {
	if c == nil {
		return
	}
	c.writes[i][kind*(len(c.types)+1)+c.place(ty)].Add(1)
}

// budget keeps node i's push budgets as its binding runs them: RNode, and SourceR (Publish's r: SourceR, else RNode).
func (c *smallSGCtrl) budget(i, rNode, sourceR int) {
	if c == nil {
		return
	}
	if sourceR == 0 {
		sourceR = rNode
	}
	c.rNode[i].Store(int32(rNode))     // lint:ignore uintcast -- a push budget, a few peers.
	c.sourceR[i].Store(int32(sourceR)) // lint:ignore uintcast -- a push budget, a few peers.
}

// line is the control reads since the last line (slot 1's since setup: the setup's joins and grafts, and no offer,
// holding or ask, which need data), for slot s: each kind's classes with their messages and bytes over the network,
// and a node's bytes at p50 and at most; then each tier's mean bytes a node over every class and kind. kind names a
// type, class and classes are the nodes' tiers. Read in the slot's global step. "" without the arm.
func (c *smallSGCtrl) line(s int, kind func(seacast.TypeID) string, class []string, classes []string) string {
	if c == nil {
		return ""
	}
	n, w := len(c.msgs), smallSGCtrlClasses*(len(c.types)+1)
	dm, db := make([][]int64, n), make([][]int64, n)
	for i := range n {
		dm[i], db[i] = make([]int64, w), make([]int64, w)
		for a := range w {
			m, b := c.msgs[i][a].Load(), c.bytes[i][a].Load()
			dm[i][a], db[i][a] = m-c.base[i][0][a], b-c.base[i][1][a]
			c.base[i][0][a], c.base[i][1][a] = m, b
		}
	}
	var kinds []string
	for t := 0; t <= len(c.types); t++ {
		name := "other types"
		if t < len(c.types) {
			name = kind(c.types[t])
		}
		var parts []string
		for cl := range smallSGCtrlClasses {
			a := cl*(len(c.types)+1) + t
			var msgs, bytes int64
			per := make([]int64, n)
			for i := range n {
				msgs, bytes, per[i] = msgs+dm[i][a], bytes+db[i][a], db[i][a]
			}
			if msgs == 0 {
				continue
			}
			slices.Sort(per)
			parts = append(parts, fmt.Sprintf("%s %d (%d B; a node p50 %d B, max %d B)", smallSGCtrlNames[cl], msgs, bytes, per[n/2], per[n-1]))
		}
		if len(parts) > 0 {
			kinds = append(kinds, fmt.Sprintf("%s: %s", name, strings.Join(parts, ", ")))
		}
	}
	var tiers []string
	for _, name := range classes {
		var sum int64
		nodes := 0
		for i := range n {
			if class[i] != name {
				continue
			}
			nodes++
			for a := range w {
				sum += db[i][a]
			}
		}
		if nodes > 0 {
			tiers = append(tiers, fmt.Sprintf("%s %d B", name, sum/int64(nodes)))
		}
	}
	return fmt.Sprintf("seacast-go control read, slot %d (since the last line; slot 1's since setup): %s | a node's mean by tier: %s",
		s+1, strings.Join(kinds, " | "), strings.Join(tiers, ", "))
}

// sentLine is, for slot s, each tier's sends since the last sentLine (slot 1's since setup): its nodes' push budgets
// (one value, or the tier's lowest-highest), each node's control bytes sent by class at p50 and p99 (counted at their readers, so a message a link lost is not
// in it), and each node's chunks written of each kind by write kind at p50 and p99. kind, class and classes as line's.
// Read in the slot's global step. "" without the arm.
func (c *smallSGCtrl) sentLine(s int, kind func(seacast.TypeID) string, class []string, classes []string) string {
	if c == nil {
		return ""
	}
	n, T := len(c.sent), len(c.types)+1
	w, ww := smallSGCtrlClasses*T, seacastGoWriteKinds*T
	ds, dw := make([][]int64, n), make([][]int64, n)
	for i := range n {
		ds[i], dw[i] = make([]int64, w), make([]int64, ww)
		for a := range w {
			v := c.sent[i][a].Load()
			ds[i][a], c.sentBase[i][a] = v-c.sentBase[i][a], v
		}
		for a := range ww {
			v := c.writes[i][a].Load()
			dw[i][a], c.writesBase[i][a] = v-c.writesBase[i][a], v
		}
	}
	q := func(v []int64) string {
		p50, p99 := smallMedianP99(v)
		return fmt.Sprintf("%d/%d", p50, p99)
	}
	spread := func(v []int32) string {
		lo, hi := slices.Min(v), slices.Max(v)
		if lo == hi {
			return fmt.Sprint(lo)
		}
		return fmt.Sprintf("%d-%d", lo, hi)
	}
	var tiers []string
	for _, name := range classes {
		var nodes []int
		for i := range n {
			if class[i] == name {
				nodes = append(nodes, i)
			}
		}
		if len(nodes) == 0 {
			continue
		}
		var rs, srs []int32
		for _, i := range nodes {
			rs, srs = append(rs, c.rNode[i].Load()), append(srs, c.sourceR[i].Load())
		}
		var ctrl []string
		for cl := range smallSGCtrlClasses {
			per := make([]int64, len(nodes))
			var any bool
			for j, i := range nodes {
				for t := range T {
					per[j] += ds[i][cl*T+t]
				}
				any = any || per[j] != 0
			}
			if any {
				ctrl = append(ctrl, smallSGCtrlNames[cl]+" "+q(per))
			}
		}
		var chunks []string
		for t := range T {
			name := "other types"
			if t < len(c.types) {
				name = kind(c.types[t])
			}
			var parts []string
			for k := range seacastGoWriteKinds {
				per := make([]int64, len(nodes))
				var any bool
				for j, i := range nodes {
					per[j] = dw[i][k*T+t]
					any = any || per[j] != 0
				}
				if any {
					parts = append(parts, smallSGWriteKindNames[k]+" "+q(per))
				}
			}
			if len(parts) > 0 {
				chunks = append(chunks, name+" "+strings.Join(parts, " "))
			}
		}
		none := func(v []string) string {
			if len(v) == 0 {
				return "none"
			}
			return strings.Join(v, ", ")
		}
		tiers = append(tiers, fmt.Sprintf("%s (%d nodes, RNode %s, source r %s): control sent B %s; chunks written %s", name,
			len(nodes), spread(rs), spread(srs), none(ctrl), none(chunks)))
	}
	return fmt.Sprintf("seacast-go sends by tier, slot %d (since the last line; slot 1's since setup; push budgets a tier's "+
		"value or lowest-highest; bytes and chunks a node's p50/p99; control counted at its readers): %s", s+1, strings.Join(tiers, " | "))
}

// smallSGWriteKindNames names seacastGoWriteKind's kinds in sentLine.
var smallSGWriteKindNames = [seacastGoWriteKinds]string{"pushed", "answered", "repair", "other"}

// smallSGKindName is type ty's kind name in SMSG_SG_KINDS, or its number.
func smallSGKindName(ty seacast.TypeID) string {
	for name, t := range smallSGTypes {
		if t == ty {
			return name
		}
	}
	return fmt.Sprintf("type %d", ty)
}

// The control lines count each message once at its reader, and once at its sender, by class and kind, per node and
// since the last line; the sends line also counts each node's chunk writes by kind and its push budgets. A node's p50
// is the upper middle node's, as smallMedianP99 takes it.
func TestSmallSGCtrlLine(t *testing.T) {
	types := []seacast.TypeID{smallSGTypePTC, smallSGTypeVote}
	c := newSmallSGCtrl(2, types)
	vote := seacast.NewGroupID(smallSGTypeVote, [32]byte{1}, 0)
	c.count(0, 1, wire.Have{Group: vote, Offer: true}, 80)
	c.count(0, 1, wire.Have{Group: vote, Offer: true}, 80)
	c.count(1, 0, wire.Have{Group: vote, Offer: true}, 82)
	c.count(1, 0, wire.Have{Group: vote}, 70)
	c.count(1, 0, wire.Want{Group: vote}, 60)
	c.count(0, -1, wire.Join{ObjectType: smallSGTypePTC}, 30)
	c.count(0, 1, wire.Graft{ObjectType: seacast.TypeColumn}, 20)
	c.count(1, 0, wire.Evidence{}, 10)
	c.wroteChunk(0, smallSGTypeVote, seacastGoWritePush)
	c.wroteChunk(0, smallSGTypeVote, seacastGoWritePush)
	c.wroteChunk(0, smallSGTypeVote, seacastGoWriteAnswer)
	c.wroteChunk(1, smallSGTypePTC, seacastGoWritePush)
	c.wroteChunk(1, seacast.TypeColumn, seacastGoWriteRepair)
	c.budget(0, 6, 2)
	c.budget(1, 2, 0)
	tiers := []string{"pools", "home"}
	got := c.line(0, smallSGKindName, tiers, tiers)
	want := "seacast-go control read, slot 1 (since the last line; slot 1's since setup): " +
		"ptc: joins 1 (30 B; a node p50 30 B, max 30 B) | " +
		"votes: offers 3 (242 B; a node p50 160 B, max 160 B), holdings 1 (70 B; a node p50 70 B, max 70 B), asks 1 (60 B; a node p50 60 B, max 60 B) | " +
		"other types: grafts 1 (20 B; a node p50 20 B, max 20 B), other 1 (10 B; a node p50 10 B, max 10 B) | " +
		"a node's mean by tier: pools 210 B, home 222 B"
	if got != want {
		t.Fatalf("line\n got %s\nwant %s", got, want)
	}
	got = c.sentLine(0, smallSGKindName, tiers, tiers)
	want = "seacast-go sends by tier, slot 1 (since the last line; slot 1's since setup; push budgets a tier's value or lowest-highest; " +
		"bytes and chunks a node's p50/p99; control counted at its readers): " +
		"pools (1 nodes, RNode 6, source r 2): control sent B offers 82/82, holdings 70/70, asks 60/60, other 10/10; chunks written votes pushed 2/2 answered 1/1 | " +
		"home (1 nodes, RNode 2, source r 2): control sent B offers 160/160, grafts 20/20; chunks written ptc pushed 1/1, other types repair 1/1"
	if got != want {
		t.Fatalf("sends line\n got %s\nwant %s", got, want)
	}
	c.count(0, 1, wire.Have{Group: vote, Offer: true}, 80)
	c.wroteChunk(0, smallSGTypeVote, seacastGoWritePush)
	got = c.line(1, smallSGKindName, tiers, tiers)
	want = "seacast-go control read, slot 2 (since the last line; slot 1's since setup): " +
		"votes: offers 1 (80 B; a node p50 80 B, max 80 B) | a node's mean by tier: pools 80 B, home 0 B"
	if got != want {
		t.Fatalf("second line\n got %s\nwant %s", got, want)
	}
	got = c.sentLine(1, smallSGKindName, tiers, tiers)
	want = "seacast-go sends by tier, slot 2 (since the last line; slot 1's since setup; push budgets a tier's value or lowest-highest; " +
		"bytes and chunks a node's p50/p99; control counted at its readers): " +
		"pools (1 nodes, RNode 6, source r 2): control sent B none; chunks written votes pushed 1/1 | " +
		"home (1 nodes, RNode 2, source r 2): control sent B offers 80/80; chunks written none"
	if got != want {
		t.Fatalf("second sends line\n got %s\nwant %s", got, want)
	}
	var nilCtrl *smallSGCtrl
	nilCtrl.count(0, 1, wire.Have{}, 1)
	nilCtrl.wroteChunk(0, smallSGTypeVote, seacastGoWritePush)
	nilCtrl.budget(0, 1, 1)
	if l, sl := nilCtrl.line(0, smallSGKindName, nil, nil), nilCtrl.sentLine(0, smallSGKindName, nil, nil); l != "" || sl != "" {
		t.Fatalf("without the arm the lines are %q and %q, want none", l, sl)
	}
}
