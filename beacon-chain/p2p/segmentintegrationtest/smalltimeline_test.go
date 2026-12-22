package segmentintegrationtest

import (
	"bufio"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"google.golang.org/protobuf/proto"
)

// SMSG_TIMELINE_MS=<ms> with SMSG_TIMELINE_OUT=<path>: a slot's traffic and deliveries over time, in bins of <ms> of
// virtual time from the slot's start, written as a CSV at <path> when the cell ends. It counts only, and changes
// nothing the cell does.
//
//   - data: each node's tracer adds each rpc.Publish's data to its topic's kind, as the bytes by kind's counters do
//     (received, duplicates included; sent: handed to the writers, frames the writer later cancels included), in the
//     bin of the moment it counts it.
//   - control: the same for each control message's bytes, by type: IHAVE, IWANT, IDONTWANT (which carries SEACAST's
//     HAVE bitmaps and the hose's acks), GRAFT, PRUNE, and other (the rest of the control field: the extensions and
//     the fields' framing outside the five). The six sum to the protobuf size of the control field, which is what
//     the wire lines' traced control counts.
//   - outside gossipsub (SMSG_SG_KINDS): the kinds the cell carries on seacast-go's Waggle binding, or on sukunrt's
//     woof package. A chunk of the cell's messages counts as data where the per-node byte lines count its kind
//     (rxKind, txKind). Over the binding, a received chunk counts its pieces as the node reads it, and a sent one,
//     when its write is done, the bytes the binding wrote as its data (driver.WrittenChunk.Bytes). For the
//     aggregates these include the 2,800-byte claim that pq-silver's rule attaches to a group's first chunk to a peer
//     not yet told of the group, so their tx_data exceeds their rx_data. Over the woof package, a chunk message
//     counts whole (chunk, proof, id and framing), sent when the package hands it to go-waggle and received when it
//     reaches the package. A chunk of a group or aggregate outside the cell counts in no kind's bins, as in no kind's
//     byte line, although the tracer's external counts take it. Every other message is control of a type of its own.
//     Over the binding that is its wire type (smallSGCtlTypes: "sg_join", "sg_offer", ...), received as the node
//     reads it; the binding has no hook for the control it sends, so its tx_ctl counts each control message when its
//     receiver reads it, for the sender, in the bin of that read. Over the woof package it is "woof_meta", a metadata
//     message of any aggregate, sent and received as the chunk messages are and as the engine's slot line counts it
//     (the tracer takes a received one, not a sent one). The control types of a cell are gossipsub's six, then these
//     (the CSV's header names them).
//   - arrivals: each (message, member) pair's delivery, the publisher excluded, as the kind lines count the pairs:
//     the records' arrival, in the bin of its delay from the message's slot's start.
//   - link: each node's packets as its access link carried them (simnet's LinkTap, a partitioned cell only): sent
//     as a packet leaves the node's uplink, after its rate limit, and received as one leaves its downlink. The data
//     and control series above date a message or chunk when the node queues it to send, or when it has arrived
//     whole; the link series date the bytes when the link carries them, all kinds and headers together.
//
// A bin b holds what happened in (b·ms, (b+1)·ms] after the slot's start, bin 0 also the start itself, so a count by
// the cutoff (at most the slot's start plus the cutoff) is a sum of whole bins when the cutoff is a multiple of ms.
// The counters change slot where the slot's counters are reset (the slot's start, at the global step), so a slot's
// bins sum to what the slot's report reads. Data and control after the last slot's end are counted apart (the
// header's "after the last slot"), and so are arrivals after their slot's end.
//
// The CSV has one row per (slot, tier, series, bin) with a nonzero value: slot (1-based), tier, nodes (the tier's),
// series (rx_data, tx_data, rx_ctl, tx_ctl, arrivals, rx_link, tx_link), what (a kind, a control type, or "all" for
// the link), t_ms (the bin's end, in ms
// after the slot's start), and value (bytes, or pairs), summed over the tier's nodes. Its first lines, starting
// with "#", give the bin, the kinds' releases and cutoffs, and the counts outside the bins.

// smallTimelineCtl are gossipsub's control types, in the CSV's order.
var smallTimelineCtl = []string{"ihave", "iwant", "idontwant", "graft", "prune", "other"}

// smallTimelineExtra is the control types a cell counts outside gossipsub, after gossipsub's, and the header line that
// says how it counts them; zero without SMSG_SG_KINDS.
type smallTimelineExtra struct {
	types []string
	note  string
}

type smallTimeline struct {
	bin   int64 // the bin, in ns
	bins  int   // bins a slot
	slots int
	nk    int // kinds
	out   string
	// ctl is the control types: gossipsub's (smallTimelineCtl), then the extra's, from index len(smallTimelineCtl).
	ctl  []string
	note string // the extra's header line, "" without one
	// cur is the slot the counters add to (-1 before the first slot's start) and start its start, virtual
	// UnixNano; slotAt is each slot's start. Set at each slot's reset, in the global step.
	cur    atomic.Int32
	start  atomic.Int64
	slotAt []atomic.Int64
	// t0 is each partition's start of the slots (one bubble: index 0), for the check that they agree.
	t0 []atomic.Int64
	// after is the data and control counted after the last slot's end, sent and received.
	afterRx, afterTx atomic.Int64
	// Each node's counters, flat: data [slot][kind][bin] and control [slot][type][bin].
	rx, tx, crx, ctx [][]atomic.Int64
	// Each node's link counters, [slot][bin], and the link's bytes after the last slot's end (nil without
	// partitions: the link tap needs them).
	lrx, ltx                 [][]atomic.Int64
	afterLinkRx, afterLinkTx atomic.Int64
}

// newSmallTimeline reads SMSG_TIMELINE_MS and SMSG_TIMELINE_OUT; nil when the first is unset. extra is the control
// types counted outside gossipsub.
func newSmallTimeline(t *testing.T, cfg smallConfig, n, kinds, parts int, extra smallTimelineExtra) *smallTimeline {
	t.Helper()
	v := os.Getenv("SMSG_TIMELINE_MS")
	if v == "" {
		if os.Getenv("SMSG_TIMELINE_OUT") != "" {
			t.Fatalf("SMSG_TIMELINE_OUT needs SMSG_TIMELINE_MS")
		}
		return nil
	}
	ms, err := strconv.Atoi(v)
	bin := time.Duration(ms) * time.Millisecond
	if err != nil || ms <= 0 || cfg.slot%bin != 0 {
		t.Fatalf("bad SMSG_TIMELINE_MS %q: want a whole number of ms that divides the slot (%v)", v, cfg.slot)
	}
	out := os.Getenv("SMSG_TIMELINE_OUT")
	if out == "" {
		t.Fatalf("SMSG_TIMELINE_MS needs SMSG_TIMELINE_OUT, the CSV's path")
	}
	tl := &smallTimeline{bin: int64(bin), bins: int(cfg.slot / bin), slots: cfg.slots, nk: kinds, out: out,
		ctl: append(slices.Clone(smallTimelineCtl), extra.types...), note: extra.note,
		slotAt: make([]atomic.Int64, cfg.slots), t0: make([]atomic.Int64, max(parts, 1)),
		rx: make([][]atomic.Int64, n), tx: make([][]atomic.Int64, n), crx: make([][]atomic.Int64, n), ctx: make([][]atomic.Int64, n)}
	tl.cur.Store(-1)
	nd, nc := cfg.slots*kinds*tl.bins, cfg.slots*len(tl.ctl)*tl.bins
	for i := range n {
		tl.rx[i], tl.tx[i] = make([]atomic.Int64, nd), make([]atomic.Int64, nd)
		tl.crx[i], tl.ctx[i] = make([]atomic.Int64, nc), make([]atomic.Int64, nc)
	}
	link := "no link counts (they need SMSG_PARTS)"
	if parts > 0 {
		tl.lrx, tl.ltx = make([][]atomic.Int64, n), make([][]atomic.Int64, n)
		for i := range n {
			tl.lrx[i], tl.ltx[i] = make([]atomic.Int64, cfg.slots*tl.bins), make([]atomic.Int64, cfg.slots*tl.bins)
		}
		link = "each node's link bytes, sent and received, as the link carried them"
	}
	t.Logf("timeline (SMSG_TIMELINE_MS): bins of %v over each of %d slots (%d a slot), data by kind and control by type, sent and received, and each kind's arrivals; %s; written to %s at the end; counters %d MiB",
		bin, cfg.slots, tl.bins, link, out, n*2*(nd+nc+cfg.slots*tl.bins)*8>>20)
	return tl
}

// startOf notes partition part's start of the slots.
func (tl *smallTimeline) startOf(part int, t0 time.Time) {
	if tl != nil {
		tl.t0[part].Store(t0.UnixNano())
	}
}

// startSlot moves the counters to slot s, which starts at at. In the global step, where the slot's counters are reset.
func (tl *smallTimeline) startSlot(s int, at time.Time) {
	if tl == nil {
		return
	}
	tl.slotAt[s].Store(at.UnixNano())
	tl.start.Store(at.UnixNano())
	tl.cur.Store(int32(s)) // lint:ignore uintcast -- a slot index.
}

// binOf is the bin of d ns after a slot's start: (b·bin, (b+1)·bin], bin 0 from the start itself.
func (tl *smallTimeline) binOf(d int64) int {
	if d <= 0 {
		return 0
	}
	return int((d+tl.bin-1)/tl.bin) - 1
}

// externalData adds n bytes of kind c's data that node i sent or received outside gossipsub now to the slot's bins.
func (tl *smallTimeline) externalData(i, c int, n int64, sent bool) {
	if tl == nil {
		return
	}
	s, b, ok := tl.binNow(n, sent)
	if !ok {
		return
	}
	data := tl.rx[i]
	if sent {
		data = tl.tx[i]
	}
	data[(s*tl.nk+c)*tl.bins+b].Add(n)
}

// externalCtl adds n bytes of control that node i sent or received outside gossipsub now to the slot's bins, as the
// extra's control type typ (tl.ctl[len(smallTimelineCtl)+typ]).
func (tl *smallTimeline) externalCtl(i, typ int, n int64, sent bool) {
	if tl == nil {
		return
	}
	s, b, ok := tl.binNow(n, sent)
	if !ok {
		return
	}
	ctl := tl.crx[i]
	if sent {
		ctl = tl.ctx[i]
	}
	ctl[(s*len(tl.ctl)+len(smallTimelineCtl)+typ)*tl.bins+b].Add(n)
}

// binNow is the slot and bin of now, for n bytes sent or received; not ok before the first slot's start, and after the
// last slot's end, where it counts them apart.
func (tl *smallTimeline) binNow(n int64, sent bool) (s, b int, ok bool) {
	s = int(tl.cur.Load())
	if s < 0 {
		return 0, 0, false
	}
	b = tl.binOf(time.Now().UnixNano() - tl.start.Load())
	if b >= tl.bins {
		if sent {
			tl.afterTx.Add(n)
		} else {
			tl.afterRx.Add(n)
		}
		return 0, 0, false
	}
	return s, b, true
}

// link adds bytes that node i's access link carried now to the slot's bins: up as they left its uplink, down as
// they left its downlink. gossipsim's LinkTap; it runs on the link's goroutine.
func (tl *smallTimeline) link(i int, up bool, bytes int) {
	s := int(tl.cur.Load())
	if s < 0 || i < 0 || i >= len(tl.ltx) {
		return
	}
	b := tl.binOf(time.Now().UnixNano() - tl.start.Load())
	if b >= tl.bins {
		if up {
			tl.afterLinkTx.Add(int64(bytes))
		} else {
			tl.afterLinkRx.Add(int64(bytes))
		}
		return
	}
	if up {
		tl.ltx[i][s*tl.bins+b].Add(int64(bytes))
	} else {
		tl.lrx[i][s*tl.bins+b].Add(int64(bytes))
	}
}

// count adds node i's rpc to the slot's bins, sent or received.
func (tl *smallTimeline) count(i int, topicKind map[string]int, rpc *pubsub.RPC, sent bool) {
	s := int(tl.cur.Load())
	if s < 0 {
		return
	}
	b := tl.binOf(time.Now().UnixNano() - tl.start.Load())
	if b >= tl.bins {
		n := int64(0)
		for _, m := range rpc.Publish {
			if _, ok := topicKind[m.GetTopic()]; ok {
				n += int64(len(m.Data))
			}
		}
		if rpc.Control != nil {
			n += int64(proto.Size(rpc.Control))
		}
		if sent {
			tl.afterTx.Add(n)
		} else {
			tl.afterRx.Add(n)
		}
		return
	}
	data, ctl := tl.rx[i], tl.crx[i]
	if sent {
		data, ctl = tl.tx[i], tl.ctx[i]
	}
	for _, m := range rpc.Publish {
		if c, ok := topicKind[m.GetTopic()]; ok {
			data[(s*tl.nk+c)*tl.bins+b].Add(int64(len(m.Data)))
		}
	}
	c := rpc.Control
	if c == nil {
		return
	}
	total := int64(proto.Size(c))
	if total == 0 {
		return
	}
	named := int64(0)
	add := func(typ int, n int64) {
		if n > 0 {
			ctl[(s*len(tl.ctl)+typ)*tl.bins+b].Add(n)
			named += n
		}
	}
	// Each element of a repeated field of the control message: its tag (fields 1-5: one byte), its length's
	// varint, and itself.
	elem := func(m proto.Message) int64 {
		n := proto.Size(m)
		return int64(1 + smallVarintLen(n) + n)
	}
	var ih, iw, idw, gr, pr int64
	for _, x := range c.Ihave {
		ih += elem(x)
	}
	for _, x := range c.Iwant {
		iw += elem(x)
	}
	for _, x := range c.Idontwant {
		idw += elem(x)
	}
	for _, x := range c.Graft {
		gr += elem(x)
	}
	for _, x := range c.Prune {
		pr += elem(x)
	}
	add(0, ih)
	add(1, iw)
	add(2, idw)
	add(3, gr)
	add(4, pr)
	add(5, total-named)
}

// smallVarintLen is the length of n's protobuf varint.
func smallVarintLen(n int) int {
	l := 1
	for n >= 0x80 {
		n >>= 7
		l++
	}
	return l
}

// smallTimelineSums is one slot's bins summed over each tier's nodes: data and control, received and sent, by tier.
type smallTimelineSums struct {
	rx, tx, crx, ctx map[string][]int64 // tier -> [kind or type][bin], flat
	lrx, ltx         map[string][]int64 // tier -> [bin]; empty without the link counts
}

func (tl *smallTimeline) sums(w *smallWorkload, s int) smallTimelineSums {
	nc := len(tl.ctl)
	out := smallTimelineSums{rx: map[string][]int64{}, tx: map[string][]int64{}, crx: map[string][]int64{}, ctx: map[string][]int64{},
		lrx: map[string][]int64{}, ltx: map[string][]int64{}}
	for _, name := range w.classes {
		out.rx[name], out.tx[name] = make([]int64, tl.nk*tl.bins), make([]int64, tl.nk*tl.bins)
		out.crx[name], out.ctx[name] = make([]int64, nc*tl.bins), make([]int64, nc*tl.bins)
		out.lrx[name], out.ltx[name] = make([]int64, tl.bins), make([]int64, tl.bins)
	}
	for i := range tl.rx {
		name := w.class[i]
		d0, c0 := s*tl.nk*tl.bins, s*nc*tl.bins
		for j := range tl.nk * tl.bins {
			out.rx[name][j] += tl.rx[i][d0+j].Load()
			out.tx[name][j] += tl.tx[i][d0+j].Load()
		}
		for j := range nc * tl.bins {
			out.crx[name][j] += tl.crx[i][c0+j].Load()
			out.ctx[name][j] += tl.ctx[i][c0+j].Load()
		}
		if tl.ltx != nil {
			for b := range tl.bins {
				out.lrx[name][b] += tl.lrx[i][s*tl.bins+b].Load()
				out.ltx[name][b] += tl.ltx[i][s*tl.bins+b].Load()
			}
		}
	}
	return out
}

// outsideSums is one slot's bins summed over every tier: each kind's data and each control type counted outside
// gossipsub, received/sent, for the known answers against the binding's and the engine's slot lines.
func (tl *smallTimeline) outsideSums(w *smallWorkload, sum smallTimelineSums) string {
	var parts []string
	add := func(what string, rx, tx map[string][]int64, j int) {
		var r, s int64
		for _, name := range w.classes {
			for b := range tl.bins {
				r += rx[name][j*tl.bins+b]
				s += tx[name][j*tl.bins+b]
			}
		}
		parts = append(parts, fmt.Sprintf("%s %d/%d", what, r, s))
	}
	for c, k := range w.kinds {
		add("data "+k.spec.name, sum.rx, sum.tx, c)
	}
	for typ := len(smallTimelineCtl); typ < len(tl.ctl); typ++ {
		add(tl.ctl[typ], sum.crx, sum.ctx, typ)
	}
	return strings.Join(parts, ", ")
}

// write writes the CSV and logs, by slot and tier, the bins' sums of received data and control (known answer:
// the wire line's traced data and control of that slot and tier), each kind's arrivals within its slot and by its
// cutoff (known answer: the kind line's pairs less its undelivered at the slot's end, and its count by the cutoff),
// and each kind's bytes in the bins before its release in the first slot (known answer: none).
func (tl *smallTimeline) write(t *testing.T, w *smallWorkload, rec *smallRecords, n int) {
	t.Helper()
	if tl == nil {
		return
	}
	t0 := tl.t0[0].Load()
	differ := 0
	for p := range tl.t0 {
		if tl.t0[p].Load() != t0 {
			differ++
		}
	}
	f, err := os.Create(tl.out)
	if err != nil {
		t.Errorf("timeline: %v", err)
		return
	}
	bw := bufio.NewWriter(f)
	ms := tl.bin / int64(time.Millisecond)
	fmt.Fprintf(bw, "# timeline: bins of %d ms, %d a slot, %d slots; partitions whose start of the slots differs from partition 0's: %d\n", ms, tl.bins, tl.slots, differ)
	fmt.Fprintf(bw, "# after the last slot's end (not in the bins): data and control received %d, sent %d\n", tl.afterRx.Load(), tl.afterTx.Load())
	if tl.ltx != nil {
		fmt.Fprintf(bw, "# link: rx_link and tx_link are each node's packets as its access link carried them (all kinds, headers included), sent as they left its uplink and received as they left its downlink; after the last slot's end, received %d, sent %d\n",
			tl.afterLinkRx.Load(), tl.afterLinkTx.Load())
	}
	if tl.note != "" {
		fmt.Fprintf(bw, "# %s\n", tl.note)
	}
	for _, k := range w.kinds {
		fmt.Fprintf(bw, "# kind %s: release %d ms, cutoff %d ms after the slot's start\n", k.spec.name, k.spec.at.Milliseconds(), k.spec.cutoff.Milliseconds())
	}
	nodes := map[string]int{}
	for i := range n {
		nodes[w.class[i]]++
	}
	fmt.Fprintln(bw, "slot,tier,nodes,series,what,t_ms,value")
	row := func(s int, tier, series, what string, b int, v int64) {
		if v != 0 {
			fmt.Fprintf(bw, "%d,%s,%d,%s,%s,%d,%d\n", s+1, tier, nodes[tier], series, what, int64(b+1)*ms, v)
		}
	}
	for s := range tl.slots {
		sum := tl.sums(w, s)
		at := tl.slotAt[s].Load()
		// Arrivals by tier, kind and bin, within the slot; after it, apart.
		arr := map[string][]int64{}
		late, cut := map[string][]int64{}, map[string][]int64{}
		for _, name := range w.classes {
			arr[name], late[name], cut[name] = make([]int64, tl.nk*tl.bins), make([]int64, tl.nk), make([]int64, tl.nk)
		}
		for k := s * w.perSlot; k < (s+1)*w.perSlot; k++ {
			if rec.skipped[k].Load() || rec.pub[k].Load() == 0 {
				continue
			}
			c := w.kind[k]
			cutoff := at + int64(w.kinds[c].spec.cutoff)
			for i := range n {
				if i == w.pub[k] || !w.isMember(i, k) {
					continue
				}
				a := rec.arr[i][k].Load()
				if a == 0 {
					continue
				}
				name := w.class[i]
				if a <= cutoff {
					cut[name][c]++
				}
				if b := tl.binOf(a - at); b < tl.bins {
					arr[name][c*tl.bins+b]++
				} else {
					late[name][c]++
				}
			}
		}
		for _, name := range w.classes {
			var data, ctl int64
			for c, k := range w.kinds {
				for b := range tl.bins {
					data += sum.rx[name][c*tl.bins+b]
					row(s, name, "rx_data", k.spec.name, b, sum.rx[name][c*tl.bins+b])
					row(s, name, "tx_data", k.spec.name, b, sum.tx[name][c*tl.bins+b])
				}
			}
			for typ, what := range tl.ctl {
				for b := range tl.bins {
					ctl += sum.crx[name][typ*tl.bins+b]
					row(s, name, "rx_ctl", what, b, sum.crx[name][typ*tl.bins+b])
					row(s, name, "tx_ctl", what, b, sum.ctx[name][typ*tl.bins+b])
				}
			}
			var lrx, ltx, lrxMax, ltxMax int64
			for b := range sum.ltx[name] {
				lrx += sum.lrx[name][b]
				ltx += sum.ltx[name][b]
				lrxMax, ltxMax = max(lrxMax, sum.lrx[name][b]), max(ltxMax, sum.ltx[name][b])
				row(s, name, "rx_link", "all", b, sum.lrx[name][b])
				row(s, name, "tx_link", "all", b, sum.ltx[name][b])
			}
			if tl.ltx != nil {
				t.Logf("        timeline, slot %d, tier %s: the link carried %d B received and %d B sent in the bins; the fullest bin %d B received, %d B sent",
					s+1, name, lrx, ltx, lrxMax, ltxMax)
			}
			parts := ""
			for c, k := range w.kinds {
				within := int64(0)
				for b := range tl.bins {
					within += arr[name][c*tl.bins+b]
					row(s, name, "arrivals", k.spec.name, b, arr[name][c*tl.bins+b])
				}
				parts += fmt.Sprintf("; %s %d (by the cutoff %d, after the slot %d)", k.spec.name, within, cut[name][c], late[name][c])
			}
			t.Logf("        timeline, slot %d, tier %s: received data %d, control %d in the bins; arrivals within the slot%s", s+1, name, data, ctl, parts)
		}
		if tl.note != "" {
			t.Logf("        timeline, slot %d, every tier, the bins' sums received/sent: %s", s+1, tl.outsideSums(w, sum))
		}
		if s == 0 {
			early := ""
			for c, k := range w.kinds {
				rel := tl.binOf(int64(k.spec.at)) // the bins wholly before the release: [0, rel)
				var v int64
				for _, name := range w.classes {
					for b := range rel {
						v += sum.rx[name][c*tl.bins+b] + sum.tx[name][c*tl.bins+b]
					}
				}
				early += fmt.Sprintf(" %s %d", k.spec.name, v)
			}
			t.Logf("        timeline, slot 1: each kind's data, sent and received, in the bins before its release (known answer: 0):%s", early)
		}
	}
	if err := bw.Flush(); err != nil {
		t.Errorf("timeline: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Errorf("timeline: %v", err)
	}
	t.Logf("timeline: wrote %s; partitions whose start of the slots differs from partition 0's %d; after the last slot's end, data and control received %d, sent %d; the link received %d, sent %d",
		tl.out, differ, tl.afterRx.Load(), tl.afterTx.Load(), tl.afterLinkRx.Load(), tl.afterLinkTx.Load())
}
