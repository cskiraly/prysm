package segmentintegrationtest

// The DAS pull tracer (SEGMENT_DAS_PULL_TRACE=<node>[,<node>...], beside SEGMENT_DAS_TRACE, whose
// prefix it writes under): the named nodes' control and data on the cells' groups, event by event, in
// both directions. It reads every RPC the node receives and sends (and drops at its queue): the
// holdings and offers in IHAVE and IDONTWANT (the v1 bitmap, the claim, the v4 holding with its flags,
// a cell's structured id), the asks in IWANT (by index in v1 and v4, with the v4 flags; by id), the
// GRAFTs and PRUNEs, and every cell carried. Each event keeps its root; the dump resolves it to a
// column or a row with the block's maps, so the tracer reads no shared state on the routers'
// goroutines. Observation only: a RawTracer is called synchronously and this one copies what it
// reads and changes nothing. Built for the Go port's step 1 (to find why an honest node
// with every neighbour holding a cell does not receive it).

import (
	"bufio"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// The v4 codec's layout (the fork's seacast_wire.go; unexported there, read here for the trace):
// a holding is "HAVE" ‖ 4 ‖ root (32) ‖ flags (1) ‖ bitmap; a WANT is "WANT" ‖ 4 ‖ root (32) ‖
// index (4, big-endian) ‖ flags (1) ‖ hops (1), 43 bytes.
const (
	pullV4        = 4
	pullRootLen   = 32
	pullHoldHead  = 4 + 1 + pullRootLen + 1
	pullWantV4Len = 4 + 1 + pullRootLen + 4 + 2
)

type dasPullEvent struct {
	at    time.Time
	out   bool
	kind  string
	peer  peer.ID
	root  string
	idx   []uint32
	flags int // the v4 flags byte, or -1
	hops  int // the v4 WANT's hops, or -1
	topic string
}

// dasPullTracer is one node's pull log for the block in flight.
type dasPullTracer struct {
	mu     sync.Mutex
	events []dasPullEvent
}

// dasPullNodes parses SEGMENT_DAS_PULL_TRACE: the traced nodes' indices, nil when unset.
func dasPullNodes(t *testing.T, n int) map[int]bool {
	t.Helper()
	v := os.Getenv("SEGMENT_DAS_PULL_TRACE")
	if v == "" {
		return nil
	}
	if os.Getenv("SEGMENT_DAS_TRACE") == "" {
		t.Fatal("SEGMENT_DAS_PULL_TRACE writes under SEGMENT_DAS_TRACE's prefix: set both")
	}
	out := map[int]bool{}
	for _, f := range strings.Split(v, ",") {
		i, err := strconv.Atoi(f)
		if err != nil || i < 0 || i >= n {
			t.Fatalf("bad SEGMENT_DAS_PULL_TRACE %q (want node indices below %d, comma-separated)", v, n)
		}
		out[i] = true
	}
	return out
}

func (pt *dasPullTracer) reset() {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	pt.events = nil
}

func (pt *dasPullTracer) addLocked(e dasPullEvent) {
	pt.events = append(pt.events, e)
}

// pullBits lists a bitmap's set indices, least-significant bit first within a byte.
func pullBits(b []byte) []uint32 {
	var out []uint32
	for i, x := range b {
		for k := range 8 {
			if x&(1<<k) != 0 {
				out = append(out, uint32(i*8+k)) // lint:ignore uintcast -- an index below the bitmap's cap.
			}
		}
	}
	return out
}

// id records one control id under ctl (ihave, iwant, idontwant), if it names a group.
func (pt *dasPullTracer) id(now time.Time, out bool, ctl string, p peer.ID, mid, topic string) {
	e := dasPullEvent{at: now, out: out, peer: p, flags: -1, hops: -1, topic: topic}
	switch {
	case len(mid) >= pullHoldHead && mid[:4] == "HAVE" && mid[4] == pullV4:
		e.kind, e.root, e.flags, e.idx = ctl+"/hold4", mid[5:5+pullRootLen], int(mid[5+pullRootLen]), pullBits([]byte(mid[pullHoldHead:]))
	case len(mid) == pullWantV4Len && mid[:4] == "WANT" && mid[4] == pullV4:
		b := []byte(mid[5+pullRootLen:])
		e.kind, e.root, e.idx = ctl+"/want4", mid[5:5+pullRootLen], []uint32{binary.BigEndian.Uint32(b[:4])}
		e.flags, e.hops = int(b[4]), int(b[5])
	default:
		if r, idx, claim, ok := pubsub.DecodeHaveIndices(mid); ok {
			e.kind, e.root, e.idx = ctl+"/have", r, idx
			if claim {
				e.kind = ctl + "/claim"
			}
		} else if r, i, ok := pubsub.DecodeHaveWant(mid); ok {
			e.kind, e.root, e.idx = ctl+"/want", r, []uint32{i}
		} else if k, ok := segIDKey(mid); ok {
			e.kind, e.root, e.idx = ctl+"/id", string(k.group[:]), []uint32{k.index}
		} else {
			return
		}
	}
	pt.addLocked(e)
}

// rpc records an RPC's control and data, received (out false), sent or dropped at the queue.
func (pt *dasPullTracer) rpc(rpc *pubsub.RPC, out bool, prefix string, p peer.ID) {
	if rpc == nil {
		return
	}
	now := time.Now()
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if ctl := rpc.GetControl(); ctl != nil {
		for _, ih := range ctl.GetIhave() {
			for _, mid := range ih.GetMessageIDs() {
				pt.id(now, out, prefix+"ihave", p, mid, ih.GetTopicID())
			}
		}
		for _, iw := range ctl.GetIwant() {
			for _, mid := range iw.GetMessageIDs() {
				pt.id(now, out, prefix+"iwant", p, mid, "")
			}
		}
		for _, idw := range ctl.GetIdontwant() {
			for _, mid := range idw.GetMessageIDs() {
				pt.id(now, out, prefix+"idontwant", p, mid, "")
			}
		}
		for _, g := range ctl.GetGraft() {
			pt.addLocked(dasPullEvent{at: now, out: out, kind: prefix + "graft", peer: p, flags: -1, hops: -1, topic: g.GetTopicID()})
		}
		for _, pr := range ctl.GetPrune() {
			pt.addLocked(dasPullEvent{at: now, out: out, kind: prefix + "prune", peer: p, flags: -1, hops: -1, topic: pr.GetTopicID()})
		}
	}
	for _, m := range rpc.GetPublish() {
		if k, ok := segmentPrefixFromGossip(m.GetData()); ok {
			pt.addLocked(dasPullEvent{at: now, out: out, kind: prefix + "data", peer: p, root: string(k.group[:]),
				idx: []uint32{k.index}, flags: -1, hops: -1, topic: m.GetTopic()})
		}
	}
}

func (pt *dasPullTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc != nil {
		pt.rpc(rpc, false, "", rpc.From())
	}
}
func (pt *dasPullTracer) SendRPC(rpc *pubsub.RPC, p peer.ID) { pt.rpc(rpc, true, "", p) }
func (pt *dasPullTracer) DropRPC(rpc *pubsub.RPC, p peer.ID) { pt.rpc(rpc, true, "drop:", p) }

func (*dasPullTracer) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*dasPullTracer) OnClosedOutboundStream(peer.ID)           {}
func (*dasPullTracer) Join(string)                              {}
func (*dasPullTracer) Leave(string)                             {}
func (*dasPullTracer) Graft(peer.ID, string)                    {}
func (*dasPullTracer) Prune(peer.ID, string)                    {}
func (*dasPullTracer) ValidateMessage(*pubsub.Message)          {}
func (*dasPullTracer) DeliverMessage(*pubsub.Message)           {}
func (*dasPullTracer) RejectMessage(*pubsub.Message, string)    {}
func (*dasPullTracer) DuplicateMessage(*pubsub.Message)         {}
func (*dasPullTracer) ThrottlePeer(peer.ID)                     {}
func (*dasPullTracer) UndeliverableMessage(*pubsub.Message)     {}

// dumpPull writes block msg's pull events of every traced node, gzip'd, one a line, times in µs after
// the publish:
//
//	e node at dir kind peer axis group indices flags hops topic
//
// dir in or out ("drop:" kinds are an outgoing RPC the queue dropped); axis c (a column root: group is
// the column) or r (a row root: group is the row), events whose root is neither (another block's)
// counted on the header line and left out; peer the node index, -1 if unknown; indices
// comma-separated; flags and hops -1 when the kind has none; topic "-" when the control carries none.
func (d *dasState) dumpPull(msg int) (written, other int, err error) {
	f, err := os.Create(fmt.Sprintf("%s.pull.m%d.tsv.gz", d.cfg.trace, msg))
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = f.Close() }()
	zw := gzip.NewWriter(f)
	w := bufio.NewWriter(zw)
	var lines []string
	for i := range d.n {
		pt := d.pull[i]
		if pt == nil {
			continue
		}
		pt.mu.Lock()
		evs := pt.events
		pt.mu.Unlock()
		for _, e := range evs {
			axis, g := "c", -1
			if c, ok := d.rootCol[e.root]; ok {
				g = c
			} else if r, ok := d.rootRow[e.root]; ok {
				axis, g = "r", r
			} else if e.root != "" {
				other++
				continue
			} else {
				axis = "-"
			}
			from, ok := d.peerIdx[e.peer]
			if !ok {
				from = -1
			}
			idx := make([]string, len(e.idx))
			for k, x := range e.idx {
				idx[k] = strconv.FormatUint(uint64(x), 10)
			}
			dir := "in"
			if e.out {
				dir = "out"
			}
			topic := e.topic
			if topic == "" {
				topic = "-"
			}
			is := strings.Join(idx, ",")
			if is == "" {
				is = "-"
			}
			lines = append(lines, fmt.Sprintf("e %d %d %s %s %d %s %d %s %d %d %s\n", i, e.at.Sub(d.start).Microseconds(),
				dir, e.kind, from, axis, g, is, e.flags, e.hops, topic))
		}
	}
	if _, err := fmt.Fprintf(w, "# das pull trace: seed %d block %d n %d; events %d written, %d on other roots left out; times in µs after the publish\n",
		d.seed, msg, d.n, len(lines), other); err != nil {
		return 0, 0, err
	}
	for _, l := range lines {
		if _, err := w.WriteString(l); err != nil {
			return 0, 0, err
		}
	}
	if err := w.Flush(); err != nil {
		return 0, 0, err
	}
	if err := zw.Close(); err != nil {
		return 0, 0, err
	}
	return len(lines), other, f.Close()
}
