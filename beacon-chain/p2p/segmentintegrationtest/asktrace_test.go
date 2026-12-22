package segmentintegrationtest

// The ask tracer (SEGMENT_ASK_TRACE=1): every IWANT id a node receives, classed against the
// message in flight. Built to find why the publisher of a multi-message cell's later messages is
// asked more and more (Q131): whether the asks name the current group at all (a scoping fault
// would ask for an earlier group's frames), whether the asker asks again for what it already
// asked, whether the frame was already queued to the asker, and whether the asker had completed.

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

type askEvent struct {
	from    peer.ID
	at      time.Time
	byIndex bool // named by HAVE index, not by message id
	current bool // the id is a frame of the message in flight
	repeat  bool // the asker had asked this node for the same frame already
	queued  bool // this node had queued the frame to the asker before the ask
}

// askTracer is one node's ask log; a RawTracer next to the recording one.
type askTracer struct {
	mu    sync.Mutex
	group string
	known map[digest]int
	sent  map[peer.ID]map[uint32]bool
	asked map[peer.ID]map[string]bool
	asks  []askEvent
}

func newAskTracer() *askTracer { return &askTracer{} }

// setMessage starts the log for the message whose frames are arm, in group root.
func (a *askTracer) setMessage(arm wireArm) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.group, a.known = "", arm.known
	if ids := segmentIDs(arm); len(ids) > 0 {
		if k, ok := segIDKey(ids[0]); ok {
			a.group = string(k.group[:])
		}
	}
	a.sent = make(map[peer.ID]map[uint32]bool)
	a.asked = make(map[peer.ID]map[string]bool)
	a.asks = nil
}

func (a *askTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc == nil || rpc.GetControl() == nil || len(rpc.GetControl().GetIwant()) == 0 {
		return
	}
	from := rpc.From()
	now := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.asked == nil {
		return
	}
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, mid := range iw.GetMessageIDs() {
			e := askEvent{from: from, at: now}
			var root string
			var idx uint32
			if k, ok := segIDKey(mid); ok {
				root, idx = string(k.group[:]), k.index
			} else if r, i, ok := pubsub.DecodeHaveWant(mid); ok {
				root, idx, e.byIndex = r, i, true
			} else {
				continue
			}
			e.current = root == a.group
			key := fmt.Sprintf("%x/%d", root, idx)
			if a.asked[from] == nil {
				a.asked[from] = make(map[string]bool)
			}
			e.repeat = a.asked[from][key]
			a.asked[from][key] = true
			e.queued = e.current && a.sent[from][idx]
			a.asks = append(a.asks, e)
		}
	}
}

func (a *askTracer) SendRPC(rpc *pubsub.RPC, p peer.ID) {
	if rpc == nil || len(rpc.GetPublish()) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sent == nil {
		return
	}
	for _, m := range rpc.GetPublish() {
		if idx, ok := a.known[digestOf(m.GetData())]; ok {
			if a.sent[p] == nil {
				a.sent[p] = make(map[uint32]bool)
			}
			a.sent[p][uint32(idx)] = true // lint:ignore uintcast -- a frame index, bounded by the arm.
		}
	}
}

func (*askTracer) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*askTracer) OnClosedOutboundStream(peer.ID)           {}
func (*askTracer) Join(string)                              {}
func (*askTracer) Leave(string)                             {}
func (*askTracer) Graft(peer.ID, string)                    {}
func (*askTracer) Prune(peer.ID, string)                    {}
func (*askTracer) ValidateMessage(*pubsub.Message)          {}
func (*askTracer) DeliverMessage(*pubsub.Message)           {}
func (*askTracer) RejectMessage(*pubsub.Message, string)    {}
func (*askTracer) DuplicateMessage(*pubsub.Message)         {}
func (*askTracer) ThrottlePeer(peer.ID)                     {}
func (*askTracer) DropRPC(*pubsub.RPC, peer.ID)             {}
func (*askTracer) UndeliverableMessage(*pubsub.Message)     {}

// askLine summarises the asks the nodes in set received: how many name the current message,
// by index or by id, repeats, frames already queued to the asker, asks from askers that had
// completed (compAt, relative to start), askers in the node's mesh, and the ask's age.
func askLine(name string, set []int, ats []*askTracer, tracers []*recordingTracer, idx map[peer.ID]int, compAt []time.Duration, start time.Time) string {
	var n, byIndex, stale, repeat, queued, done, inMesh int
	var ages []float64
	askers := map[peer.ID]bool{}
	for _, i := range set {
		a := ats[i]
		if a == nil {
			continue
		}
		mesh := map[peer.ID]bool{}
		for _, p := range tracers[i].MeshPeerIDs() {
			mesh[p] = true
		}
		a.mu.Lock()
		for _, e := range a.asks {
			n++
			if e.byIndex {
				byIndex++
			}
			if !e.current {
				stale++
			}
			if e.repeat {
				repeat++
			}
			if e.queued {
				queued++
			}
			if j, ok := idx[e.from]; ok && compAt[j] > 0 && e.at.Sub(start) >= compAt[j] {
				done++
			}
			if mesh[e.from] {
				inMesh++
			}
			askers[e.from] = true
			ages = append(ages, float64(e.at.Sub(start)))
		}
		a.mu.Unlock()
	}
	sort.Float64s(ages)
	pct := func(c int) string {
		if n == 0 {
			return "-"
		}
		return fmt.Sprintf("%.0f%%", 100*float64(c)/float64(n))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "asks [%s %d]: ids %d from %d askers; by index %s; other group %s; repeat %s; already queued to the asker %s; asker complete %s; asker in mesh %s; age p50 %s p90 %s",
		name, len(set), n, len(askers), pct(byIndex), pct(stale), pct(repeat), pct(queued), pct(done), pct(inMesh),
		msOf(quantile(ages, 0.5)), msOf(quantile(ages, 0.9)))
	return b.String()
}

// The pull tracer (SEGMENT_PULL_TRACE=<node>[,<node>...], its events written to
// SEGMENT_PULL_TRACE_OUT=<file.tsv>): one node's pulls of the payload, event by event. It records
// the holdings and offers the node receives, the asks it sends and to whom, the copies that arrive
// and from whom, the asks it receives, and the router's commitment events (WithPullObserver: broken
// promises, parks, a parked peer's announcements dropped or not asked, the last resort). Built for
// part 5's G1 finding: why some nodes stop at about 40 of 128 segments
// beside the columns while their mesh peers complete.

type pullEvent struct {
	at      time.Time
	kind    string
	peer    peer.ID
	indices []uint32
}

// pullTracer is one node's pull log; a RawTracer, and the router's pull observer.
type pullTracer struct {
	mu     sync.Mutex
	group  string
	known  map[digest]int
	events []pullEvent
}

// pullTraceNodes parses SEGMENT_PULL_TRACE: the traced nodes' indices, nil when unset.
func pullTraceNodes(t *testing.T) map[int]bool {
	v := os.Getenv("SEGMENT_PULL_TRACE")
	if v == "" {
		return nil
	}
	out := map[int]bool{}
	for _, f := range strings.Split(v, ",") {
		i, err := strconv.Atoi(f)
		if err != nil || i < 0 {
			t.Fatalf("bad SEGMENT_PULL_TRACE %q (want node indices, comma-separated)", v)
		}
		out[i] = true
	}
	if os.Getenv("SEGMENT_PULL_TRACE_OUT") == "" {
		t.Fatal("SEGMENT_PULL_TRACE needs SEGMENT_PULL_TRACE_OUT, the events' file")
	}
	return out
}

// setMessage starts the log for the payload whose frames are arm.
func (pt *pullTracer) setMessage(arm wireArm) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	pt.group, pt.known, pt.events = "", arm.known, nil
	if ids := segmentIDs(arm); len(ids) > 0 {
		if k, ok := segIDKey(ids[0]); ok {
			pt.group = string(k.group[:])
		}
	}
}

// indexOf is the payload index an id names, by structured id or by an ask's index form.
func (pt *pullTracer) indexOf(mid string) (uint32, bool) {
	if k, ok := segIDKey(mid); ok && string(k.group[:]) == pt.group {
		return k.index, true
	}
	if r, i, ok := pubsub.DecodeHaveWant(mid); ok && r == pt.group {
		return i, true
	}
	return 0, false
}

func (pt *pullTracer) addLocked(kind string, p peer.ID, idx []uint32) {
	pt.events = append(pt.events, pullEvent{at: time.Now(), kind: kind, peer: p, indices: idx})
}

// observe is the router's pull observer (WithPullObserver), on its goroutine.
func (pt *pullTracer) observe(kind string, p peer.ID, mid string) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.group == "" {
		return
	}
	if i, ok := pt.indexOf(mid); ok {
		pt.addLocked(kind, p, []uint32{i})
	} else if r, idx, _, ok := pubsub.DecodeHaveIndices(mid); ok && r == pt.group {
		pt.addLocked(kind, p, idx)
	}
}

func (pt *pullTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc == nil {
		return
	}
	from := rpc.From()
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.group == "" {
		return
	}
	for _, ih := range rpc.GetControl().GetIhave() {
		for _, mid := range ih.GetMessageIDs() {
			if r, idx, claim, ok := pubsub.DecodeHaveIndices(mid); ok {
				if r == pt.group {
					pt.addLocked(map[bool]string{false: "have", true: "claim"}[claim], from, idx)
				}
			} else if i, ok := pt.indexOf(mid); ok {
				pt.addLocked("offer", from, []uint32{i})
			}
		}
	}
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, mid := range iw.GetMessageIDs() {
			if i, ok := pt.indexOf(mid); ok {
				pt.addLocked("asked-by", from, []uint32{i})
			}
		}
	}
	for _, m := range rpc.GetPublish() {
		if i, ok := pt.known[digestOf(m.GetData())]; ok {
			pt.addLocked("data", from, []uint32{uint32(i)}) // lint:ignore uintcast -- a frame index, bounded by the arm.
		}
	}
}

func (pt *pullTracer) SendRPC(rpc *pubsub.RPC, p peer.ID) {
	if rpc == nil {
		return
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.group == "" {
		return
	}
	for _, iw := range rpc.GetControl().GetIwant() {
		for _, mid := range iw.GetMessageIDs() {
			if i, ok := pt.indexOf(mid); ok {
				pt.addLocked("ask", p, []uint32{i})
			}
		}
	}
	for _, m := range rpc.GetPublish() {
		if i, ok := pt.known[digestOf(m.GetData())]; ok {
			pt.addLocked("data-out", p, []uint32{uint32(i)}) // lint:ignore uintcast -- a frame index, bounded by the arm.
		}
	}
}

func (*pullTracer) AddPeer(peer.ID, protocol.ID)             {}
func (*pullTracer) RemovePeer(peer.ID)                       {}
func (*pullTracer) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*pullTracer) OnClosedOutboundStream(peer.ID)           {}
func (*pullTracer) Join(string)                              {}
func (*pullTracer) Leave(string)                             {}
func (*pullTracer) Graft(peer.ID, string)                    {}
func (*pullTracer) Prune(peer.ID, string)                    {}
func (*pullTracer) ValidateMessage(*pubsub.Message)          {}
func (*pullTracer) DeliverMessage(*pubsub.Message)           {}
func (*pullTracer) RejectMessage(*pubsub.Message, string)    {}
func (*pullTracer) DuplicateMessage(*pubsub.Message)         {}
func (*pullTracer) ThrottlePeer(peer.ID)                     {}
func (*pullTracer) DropRPC(*pubsub.RPC, peer.ID)             {}
func (*pullTracer) UndeliverableMessage(*pubsub.Message)     {}

// pullTraceReport writes each traced node's events to SEGMENT_PULL_TRACE_OUT (node, ms since the
// publish, kind, peer's node index, indices) and returns its summary line: what it received, from
// whom and until when; the indices offered to it never received, how many of those it asked for and
// how many it never asked; its asks unanswered; and the commitment events, with the last of each.
func pullTraceReport(t *testing.T, tracers map[int]*pullTracer, hosts []peer.ID, start time.Time, need int) []string {
	idx := make(map[peer.ID]int, len(hosts))
	for i, h := range hosts {
		idx[h] = i
	}
	pi := func(p peer.ID) int {
		if i, ok := idx[p]; ok {
			return i
		}
		return -1
	}
	f, err := os.OpenFile(os.Getenv("SEGMENT_PULL_TRACE_OUT"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("SEGMENT_PULL_TRACE_OUT: %v", err)
	}
	defer func() { _ = f.Close() }()
	var lines []string
	nodes := make([]int, 0, len(tracers))
	for n := range tracers {
		nodes = append(nodes, n)
	}
	sort.Ints(nodes)
	for _, n := range nodes {
		pt := tracers[n]
		pt.mu.Lock()
		evs := append([]pullEvent(nil), pt.events...)
		pt.mu.Unlock()
		sort.SliceStable(evs, func(a, b int) bool { return evs[a].at.Before(evs[b].at) })
		held := map[uint32]time.Duration{}
		offered := map[uint32]bool{}
		asked := map[uint32]int{}
		answered := map[uint32]bool{}
		dataFrom := map[int]int{}
		kinds := map[string]int{}
		last := map[string]time.Duration{}
		for _, e := range evs {
			at := e.at.Sub(start)
			idxs := make([]string, len(e.indices))
			for k, x := range e.indices {
				idxs[k] = strconv.Itoa(int(x))
			}
			if _, err := fmt.Fprintf(f, "%d\t%.1f\t%s\t%d\t%s\n", n, float64(at)/float64(time.Millisecond), e.kind, pi(e.peer), strings.Join(idxs, ",")); err != nil {
				t.Fatalf("SEGMENT_PULL_TRACE_OUT: %v", err)
			}
			kinds[e.kind]++
			last[e.kind] = at
			for _, x := range e.indices {
				switch e.kind {
				case "data":
					if _, ok := held[x]; !ok {
						held[x] = at
					}
					answered[x] = true
					dataFrom[pi(e.peer)]++
				case "have", "offer":
					offered[x] = true
				case "ask", "lrask":
					asked[x]++
				}
			}
		}
		var missOffered, missAsked, missNeverAsked, askedUnanswered int
		for x := range offered {
			if _, ok := held[x]; ok {
				continue
			}
			missOffered++
			if asked[x] > 0 {
				missAsked++
			} else {
				missNeverAsked++
			}
		}
		for x := range asked {
			if !answered[x] {
				askedUnanswered++
			}
		}
		var lastData time.Duration
		for _, at := range held {
			lastData = max(lastData, at)
		}
		from := make([]string, 0, len(dataFrom))
		for p, c := range dataFrom {
			from = append(from, fmt.Sprintf("%d:%d", p, c))
		}
		sort.Strings(from)
		ks := make([]string, 0, len(kinds))
		for k := range kinds {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		counts := make([]string, len(ks))
		for i, k := range ks {
			counts[i] = fmt.Sprintf("%s %d (last %s)", k, kinds[k], last[k].Round(time.Millisecond))
		}
		lines = append(lines, fmt.Sprintf("pull trace node %d: held %d of %d needed, the last at %s; copies from (peer:count) %s; offered and never held %d (asked %d, never asked %d); asked and never answered %d indices; events: %s",
			n, len(held), need, lastData.Round(time.Millisecond), strings.Join(from, " "), missOffered, missAsked, missNeverAsked, askedUnanswered, strings.Join(counts, "; ")))
	}
	return lines
}
