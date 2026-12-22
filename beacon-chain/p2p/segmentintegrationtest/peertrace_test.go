package segmentintegrationtest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
)

// SMSG_PEER_TRACE=1 (for the cause of K1's failure in a partitioned 100-node run at K=8): every
// node keeps a log of its peers' lifecycle as its host and its gossipsub see it. The log holds each
// connection opened and closed, with its direction, and each outbound gossipsub stream opened and
// closed (the router's OnNewOutboundStream and OnClosedOutboundStream). It also holds pubsub's own
// debug lines about a peer: a stream that failed to open, a peer declared dead while still
// connected and its writer respawned, a backoff given up, an inbound stream replaced, a write that
// failed. When the subnets have settled, the cell logs how many of each there were over every
// node, the (node, peer) pairs with more than one connection opened, and the pairs connected at
// that instant with no outbound stream open (pubsub's writer to the peer is gone, so the peer never
// hears the node's subscriptions). After a K1 failure it logs each differing edge's events, from
// both ends. Since 2026-11-28 it also holds each Identify of a peer, completed or failed with its
// error: pubsub opens a writer only to an identified peer, so a failed Identify leaves the edge
// with one direction, which hides both ends from each other (gossipsim's
// TestOneDirectionHidesBothEnds). Its event subscription is closed by close, in each node's bubble.
//
// Each of pubsub's debug lines then costs a record (the rpc logger's lines are dropped before
// one is made), so it is a diagnostic and off by default. It works in one bubble and in
// partitions alike.

// peerTraceKept are pubsub's log messages about one peer's lifecycle (comm.go, pubsub.go), by
// prefix. Every other line is dropped.
var peerTraceKept = []string{
	"error opening new stream to peer",
	"peer declared dead but still connected",
	"error updating backoff",
	"duplicate inbound stream",
	"new stream for unknown peer",
	"already have connection to peer",
	"unexpected message from peer",
	"error writing message to peer",
	"error popping message from the queue",
	"closing stream for blacklisted peer",
	"ignoring connection from blacklisted peer",
}

type peerEvent struct {
	at     time.Duration // virtual time since the node's host was made
	peer   peer.ID
	what   string // the kind of event: what the counts are by
	detail string // a connection's direction and id, a stream's protocol, an error
}

// peerTrace is one node's log. Its host's notifiee, its pubsub's logger and its tracer write to
// it from the node's bubble; the cell reads it at a meeting of every partition.
type peerTrace struct {
	mu    sync.Mutex
	start time.Time
	ev    []peerEvent
	idSub event.Subscription // Identify's events, read by a goroutine in the node's bubble
}

func (tr *peerTrace) add(p peer.ID, what, detail string) {
	now := time.Now()
	tr.mu.Lock()
	tr.ev = append(tr.ev, peerEvent{at: now.Sub(tr.start), peer: p, what: what, detail: detail})
	tr.mu.Unlock()
}

// about is the node's events about peer p, in order.
func (tr *peerTrace) about(p peer.ID) string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []string
	for _, e := range tr.ev {
		if e.peer != p {
			continue
		}
		s := fmt.Sprintf("%.3fs %s", e.at.Seconds(), e.what)
		if e.detail != "" {
			s += " (" + e.detail + ")"
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return "none"
	}
	return "[" + strings.Join(out, "; ") + "]"
}

type peerTraces struct{ nodes []*peerTrace }

// newPeerTraces reads SMSG_PEER_TRACE: nil unless it is 1.
func newPeerTraces(t *testing.T, n int) *peerTraces {
	t.Helper()
	switch s := os.Getenv("SMSG_PEER_TRACE"); s {
	case "":
		return nil
	case "1":
	default:
		t.Fatalf("bad SMSG_PEER_TRACE %q: 1, or unset", s)
	}
	pt := &peerTraces{nodes: make([]*peerTrace, n)}
	for i := range pt.nodes {
		pt.nodes[i] = &peerTrace{}
	}
	return pt
}

// onHost attaches each node's notifiee (gossipsim.NetworkConfig.OnHost), or is nil when the trace
// is off.
func (pt *peerTraces) onHost() func(int, host.Host) {
	if pt == nil {
		return nil
	}
	return func(i int, h host.Host) {
		tr := pt.nodes[i]
		tr.start = time.Now()
		h.Network().Notify(&network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				tr.add(c.RemotePeer(), "connection opened", c.Stat().Direction.String()+" "+c.ID())
			},
			DisconnectedF: func(_ network.Network, c network.Conn) {
				tr.add(c.RemotePeer(), "connection closed", c.Stat().Direction.String()+" "+c.ID())
			},
		})
		// A buffer well over a node's connections, so the emitter (Identify's goroutine) doesn't
		// wait on this reader.
		sub, err := h.EventBus().Subscribe([]any{new(event.EvtPeerIdentificationCompleted), new(event.EvtPeerIdentificationFailed)},
			eventbus.BufSize(4096))
		if err != nil {
			tr.add("", "trace error", "identify subscription: "+err.Error())
			return
		}
		tr.idSub = sub
		go func() {
			for e := range sub.Out() {
				switch ev := e.(type) {
				case event.EvtPeerIdentificationCompleted:
					tr.add(ev.Peer, "identify completed", "")
				case event.EvtPeerIdentificationFailed:
					reason := "no reason"
					if ev.Reason != nil {
						reason = ev.Reason.Error()
					}
					tr.add(ev.Peer, "identify failed", reason)
				}
			}
		}()
	}
}

// close ends the Identify readers of the nodes this bubble owns; it must run in that bubble
// before it ends (a deferred call after the network is built). Nil-safe.
func (pt *peerTraces) close(owns func(int) bool) {
	if pt == nil {
		return
	}
	for i, tr := range pt.nodes {
		if owns(i) && tr.idSub != nil {
			_ = tr.idSub.Close()
		}
	}
}

// failFirstOpen reads SMSG_FAIL_FIRST_OPEN=<node> (K1's positive control): that node's
// gossipsub fails its first stream open, to whichever peer comes first, and nothing retries it while
// the connection stays up. That edge is left with one direction, so neither end lists the other;
// the node's other peers keep its mesh. K1 must then fail on that one edge, and the check's lines
// must name it. It gives NetworkConfig.PubsubHost, or nil when unset.
func failFirstOpen(t *testing.T, n int) func(int, host.Host) host.Host {
	t.Helper()
	s := os.Getenv("SMSG_FAIL_FIRST_OPEN")
	if s == "" {
		return nil
	}
	node, err := strconv.Atoi(s)
	if err != nil || node < 0 || node >= n {
		t.Fatalf("bad SMSG_FAIL_FIRST_OPEN %q: a node index below %d", s, n)
	}
	return func(i int, h host.Host) host.Host {
		if i != node {
			return nil
		}
		return &firstOpenFails{Host: h}
	}
}

// firstOpenFails is a host as its gossipsub sees it: the first NewStream fails, every other call
// goes to the host.
type firstOpenFails struct {
	host.Host
	opens atomic.Int64
}

func (h *firstOpenFails) NewStream(ctx context.Context, p peer.ID, pids ...protocol.ID) (network.Stream, error) {
	if h.opens.Add(1) == 1 {
		return nil, errors.New("injected (SMSG_FAIL_FIRST_OPEN): the first pubsub stream open fails")
	}
	return h.Host.NewStream(ctx, p, pids...)
}

// opts is node i's pubsub options for the trace: its logger and its tracer. None when it is off.
func (pt *peerTraces) opts(i int) []pubsub.Option {
	if pt == nil {
		return nil
	}
	tr := pt.nodes[i]
	return []pubsub.Option{pubsub.WithLogger(slog.New(&peerLogHandler{tr: tr})), pubsub.WithRawTracer(&peerStreamTracer{tr: tr})}
}

// summary counts each kind of event over every node. It also counts the (node, peer) pairs with
// more than one connection opened, and the pairs connected now whose last outbound-stream event
// is not an opening.
func (pt *peerTraces) summary(hosts []host.Host) string {
	idx := make(map[peer.ID]int, len(hosts))
	for j, h := range hosts {
		idx[h.ID()] = j
	}
	kinds := map[string]int{}
	sample := map[string]string{}
	multi, noWriter := 0, 0
	var multiPairs, noWriterPairs []string
	for i, tr := range pt.nodes {
		opened := map[peer.ID]int{}
		writer := map[peer.ID]bool{}
		tr.mu.Lock()
		for _, e := range tr.ev {
			kinds[e.what]++
			if _, ok := sample[e.what]; !ok && e.detail != "" && !strings.HasPrefix(e.what, "connection") && !strings.HasPrefix(e.what, "outbound stream") {
				sample[e.what] = e.detail
			}
			switch e.what {
			case "connection opened":
				opened[e.peer]++
			case "outbound stream opened":
				writer[e.peer] = true
			case "outbound stream closed":
				writer[e.peer] = false
			}
		}
		tr.mu.Unlock()
		for p, c := range opened {
			if c > 1 {
				multi++
				if len(multiPairs) < 6 {
					multiPairs = append(multiPairs, fmt.Sprintf("%d-%d (%d)", i, peerIndex(idx, p), c))
				}
			}
		}
		for _, p := range hosts[i].Network().Peers() {
			if !writer[p] {
				noWriter++
				if len(noWriterPairs) < 6 {
					noWriterPairs = append(noWriterPairs, fmt.Sprintf("%d-%d", i, peerIndex(idx, p)))
				}
			}
		}
	}
	names := make([]string, 0, len(kinds))
	for k := range kinds {
		names = append(names, k)
	}
	sort.Strings(names)
	counts := make([]string, 0, len(names))
	for _, k := range names {
		s := fmt.Sprintf("%s %d", k, kinds[k])
		if d, ok := sample[k]; ok {
			s += fmt.Sprintf(" (the first: %s)", d)
		}
		counts = append(counts, s)
	}
	sort.Strings(multiPairs)
	sort.Strings(noWriterPairs)
	return fmt.Sprintf("events over every node: %s; (node, peer) pairs with more than one connection opened %d [%s]; (node, peer) pairs connected now with no outbound stream open %d [%s]",
		strings.Join(counts, ", "), multi, strings.Join(multiPairs, " "), noWriter, strings.Join(noWriterPairs, " "))
}

// edge is the events of nodes i and j about each other.
func (pt *peerTraces) edge(i, j int, hosts []host.Host) string {
	return fmt.Sprintf("node %d about node %d: %s; node %d about node %d: %s",
		i, j, pt.nodes[i].about(hosts[j].ID()), j, i, pt.nodes[j].about(hosts[i].ID()))
}

func peerIndex(idx map[peer.ID]int, p peer.ID) int {
	if j, ok := idx[p]; ok {
		return j
	}
	return -1
}

// peerLogHandler keeps pubsub's log lines about a peer's lifecycle (peerTraceKept) in the node's
// trace and drops the rest.
type peerLogHandler struct {
	tr  *peerTrace
	off bool // the rpc logger's: every line dropped before a record is made
}

func (h *peerLogHandler) Enabled(context.Context, slog.Level) bool { return !h.off }

func (h *peerLogHandler) Handle(_ context.Context, r slog.Record) error {
	kept := false
	for _, k := range peerTraceKept {
		if strings.HasPrefix(r.Message, k) {
			kept = true
			break
		}
	}
	if !kept {
		return nil
	}
	var p peer.ID
	var detail string
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "peer":
			if v, ok := a.Value.Any().(peer.ID); ok {
				p = v
			} else if d, err := peer.Decode(a.Value.Resolve().String()); err == nil {
				p = d
			}
		case "err":
			detail = a.Value.String()
		}
		return true
	})
	h.tr.add(p, r.Message, detail)
	return nil
}

func (h *peerLogHandler) WithAttrs(as []slog.Attr) slog.Handler {
	for _, a := range as {
		if a.Key == "system" && a.Value.String() == "pubsub/rpc" {
			return &peerLogHandler{tr: h.tr, off: true}
		}
	}
	return h
}

func (h *peerLogHandler) WithGroup(string) slog.Handler { return h }

// peerStreamTracer logs the router's outbound streams to each peer.
type peerStreamTracer struct{ tr *peerTrace }

func (s *peerStreamTracer) OnNewOutboundStream(p peer.ID, proto protocol.ID) {
	s.tr.add(p, "outbound stream opened", string(proto))
}

func (s *peerStreamTracer) OnClosedOutboundStream(p peer.ID) {
	s.tr.add(p, "outbound stream closed", "")
}

func (*peerStreamTracer) Join(string)                           {}
func (*peerStreamTracer) Leave(string)                          {}
func (*peerStreamTracer) Graft(peer.ID, string)                 {}
func (*peerStreamTracer) Prune(peer.ID, string)                 {}
func (*peerStreamTracer) ValidateMessage(*pubsub.Message)       {}
func (*peerStreamTracer) DeliverMessage(*pubsub.Message)        {}
func (*peerStreamTracer) RejectMessage(*pubsub.Message, string) {}
func (*peerStreamTracer) DuplicateMessage(*pubsub.Message)      {}
func (*peerStreamTracer) ThrottlePeer(peer.ID)                  {}
func (*peerStreamTracer) RecvRPC(*pubsub.RPC)                   {}
func (*peerStreamTracer) SendRPC(*pubsub.RPC, peer.ID)          {}
func (*peerStreamTracer) DropRPC(*pubsub.RPC, peer.ID)          {}
func (*peerStreamTracer) UndeliverableMessage(*pubsub.Message)  {}
