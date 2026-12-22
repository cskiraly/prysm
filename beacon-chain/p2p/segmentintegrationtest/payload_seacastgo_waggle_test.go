package segmentintegrationtest

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"
	"google.golang.org/protobuf/proto"
)

// The payload on seacast-go's Waggle binding (SEGMENT_SEACASTGO_WAGGLE=1): the seacast-go arm of
// payload_seacastgo_test.go, its node at the same settings, with its messages on go-waggle's streams instead of in
// gossipsub's RPCs. go-waggle runs on every simulated host as the devnets' Prysm runs it: each node sends a topic on
// the streams it opens and reads those its peers open (WithOutboundSendStreams), one topic with no control topic
// (waggle.SplitNone). The node keeps relations of its own, at the mesh's sizes, where the gossipsub binding takes the
// router's mesh, and drives its own heartbeat, with the relations' upkeep. Everything else of the cell is the
// gossipsub arm's: the hosts still run gossipsub and join the payload's topic, on which nothing is published, so
// that the cell's mesh checks run; the arm's line checks that it carried no data.
//
// Waggle's bytes never reach the gossipsub tracer, so the binding's observers feed it: each chunk a node reads counts
// its pieces (the chunk's data, as the gossipsub binding's message data) as a frame received, a duplicate when the
// node read that chunk before; each other message counts its ObjectPieces' size as control received; each chunk the
// node wrote counts its data bytes as sent. The cell's lines (rx/node, ctrl rx/node, dups, publisherTx, the horizon's)
// then read Waggle's traffic. Not counted: a chunk message's objectID and tags, Waggle's stream framing, and
// multistream; the link counters (link rx/node) see every byte.

// seacastGoWaggleKnob is SEGMENT_SEACASTGO_WAGGLE, read once: 1 runs the seacast-go arm on the Waggle binding, with or
// without SEGMENT_SEACASTGO_PAYLOAD=1; unset, the arm, if on, runs on the gossipsub binding. Any other value is an
// error.
var seacastGoWaggleKnob = sync.OnceValues(func() (bool, error) {
	switch v := os.Getenv("SEGMENT_SEACASTGO_WAGGLE"); v {
	case "":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("bad SEGMENT_SEACASTGO_WAGGLE %q (want 1 or unset)", v)
	}
})

const (
	// seacastGoWaggleIdentify is the wait before /waggle/1.0 is recorded for every connected peer: identify finishes
	// on every connection first, so that no late identify response, made before the peer registered the protocol,
	// overwrites it (memory go-waggle-identify-race).
	seacastGoWaggleIdentify = time.Second
	// seacastGoWaggleAdd is the wait after ConfigureHost, for go-waggle's adapters to add their peers before the
	// bindings subscribe.
	seacastGoWaggleAdd = time.Second
	// seacastGoWaggleLinks bounds the wait for every link to come up both ways.
	seacastGoWaggleLinks = 10 * time.Second
	// seacastGoWaggleRelations is the wait, once the links are up, for the relations to settle: a few heartbeats.
	seacastGoWaggleRelations = 5 * time.Second
)

// seacastGoWaggleBeat is the node's heartbeat on Waggle, as the devnets' Waggle node runs it (waggleBeat): the limits,
// the ageing, the sweep, the relations' upkeep and the gossip.
var seacastGoWaggleBeat = []seacast.HeartbeatPhase{seacast.BeatLimits, seacast.BeatAge, seacast.BeatSweep,
	seacast.BeatRelations, seacast.BeatGossip}

// seacastGoWaggle is the Waggle arm's state: each node's binding settings, made in opts, and from setup its Waggle,
// binding and the stops of both; the tracers the observers feed, from settle; and what the observers counted.
type seacastGoWaggle struct {
	cfgs     []waggle.Config
	ws       []*gw.Waggle
	bindings []*waggle.Binding
	stops    []func()
	runs     sync.WaitGroup // the bindings' Run and the beats
	links    int            // the directed links the connections give, each to come up

	idx     map[peer.ID]int // each host's node number
	born    []time.Time     // when each node's router was made, its heartbeat's start (opts)
	seed    uint64          // the cell's seed, for the heartbeat phase under random-last
	mu      sync.Mutex
	tracers []*recordingTracer
	seen    []map[seacastGoChunkKey]bool
	// At the horizon (takeWaggle), inside the cell: the links up and every node's relation. Read after the cell, a
	// driver's call would cross the bubble, and the bindings have taken their links down.
	taken         bool
	linksAt       int
	relOut, relIn [][]peer.ID
	relErr        error

	// reads is, per group, each node's first chunk read and the read that brought its distinct chunks to the group's
	// need, and its distinct chunks read so far (under mu).
	reads map[seacast.GroupID]*seacastGoReads

	violations          atomic.Int64
	chunks, dups, bytes atomic.Int64 // chunks read, of them read before at that node, and their data bytes
	ctrl, ctrlBytes     atomic.Int64 // other messages read, and their ObjectPieces' bytes
	sentChunks, sent    atomic.Int64 // chunks written, and their data bytes
}

// seacastGoReads is one group's read times per node: the first chunk, and the need-th distinct chunk.
type seacastGoReads struct {
	first, kth []time.Time
	distinct   []int
}

// seacastGoChunkKey is one chunk: its group and index.
type seacastGoChunkKey struct {
	g seacast.GroupID
	i uint32
}

// waggleNodeConfig is cfg, the gossipsub arm's node settings, with the relations of the node's own: at the mesh's
// sizes, one colour, symmetric, and no backoff after a PRUNE, as the devnets' WaggleNodeConfig sets them. JoinPush is
// a host mesh's switch, which the devnets' Waggle node leaves off. WantGroupsPerPeer is the gossipsub binding's (it
// reads zero as gossipsub.WantGroups), so both arms bound a peer's WANTs alike.
func waggleNodeConfig(cfg seacast.Config) seacast.Config {
	pp := meshParams()
	cfg.Relations = true
	cfg.RelationParams = seacast.RelationParams{M: 1, FLo: pp.Dlo, FHi: pp.Dhi, DOut: pp.D, DOutFast: pp.D,
		DOutMax: pp.Dhi, Symmetric: true}
	cfg.JoinPush = false
	if cfg.WantGroupsPerPeer == 0 {
		cfg.WantGroupsPerPeer = gossipsub.WantGroups
	}
	return cfg
}

// waggleOpts keeps node i's binding settings, made from the gossipsub arm's node and writer settings, for setup.
func (p *seacastGoPath) waggleOpts(i int, cfg seacast.Config, wc seacast.WriterConfig, bps int) {
	w := p.w
	w.cfgs[i] = waggle.Config{
		Driver: driver.Config{
			Node:        waggleNodeConfig(cfg),
			Writer:      wc,
			Registry:    seacastGoRegistry{&seacastGoType{p: p}},
			RoomBytes:   windowChunks(bps) * seacastGoChunkBytes,
			RoomTimeout: seacastGoRoomTimeout,
			Events:      func(e seacast.NodeEvent) { p.event(i, e) },
			Decode:      true,
		},
		TopicName: func(seacast.TypeID) string { return segmentTopic() },
		Read:      func(_ peer.ID, m wire.Message, op *pb.ObjectPieces) { p.waggleRead(i, m, op) },
		Written: func(to peer.ID, cs []driver.WrittenChunk) {
			ws := make([]seacastGoWrite, len(cs))
			n := 0
			for k, c := range cs {
				ws[k] = seacastGoWrite{key: seacastGoChunkKey{c.Group, c.Index}, marks: c.Marks, bytes: c.Bytes}
				n += c.Bytes
			}
			p.wrote(i, to, ws)
			w.sentChunks.Add(int64(len(cs)))
			w.sent.Add(int64(n))
			if tr := w.tracer(i); tr != nil {
				tr.ExternalSent(n)
			}
		},
		Violation: func(peer.ID, error) { w.violations.Add(1) },
	}
}

// tracer is node i's tracer once settle handed them over, nil before: the setup's messages go uncounted, as the
// tracers' counts start again at the publish anyway.
func (w *seacastGoWaggle) tracer(i int) *recordingTracer {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.tracers == nil {
		return nil
	}
	return w.tracers[i]
}

// waggleRead counts one message node i read (the binding's Read) and feeds its tracer.
func (p *seacastGoPath) waggleRead(i int, m wire.Message, op *pb.ObjectPieces) {
	w := p.w
	c, isChunk := m.(wire.Chunk)
	if !isChunk {
		n := proto.Size(op)
		w.ctrl.Add(1)
		w.ctrlBytes.Add(int64(n))
		if tr := w.tracer(i); tr != nil {
			tr.ExternalRecv(n, false, false)
		}
		return
	}
	n := len(op.GetPieces())
	k := seacastGoChunkKey{c.Group, c.Index}
	need := 0
	if g := p.group(c.Group); g != nil {
		need = g.need
	}
	now := time.Now()
	w.mu.Lock()
	dup := w.seen[i][k]
	w.seen[i][k] = true
	if !dup {
		r := w.reads[c.Group]
		if r == nil {
			nn := len(w.seen)
			r = &seacastGoReads{first: make([]time.Time, nn), kth: make([]time.Time, nn), distinct: make([]int, nn)}
			w.reads[c.Group] = r
		}
		if r.first[i].IsZero() {
			r.first[i] = now
		}
		r.distinct[i]++
		if r.distinct[i] == need {
			r.kth[i] = now
		}
	}
	tr := (*recordingTracer)(nil)
	if w.tracers != nil {
		tr = w.tracers[i]
	}
	w.mu.Unlock()
	w.chunks.Add(1)
	w.bytes.Add(int64(n))
	if dup {
		w.dups.Add(1)
	}
	if tr != nil {
		tr.ExternalRecv(n, true, dup)
	}
}

// setupWaggle starts go-waggle and node i's binding on every host, once identify has finished on every connection,
// and waits until every link is up both ways; a link that never comes up fails the cell.
func (p *seacastGoPath) setupWaggle(t *testing.T, nw *simNetwork) {
	t.Helper()
	w := p.w
	ctx := p.context()
	time.Sleep(seacastGoWaggleIdentify)
	idx := make(map[peer.ID]int, nw.Len())
	for i, h := range nw.Hosts {
		idx[h.ID()] = i
	}
	w.idx = idx
	// The connection graph, symmetric: a host can list a fresh connection before its peer does.
	linked := make([]map[int]bool, nw.Len())
	for i := range linked {
		linked[i] = map[int]bool{}
	}
	for i, h := range nw.Hosts {
		for _, pid := range h.Network().Peers() {
			if j, ok := idx[pid]; ok {
				linked[i][j], linked[j][i] = true, true
			}
		}
	}
	wp := protocol.ID("/waggle/1.0")
	for i, h := range nw.Hosts {
		for j := range linked[i] {
			if err := h.Peerstore().AddProtocols(nw.Hosts[j].ID(), wp); err != nil { // what identify records
				t.Fatal(err)
			}
			w.links++
		}
	}
	for i, h := range nw.Hosts {
		gwi := gw.NewWaggle(gw.WithOutboundSendStreams())
		stop, err := wlibp2p.ConfigureHost(gwi, h)
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_WAGGLE: node %d: setting Waggle up: %v", i, err)
		}
		w.ws[i], w.stops[i] = gwi, stop
	}
	time.Sleep(seacastGoWaggleAdd)
	for i, h := range nw.Hosts {
		b, err := waggle.New(h, w.ws[i], w.cfgs[i])
		if err != nil {
			t.Fatalf("SEGMENT_SEACASTGO_WAGGLE: node %d's binding: %v", i, err)
		}
		w.bindings[i] = b
		p.drivers[i] = b.Driver()
		w.runs.Go(func() { _ = b.Run(ctx) })
		first := p.waggleFirstBeat(i)
		w.runs.Go(func() { p.waggleBeat(ctx, b.Driver(), first) })
	}
	deadline := time.Now().Add(seacastGoWaggleLinks)
	for p.waggleLinksUp() < w.links && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if up := p.waggleLinksUp(); up != w.links {
		for i, b := range w.bindings {
			have := map[peer.ID]bool{}
			for _, q := range b.Peers() {
				have[q] = true
			}
			for j := range linked[i] {
				if !have[nw.Hosts[j].ID()] {
					t.Errorf("SEGMENT_SEACASTGO_WAGGLE: node %d has no link to node %d", i, j)
				}
			}
		}
		t.Fatalf("SEGMENT_SEACASTGO_WAGGLE: %d of %d links up after %v", up, w.links, seacastGoWaggleLinks)
	}
	time.Sleep(seacastGoWaggleRelations)
}

// waggleLinksUp is the links up over every node's binding.
func (p *seacastGoPath) waggleLinksUp() int {
	n := 0
	for _, b := range p.w.bindings {
		n += len(b.Peers())
	}
	return n
}

// waggleBeat is a node's heartbeat from first on, every heartbeat, and from then the paced gossip's tick every
// heartbeat over the pace, as the gossipsub arm's paceLoop starts at the node's first beat, until ctx ends or the node
// stops: the devnets' Waggle node's phases, at the gossipsub arm's times.
func (p *seacastGoPath) waggleBeat(ctx context.Context, d *driver.Driver[peer.ID], first time.Time) {
	start := time.NewTimer(time.Until(first))
	select {
	case <-ctx.Done():
		start.Stop()
		return
	case <-start.C:
	}
	beat := func(phases []seacast.HeartbeatPhase) error {
		return d.Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) {
			for _, ph := range phases {
				n.Heartbeat(now, ph)
			}
		})
	}
	if beat(seacastGoWaggleBeat) != nil {
		return
	}
	hb := time.NewTicker(p.hb)
	defer hb.Stop()
	var pace <-chan time.Time
	if p.pace > 0 {
		tk := time.NewTicker(p.hb / time.Duration(p.pace))
		defer tk.Stop()
		pace = tk.C
	}
	for {
		phases := seacastGoWaggleBeat
		select {
		case <-ctx.Done():
			return
		case <-hb.C:
		case <-pace:
			phases = []seacast.HeartbeatPhase{seacast.BeatPace}
		}
		if beat(phases) != nil {
			return
		}
	}
}

// waggleFirstBeat is node i's first heartbeat on Waggle: the first instant from now on the grid its router's
// heartbeat runs on (gossipsub's heartbeatTimer: the initial delay after the router is made, then every heartbeat),
// so that the node beats when the gossipsub arm's node would. The initial delay is the library's
// (meshParams().HeartbeatInitialDelay), as the phase arm's WithGossipSubParams resets the drawn phase
// (gossippace_test.go), except under SEGMENT_HEARTBEAT_PHASE=random-last, whose draw comes after it.
func (p *seacastGoPath) waggleFirstBeat(i int) time.Time {
	delay := meshParams().HeartbeatInitialDelay
	if os.Getenv("SEGMENT_HEARTBEAT_PHASE") == "random-last" {
		delay = heartbeatPhase(i, p.w.seed, p.hb)
	}
	first := p.w.born[i].Add(delay)
	for now := time.Now(); first.Before(now); {
		first = first.Add(p.hb)
	}
	return first
}

// settleWaggle hands the tracers to the observers, from the publish on.
func (p *seacastGoPath) settleWaggle(tracers []*recordingTracer) {
	p.w.mu.Lock()
	p.w.tracers = tracers
	p.w.mu.Unlock()
}

// stopWaggle stops the bindings and the beats, then go-waggle on every host.
func (p *seacastGoPath) stopWaggle() {
	p.w.runs.Wait()
	for i, stop := range p.w.stops {
		if stop != nil {
			stop()
		}
		if p.w.ws[i] != nil {
			p.w.ws[i].Close()
		}
	}
}

// waggleRelations is every node's relation of the payload, push_out and push_in, read on its node.
func (p *seacastGoPath) waggleRelations(ctx context.Context) (out, in [][]peer.ID, err error) {
	out, in = make([][]peer.ID, len(p.w.bindings)), make([][]peer.ID, len(p.w.bindings))
	for i, b := range p.w.bindings {
		err := b.Driver().Do(ctx, func(n *seacast.Node[peer.ID], _ time.Time) {
			out[i], in[i] = n.Relation(seacast.TypePayload, 0, 0)
		})
		if err != nil {
			return nil, nil, err
		}
	}
	return out, in, nil
}

// waggleTimeline is message m's reads over the nodes but its publisher: when each read its first chunk of the group
// and when its distinct chunks reached the need, after the publish.
func (p *seacastGoPath) waggleTimeline(m int, g *seacastGoGroup) string {
	w := p.w
	var firsts, kths []time.Duration
	p.mu.Lock()
	pub, at := g.pubNode, g.pubAt
	p.mu.Unlock()
	w.mu.Lock()
	r := w.reads[g.chunks[0].Group]
	if r != nil {
		for i := range r.first {
			if i == pub {
				continue
			}
			if !r.first[i].IsZero() {
				firsts = append(firsts, r.first[i].Sub(at))
			}
			if !r.kth[i].IsZero() {
				kths = append(kths, r.kth[i].Sub(at))
			}
		}
	}
	w.mu.Unlock()
	q := func(ds []time.Duration, f float64) string {
		if len(ds) == 0 {
			return "-"
		}
		s := slices.Clone(ds)
		slices.Sort(s)
		return s[int(f*float64(len(s)-1))].Round(time.Millisecond).String()
	}
	return fmt.Sprintf("seacast-go on Waggle, message %d: the first chunk read p10/p50/p90 %s/%s/%s after the publish (%d nodes); "+
		"the need-th distinct chunk read p10/p50/p90/max %s/%s/%s/%s (%d nodes)", m, q(firsts, 0.1), q(firsts, 0.5), q(firsts, 0.9),
		len(firsts), q(kths, 0.1), q(kths, 0.5), q(kths, 0.9), q(kths, 1), len(kths))
}

// takeWaggle reads the links up and every node's relation at the horizon, inside the cell, for waggleLines.
func (p *seacastGoPath) takeWaggle() {
	out, in, err := p.waggleRelations(p.context())
	up := p.waggleLinksUp()
	w := p.w
	w.mu.Lock()
	w.taken, w.linksAt, w.relOut, w.relIn, w.relErr = true, up, out, in, err
	w.mu.Unlock()
}

// waggleMesh is every node's push_out as node numbers, sorted: the graph the payload's pushes take on Waggle, for
// the cross-check dump's "mesh" record in place of gossipsub's mesh, which carries none of it. Read inside the cell.
func (p *seacastGoPath) waggleMesh(t *testing.T) [][]int {
	t.Helper()
	out, _, err := p.waggleRelations(p.context())
	if err != nil {
		t.Fatalf("SEGMENT_SEACASTGO_WAGGLE: reading the relations for the dump: %v", err)
	}
	mesh := make([][]int, len(out))
	for i, ps := range out {
		mesh[i] = []int{}
		for _, q := range ps {
			if j, ok := p.w.idx[q]; ok {
				mesh[i] = append(mesh[i], j)
			}
		}
		sort.Ints(mesh[i])
	}
	return mesh
}

// waggleLines is the Waggle arm's line: the links, the relations' sizes and what the observers counted. That
// gossipsub carried none of the payload, lines checks for both arms (no message delivered by the router's own path).
func (p *seacastGoPath) waggleLines(t *testing.T) []string {
	t.Helper()
	w := p.w
	w.mu.Lock()
	taken, up, out, in, err := w.taken, w.linksAt, w.relOut, w.relIn, w.relErr
	w.mu.Unlock()
	if !taken || err != nil {
		t.Errorf("SEGMENT_SEACASTGO_WAGGLE: the relations at the horizon: taken %v, error %v", taken, err)
	}
	sizes := func(s [][]peer.ID) string {
		if len(s) == 0 {
			return "none"
		}
		ns := make([]int, len(s))
		for i := range s {
			ns[i] = len(s[i])
		}
		sort.Ints(ns)
		return fmt.Sprintf("min %d median %d max %d", ns[0], ns[len(ns)/2], ns[len(ns)-1])
	}
	if v := w.violations.Load(); v != 0 {
		t.Errorf("SEGMENT_SEACASTGO_WAGGLE: %d messages broke the binding's rules", v)
	}
	return []string{fmt.Sprintf("seacast-go on Waggle: links %d of %d up; relation push_out %s, push_in %s; "+
		"read chunks %d (read again %d) of %d B data, control %d of %d B; written chunks %d of %d B; violations %d",
		up, w.links, sizes(out), sizes(in), w.chunks.Load(), w.dups.Load(), w.bytes.Load(),
		w.ctrl.Load(), w.ctrlBytes.Load(), w.sentChunks.Load(), w.sent.Load(), w.violations.Load())}
}
