package segmentintegrationtest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/libp2p/go-libp2p/core/peer"
)

// smallSGGate is the validation on seacast-go of the votes, and of each kind SMSG_VERIFY_KINDS names, with
// SMSG_VERIFY_US above 0 (smallSGGatedTypes): what the fork's topic validator does to those kinds' messages before
// pubsub delivers and forwards them (smallCPU.validate), done in seacast-go's level 1. Each such message is one chunk
// (newSmallSG refuses any other), so one validation covers it, as one covers the fork's.
//
// A gated type's Verify defers a chunk of a group the node has not validated (VerdictDefer), so the node keeps it in
// its deferred store and neither holds, forwards, offers nor delivers it; its later copies are tied to it. That first
// verdict starts the validation (start): it waits for one of the node's workers, the same smallCPU the fork's
// validator uses, holds it for the cost, and then has the node run HeaderValidated for the group's key on its
// goroutine, which resumes the kept copy through Verify, now passing. Level 1 first judges a copy in on_chunk, after
// its checks of an id seen or waiting and of a live group, so a copy the binding read but the node drops before that
// (a frame its early buffer discards, a duplicate) costs no CPU. A node's own message is
// validated at its publish, as the fork's validator accepts a node's own message at once. With the gate on, the arm's deferred store
// keeps every gated message a peer can send (smallSGGate.pending), so no deferred copy is refused.
//
// The gated types stay authenticable (their gate open), so a node still asks for a message it was only offered: a shut
// gate would hold the offer back until the gate opened, and with no chunk deferred the validation would never start.
type smallSGGate struct {
	types map[seacast.TypeID]bool // the gated types
	cpus  []*smallCPU             // each node's, the fork's validator's (useCPUs)
	ctxs  []context.Context
	// do runs f on node i's goroutine (its driver's Do); open opens g's gate there (HeaderValidated for g's key). A
	// test gives its own.
	do   func(ctx context.Context, i int, f func(n *seacast.Node[peer.ID], now time.Time)) error
	open func(n *seacast.Node[peer.ID], now time.Time, g seacast.GroupID)
	// pending is the deferred store's copies a peer keeps (seacast.Config.PendingPerPeer) with the gate on: the cell's
	// gated messages, every one a peer could send.
	pending int

	mu      []sync.Mutex
	ok      []map[seacast.GroupID]bool // validated, at the node
	started []map[seacast.GroupID]bool // its validation started, at the node
	done    atomic.Int64               // validations that finished and had the node open the group
	lost    atomic.Int64               // validations that ended with their context first
	// busy is each node's validations started and not yet ended, waiting for a worker or on one; peak the most a node
	// had at once, the counterpart of the fork's validation queue (SMSG_VALIDATE_QUEUE).
	busy []atomic.Int64
	peak atomic.Int64
}

// smallSGGatedTypes is the types of a cell's seacast-go kinds that the gate validates: the votes', which the fork
// validates on their subnets' topics, and those of the background kinds verifyKinds names (SMSG_VERIFY_KINDS), which it
// validates on their kinds' topics. A named kind the gate can't validate is an error: the aggregates, whose type is
// their rule's, and the payload, whose groups HeaderValidated never opens.
func smallSGGatedTypes(types []seacast.TypeID, verifyKinds string) ([]seacast.TypeID, error) {
	named := map[seacast.TypeID]bool{smallSGTypeVote: true}
	for _, name := range strings.Split(verifyKinds, ",") {
		if name = strings.TrimSpace(name); name == "" {
			continue
		}
		ty, ok := smallSGTypes[name]
		if !ok {
			continue // a kind seacast-go doesn't carry: the fork's alone
		}
		if ty == smallSGTypeAggregate && slices.Contains(types, ty) {
			return nil, fmt.Errorf("SMSG_VERIFY_KINDS names the aggregates, which seacast-go's arm validates by their rule")
		}
		if ty == seacast.TypePayload && slices.Contains(types, ty) {
			return nil, fmt.Errorf("SMSG_VERIFY_KINDS names the payload, whose gate HeaderValidated never opens")
		}
		named[ty] = true
	}
	var out []seacast.TypeID
	for _, t := range types {
		if named[t] {
			out = append(out, t)
		}
	}
	return out, nil
}

func newSmallSGGate(n int, types ...seacast.TypeID) *smallSGGate {
	v := &smallSGGate{types: map[seacast.TypeID]bool{}, cpus: make([]*smallCPU, n), ctxs: make([]context.Context, n),
		mu: make([]sync.Mutex, n), ok: make([]map[seacast.GroupID]bool, n), started: make([]map[seacast.GroupID]bool, n),
		busy: make([]atomic.Int64, n),
		open: func(n *seacast.Node[peer.ID], now time.Time, g seacast.GroupID) { n.HeaderValidated(now, g.Key()) }}
	for _, t := range types {
		v.types[t] = true
	}
	for i := range n {
		v.ok[i], v.started[i] = map[seacast.GroupID]bool{}, map[seacast.GroupID]bool{}
	}
	return v
}

// gated says whether the gate validates type t's messages: never without the gate.
func (v *smallSGGate) gated(t seacast.TypeID) bool { return v != nil && v.types[t] }

// validated says whether node i may take g's chunks: always for a type the gate doesn't validate.
func (v *smallSGGate) validated(i int, g seacast.GroupID) bool {
	if !v.gated(g.Type()) {
		return true
	}
	v.mu[i].Lock()
	defer v.mu[i].Unlock()
	return v.ok[i][g]
}

// own marks node i's own message g validated, before its publish.
func (v *smallSGGate) own(i int, g seacast.GroupID) {
	v.mu[i].Lock()
	v.ok[i][g], v.started[i][g] = true, true
	v.mu[i].Unlock()
}

// start starts node i's validation of gated group g, at level 1's first verdict on a chunk of g there (Verify); a later
// one starts nothing.
func (v *smallSGGate) start(i int, g seacast.GroupID) {
	v.mu[i].Lock()
	if v.started[i][g] {
		v.mu[i].Unlock()
		return
	}
	v.started[i][g] = true
	v.mu[i].Unlock()
	if b := v.busy[i].Add(1); b > v.peak.Load() {
		for p := v.peak.Load(); b > p && !v.peak.CompareAndSwap(p, b); p = v.peak.Load() {
		}
	}
	ctx := v.ctxs[i]
	go func() {
		defer v.busy[i].Add(-1)
		if !v.cpus[i].hold(ctx) {
			v.lost.Add(1)
			return
		}
		err := v.do(ctx, i, func(n *seacast.Node[peer.ID], now time.Time) {
			v.mu[i].Lock()
			v.ok[i][g] = true
			v.mu[i].Unlock()
			v.open(n, now, g)
			v.done.Add(1)
		})
		if err != nil {
			v.lost.Add(1)
		}
	}()
}

// hold waits for one of c's workers, holds it for c's cost of virtual time and counts it, as validate does for a
// message of another node; false, with nothing counted, if ctx ended before the worker was free or while it held it
// (so that no validation outlives its cell's teardown).
func (c *smallCPU) hold(ctx context.Context) bool {
	t0 := time.Now()
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	wait := time.Since(t0)
	held := time.NewTimer(c.cost)
	select {
	case <-held.C:
	case <-ctx.Done():
		held.Stop()
		<-c.sem
		return false
	}
	<-c.sem
	c.mu.Lock()
	c.busy += c.cost
	c.calls++
	c.waits = append(c.waits, wait)
	c.mu.Unlock()
	return true
}

// line is the gate's counts since setup, for the arm's line: the validations done and lost, those still running
// (started and not ended: at the last slot's line, the ones the cell's end cuts, which never complete),
// the most a node had running at once, and seacast-go's deferrals (Defer) and the copies its store gave
// back at their groups' opening (Resume), over every node; "" without the gate. Deferrals less resumes is the copies
// still waiting at the line, refused by the store (tied only), or dropped from it as stale at a heartbeat:
// with none running, none waits, so a difference is a refusal or a stale drop. The kinds' delivery lines, not these,
// say whether every message arrived. (seacast-go counts Kept only on its admission path, not on on_validated's
// deferral, which the gate's copies take.)
func (v *smallSGGate) line(deferred, resumed int64) string {
	if v == nil {
		return ""
	}
	names := make([]string, 0, len(v.types))
	for _, t := range slices.Sorted(maps.Keys(v.types)) {
		names = append(names, fmt.Sprint(t))
	}
	var running int64
	for i := range v.busy {
		running += v.busy[i].Load()
	}
	return fmt.Sprintf("; validation of types %s on the nodes' CPUs: validations done %d, lost %d, running %d, at most %d at a node at once; "+
		"deferred %d, resumed %d (store %d a peer)", strings.Join(names, ","), v.done.Load(), v.lost.Load(), running, v.peak.Load(),
		deferred, resumed, v.pending)
}

// gateChecks refuses what the gate can't validate, once the cell's groups exist, and sizes the deferred store: each
// gated message must be one chunk, its validation covering the whole message as the fork's does, and its key must be
// no other group's, since HeaderValidated opens every group of the key. The store keeps
// the cell's gated messages per peer, every one a peer could send, so no deferred copy is refused; its
// bodies are bounded by the distinct chunks, since a copy of a chunk the store holds only ties its sender.
func (sg *smallSG) gateChecks() error {
	if sg.gate == nil {
		return nil
	}
	keys := map[[32]byte]int{}
	for _, cs := range sg.chunks {
		if cs != nil {
			keys[cs[0].Group.Key()]++
		}
	}
	for k, cs := range sg.chunks {
		if cs == nil || !sg.gate.gated(cs[0].Group.Type()) {
			continue
		}
		if len(cs) != 1 {
			return fmt.Errorf("SMSG_VERIFY_US: message %d of type %d is %d chunks; the gate validates one-chunk messages only", k, cs[0].Group.Type(), len(cs))
		}
		if keys[cs[0].Group.Key()] != 1 {
			return fmt.Errorf("SMSG_VERIFY_US: message %d of type %d shares its key with another group", k, cs[0].Group.Type())
		}
		sg.gate.pending++
	}
	return nil
}

// useCPUs gives the gate the nodes' CPUs, the fork's validators', so that the cell's cpu line counts the validations
// on seacast-go as it counts the fork's. The slot test calls it once the slice exists; each node's CPU is made in its
// partition's bubble before the bindings start.
func (sg *smallSG) useCPUs(cpus []*smallCPU) {
	if sg != nil && sg.gate != nil {
		sg.gate.cpus = cpus
	}
}

// smallSGGateRig is a gate of n nodes for the votes, whose driver runs a validation's opening at once, with no node, and
// records each opened group and its time (known answers KA-VG-1 to KA-VG-4).
type smallSGGateRig struct {
	v      *smallSGGate
	mu     sync.Mutex
	opened []seacast.GroupID
	at     []time.Duration
	t0     time.Time
}

func newSmallSGGateRig(ctx context.Context, n, workers int, cost time.Duration) *smallSGGateRig {
	r := &smallSGGateRig{v: newSmallSGGate(n, smallSGTypeVote), t0: time.Now()}
	for i := range n {
		r.v.cpus[i] = newSmallCPU(smallConfig{verify: cost, workers: workers})
		r.v.ctxs[i] = ctx
	}
	r.v.do = func(_ context.Context, _ int, f func(n *seacast.Node[peer.ID], now time.Time)) error {
		f(nil, time.Now())
		return nil
	}
	r.v.open = func(_ *seacast.Node[peer.ID], now time.Time, g seacast.GroupID) {
		r.mu.Lock()
		r.opened, r.at = append(r.opened, g), append(r.at, now.Sub(r.t0))
		r.mu.Unlock()
	}
	return r
}

func smallSGVoteGroup(b byte) seacast.GroupID {
	return seacast.NewGroupID(smallSGTypeVote, [32]byte{0x7e, b}, 0)
}

// KA-VG-1: without the gate the vote type accepts every chunk.
func TestSmallSGVoteGateOff(t *testing.T) {
	sg := &smallSG{types: []seacast.TypeID{seacast.TypePayload, smallSGTypeVote}, voteFams: 1}
	ot, ok := smallSGRegistry{sg: sg, i: 0}.Type(smallSGTypeVote)
	if !ok {
		t.Fatal("no vote type")
	}
	if v := ot.Verify(seacast.Chunk{Group: smallSGVoteGroup(1)}); v != seacast.VerdictAccept {
		t.Fatalf("without the gate a vote chunk's verdict is %v, want accept", v)
	}
	if !ot.Authenticable(smallSGVoteGroup(1)) {
		t.Fatal("without the gate a vote group is not authenticable")
	}
}

// KA-VG-2: with the gate a vote's or a payload-timeliness vote's chunk waits at a node until that node validated its
// group, and its first deferral there starts the validation, once; the own message is validated at once, at its node
// only; the block's chunks are not gated.
func TestSmallSGVoteGatePerNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cell := []seacast.TypeID{seacast.TypePayload, smallSGTypeBlock, smallSGTypePTC, smallSGTypeVote}
		gated, err := smallSGGatedTypes(cell, "ptc")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		sg := &smallSG{types: cell, voteFams: 1, gate: newSmallSGGate(2, gated...)}
		for i := range 2 {
			sg.gate.cpus[i] = newSmallCPU(smallConfig{verify: time.Hour, workers: 4}) // no validation ends in this test
			sg.gate.ctxs[i] = ctx
		}
		sg.gate.do = func(context.Context, int, func(*seacast.Node[peer.ID], time.Time)) error {
			t.Error("a validation ended before its hour")
			return nil
		}
		for _, ty := range []seacast.TypeID{smallSGTypeVote, smallSGTypePTC} {
			types := make([]seacast.ObjectType, 2)
			for i := range types {
				ot, ok := smallSGRegistry{sg: sg, i: i}.Type(ty)
				if !ok {
					t.Fatalf("no type %d", ty)
				}
				types[i] = ot
			}
			g := seacast.NewGroupID(ty, [32]byte{0x7e, byte(ty)}, 0)
			c := seacast.Chunk{Group: g}
			for i, ot := range types {
				before := sg.gate.busy[i].Load()
				for range 2 {
					if v := ot.Verify(c); v != seacast.VerdictDefer {
						t.Fatalf("type %d, node %d before any validation: verdict %v, want defer", ty, i, v)
					}
				}
				if d := sg.gate.busy[i].Load() - before; d != 1 {
					t.Fatalf("type %d, node %d: two deferrals started %d validations, want 1", ty, i, d)
				}
				if !ot.Authenticable(g) {
					t.Fatalf("type %d, node %d: the group is not authenticable; its offers would never be asked for", ty, i)
				}
			}
			sg.gate.own(0, g)
			if v := types[0].Verify(c); v != seacast.VerdictAccept {
				t.Fatalf("type %d, node 0 after its own publish: verdict %v, want accept", ty, v)
			}
			if v := types[1].Verify(c); v != seacast.VerdictDefer {
				t.Fatalf("type %d, node 1 after node 0's publish: verdict %v, want defer", ty, v)
			}
		}
		ot, _ := smallSGRegistry{sg: sg, i: 1}.Type(smallSGTypeBlock)
		if v := ot.Verify(seacast.Chunk{Group: seacast.NewGroupID(smallSGTypeBlock, [32]byte{0x7e, 2}, 0)}); v != seacast.VerdictAccept {
			t.Fatalf("a block chunk's verdict with the gate on is %v, want accept", v)
		}
		cancel()
		synctest.Wait()
		if sg.gate.lost.Load() != 4 || sg.gate.done.Load() != 0 || sg.gate.peak.Load() != 2 {
			t.Fatalf("lost %d, done %d, peak %d; want the 4 started lost at the end, none done, 2 at a node at most",
				sg.gate.lost.Load(), sg.gate.done.Load(), sg.gate.peak.Load())
		}
	})
}

// KA-VG-3: one worker of 10 ms: two votes read at once open 10 ms apart, each counted once; a second read starts
// nothing; then both pass.
func TestSmallSGVoteGateCPU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSmallSGGateRig(t.Context(), 1, 1, 10*time.Millisecond)
		g1, g2 := smallSGVoteGroup(3), smallSGVoteGroup(4)
		r.v.start(0, g1)
		synctest.Wait() // g1's validation holds the worker before g2's asks for it
		r.v.start(0, g2)
		r.v.start(0, g1)
		time.Sleep(time.Second)
		synctest.Wait()
		r.v.start(0, g1)
		synctest.Wait()
		if !slices.Equal(r.opened, []seacast.GroupID{g1, g2}) || !slices.Equal(r.at, []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}) {
			t.Fatalf("opened %v at %v, want g1 then g2 at 10ms and 20ms", r.opened, r.at)
		}
		busy, calls, waits := r.v.cpus[0].reset()
		if calls != 2 || busy != 20*time.Millisecond || !slices.Equal(waits, []time.Duration{0, 10 * time.Millisecond}) {
			t.Fatalf("the CPU counted %d calls, %v busy, waits %v; want 2, 20ms, [0 10ms]", calls, busy, waits)
		}
		if n := r.v.done.Load(); n != 2 || r.v.lost.Load() != 0 {
			t.Fatalf("%d openings and %d lost, want 2 and 0", n, r.v.lost.Load())
		}
		for _, g := range []seacast.GroupID{g1, g2} {
			if !r.v.validated(0, g) {
				t.Fatalf("%v not validated after its opening", g)
			}
		}
	})
}

// KA-VG-4: the cell's end ends every validation at once, the one holding a worker as the one waiting for it, also when
// the fork's validator holds the worker: none opens, each counts as lost, the CPU counts none, and no goroutine
// outlives the end (synctest.Test fails on one left blocked).
func TestSmallSGVoteGateTeardown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		r := newSmallSGGateRig(ctx, 1, 1, time.Hour)
		g1, g2 := smallSGVoteGroup(5), smallSGVoteGroup(6)
		r.v.start(0, g1)
		synctest.Wait()
		r.v.start(0, g2) // waits for the worker g1 holds
		synctest.Wait()
		t0 := time.Now()
		cancel()
		synctest.Wait()
		if el := time.Since(t0); el != 0 {
			t.Fatalf("the validations ended %v after the cancel, want at once", el)
		}
		if len(r.opened) != 0 || r.v.lost.Load() != 2 || r.v.validated(0, g1) || r.v.validated(0, g2) || r.v.busy[0].Load() != 0 {
			t.Fatalf("opened %v, lost %d, busy %d; want none opened, 2 lost, none busy", r.opened, r.v.lost.Load(), r.v.busy[0].Load())
		}
		if _, calls, _ := r.v.cpus[0].reset(); calls != 0 {
			t.Fatalf("the CPU counted %d calls, want none", calls)
		}
		select {
		case r.v.cpus[0].sem <- struct{}{}: // the worker is free again
		default:
			t.Fatal("the worker stays held after the cancel")
		}
		// The fork's validator, on the same CPU, holds the worker through the cell's end: a validation waiting for it
		// still ends at the cancel.
		ctx2, cancel2 := context.WithCancel(t.Context())
		r.v.ctxs[0] = ctx2
		g3 := smallSGVoteGroup(7)
		r.v.start(0, g3)
		synctest.Wait()
		cancel2()
		synctest.Wait()
		if r.v.lost.Load() != 3 || r.v.busy[0].Load() != 0 {
			t.Fatalf("with the worker held elsewhere, lost %d, busy %d after the cancel; want 3, 0", r.v.lost.Load(), r.v.busy[0].Load())
		}
		<-r.v.cpus[0].sem
	})
}

// KA-VG-6: the gate validates the votes and the kinds SMSG_VERIFY_KINDS names that the cell carries on seacast-go,
// refuses the aggregates and the payload, and refuses a gated message of several chunks or with another group's key; its store keeps
// the cell's gated messages a peer.
func TestSmallSGVoteGateKinds(t *testing.T) {
	cell := []seacast.TypeID{seacast.TypePayload, smallSGTypeBlock, smallSGTypePTC, smallSGTypeVote}
	for _, c := range []struct {
		kinds string
		want  []seacast.TypeID
	}{
		{"", []seacast.TypeID{smallSGTypeVote}},
		{"ptc", []seacast.TypeID{smallSGTypePTC, smallSGTypeVote}},
		{" ptc , bids", []seacast.TypeID{smallSGTypePTC, smallSGTypeVote}},
		{"aggregates", []seacast.TypeID{smallSGTypeVote}}, // not on seacast-go in this cell: the fork's alone
	} {
		got, err := smallSGGatedTypes(cell, c.kinds)
		if err != nil || !slices.Equal(got, c.want) {
			t.Fatalf("SMSG_VERIFY_KINDS=%q: gated %v (%v), want %v", c.kinds, got, err, c.want)
		}
	}
	if got, _ := smallSGGatedTypes([]seacast.TypeID{seacast.TypePayload}, "ptc"); len(got) != 0 {
		t.Fatalf("a cell without votes or ptc on seacast-go gates %v, want nothing", got)
	}
	if _, err := smallSGGatedTypes([]seacast.TypeID{smallSGTypeAggregate, smallSGTypeVote}, "aggregates"); err == nil {
		t.Fatal("SMSG_VERIFY_KINDS=aggregates with the aggregates on seacast-go: no error")
	}
	if _, err := smallSGGatedTypes(cell, "payload"); err == nil {
		t.Fatal("SMSG_VERIFY_KINDS=payload with the payload on seacast-go: no error")
	}
	one := func(ty seacast.TypeID, key byte, n int) []seacast.Chunk {
		cs := make([]seacast.Chunk, n)
		for i := range cs {
			cs[i] = seacast.Chunk{Group: seacast.NewGroupID(ty, [32]byte{key}, 0), Index: uint32(i)} // lint:ignore uintcast -- below 4.
		}
		return cs
	}
	sg := &smallSG{gate: newSmallSGGate(1, smallSGTypePTC, smallSGTypeVote),
		chunks: [][]seacast.Chunk{one(smallSGTypeVote, 1, 1), one(smallSGTypeVote, 2, 1), nil, one(smallSGTypePTC, 3, 1), one(smallSGTypeBlock, 4, 3)}}
	if err := sg.gateChecks(); err != nil || sg.gate.pending != 3 {
		t.Fatalf("gateChecks: %v, store %d a peer; want no error, 3", err, sg.gate.pending)
	}
	sg = &smallSG{gate: newSmallSGGate(1, smallSGTypePTC), chunks: [][]seacast.Chunk{one(smallSGTypePTC, 3, 2)}}
	if err := sg.gateChecks(); err == nil {
		t.Fatal("gateChecks passed a two-chunk ptc message")
	}
	sg = &smallSG{gate: newSmallSGGate(1, smallSGTypeVote), chunks: [][]seacast.Chunk{one(smallSGTypeVote, 1, 1), one(smallSGTypeBlock, 1, 1)}}
	if err := sg.gateChecks(); err == nil {
		t.Fatal("gateChecks passed a vote whose key is the block's")
	}
	if err := (&smallSG{}).gateChecks(); err != nil {
		t.Fatalf("without the gate gateChecks says %v", err)
	}
}
