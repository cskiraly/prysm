package segmentintegrationtest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/testing/gossipsim"
	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"
	"github.com/sukunrt/go-waggle/woof"
)

// The aggregates on sukunrt's go-waggle woof package (SMSG_WOOF_ENGINE=sukunrt): EIP-8529 as that package runs it,
// "EIP-8529 at its recommended values (sukunrt's go-waggle woof package)". It runs inside the WOOF arm's cell
// (SMSG_SG_KINDS=aggregates, SMSG_SG_WOOF=1), so every other kind stays on the gs arm and the arm's refusals hold,
// but the seacast-go binding doesn't start. Each node of a partition gets one topic on its own go-waggle (setup's
// go-waggle, in go-waggle's default stream mode: smallSGWaggle), with one woof.Woof on it. The package's App accepts every header and
// aggregate at once; an aggregate's delivery to a node is its App's VerifyAggregate, which writes the node's arrival
// of the message (smallRecords.arr), as the binding's completion does (smallSG.event). EIP-8529 has no aggregate rule,
// so pq-silver's (smallsgagg_test.go) doesn't run: every aggregate goes to every node.

// smallSGSukunTopic is the aggregates' topic on each node's go-waggle under the engine.
const smallSGSukunTopic = "eip8529/aggregates"

// smallSGWaggle makes a node's go-waggle for setup (smallSG.setup). Under the engine (sukun) it is go-waggle's
// default mode, where a node sends on the streams its peers open and reads those it opens, as the package's own
// tests run it. Without the engine it is the outbound mode (gw.WithOutboundSendStreams), which network 3's binding
// ran in, in dn2 and in the published cells. Every node of a cell gets the same mode, so no link mixes the two.
func smallSGWaggle(sukun bool) *gw.Waggle {
	if sukun {
		return gw.NewWaggle()
	}
	return gw.NewWaggle(gw.WithOutboundSendStreams())
}

// smallSGSukunRefused is the knobs the engine refuses beside SMSG_SG_WOOF's own: each sets what only the seacast-go
// binding has (go-waggle's queue to a peer: the package fixes its own, woof.SendQueueSize; the seacast-go nodes' beat).
var smallSGSukunRefused = []string{"SMSG_SG_SENDQ", "SMSG_SG_GOSSIP_PACE"}

// smallSGSukunCheck reads SMSG_WOOF_ENGINE through getenv, with woof SMSG_SG_WOOF's value: whether the aggregates run
// on sukunrt's woof package, or why the cell can't run with it: a value other than sukunrt, no SMSG_SG_WOOF, or a knob
// of smallSGSukunRefused.
func smallSGSukunCheck(getenv func(string) string, woof bool) (bool, error) {
	switch v := getenv("SMSG_WOOF_ENGINE"); v {
	case "":
		return false, nil
	case "sukunrt":
	default:
		return false, fmt.Errorf("bad SMSG_WOOF_ENGINE %q (want sukunrt, or unset)", v)
	}
	if !woof {
		return false, errors.New("SMSG_WOOF_ENGINE=sukunrt runs in the WOOF arm's cell, and needs SMSG_SG_WOOF=1")
	}
	for _, k := range smallSGSukunRefused {
		if getenv(k) != "" {
			return false, fmt.Errorf("SMSG_WOOF_ENGINE=sukunrt cannot run with %s: it sets what only the seacast-go binding has", k)
		}
	}
	// SMSG_ORDER records a seacast-go kind's chunks from the binding's reads and writes, which the engine has none of.
	sgKinds := strings.Split(getenv("SMSG_SG_KINDS"), ",")
	for name := range strings.SplitSeq(getenv("SMSG_ORDER"), ",") {
		if name != "" && slices.Contains(sgKinds, name) {
			return false, fmt.Errorf("SMSG_WOOF_ENGINE=sukunrt cannot run with SMSG_ORDER naming %s: its record reads the seacast-go binding's chunks", name)
		}
	}
	return true, nil
}

// smallSGSukunConfig is a node's woof.Config: the package's DefaultConfig with EIP-8529's recommended PUSH_PHASE and
// REQUEST_DELAY of 0, unless network 2's knobs set them (times), the cell's slot as the slot's duration, and genesis at
// the cell's first slot, so that a message's slot in the cell is its aggregate's slot.
func smallSGSukunConfig(times smallSGWoofTimes, genesis time.Time, slot time.Duration) woof.Config {
	c := woof.DefaultConfig()
	c.PushPhase, c.RequestDelay = times.push, times.delay
	c.GenesisTime, c.SlotDuration = genesis, slot
	return c
}

// smallSGSukunResults is where an App's checks answer, and where SMSG_WOOF_STOPFETCH's rule calls: the node's
// woof.Woof.
type smallSGSukunResults interface {
	HeaderResult(req woof.HeaderRequest, res woof.Result, root woof.Root)
	AggregateResult(req woof.AggregateRequest, valid bool)
	smallSGSukunStopper
}

// smallSGSukun is the engine's state: each aggregate's id, header, proof and proof_chunks_root, made before any node
// starts and only read after; each node's woof.Woof and topic, written by its partition's setup; and what the nodes'
// hooks counted.
type smallSGSukun struct {
	times smallSGWoofTimes
	slot  time.Duration
	// ids, headers, proofs and roots are message k's (zero for a message of another kind), and idOf each id's message.
	ids     []woof.AggregateID
	headers [][]byte
	proofs  [][]byte
	roots   []woof.Root
	idOf    map[woof.AggregateID]int
	// msgs is the aggregates' messages, in order; sameCut is how many of them the package cuts into the cell's own
	// chunks, byte for byte.
	msgs    []int
	sameCut int
	nodes   []*woof.Woof
	topics  []*gw.Topic
	// admitted is whether message k's publish was handed to the package; a refused one counts in no pair.
	admitted []atomic.Bool
	// heardAt is when node i received its first metadata message of message k (virtual UnixNano, 0 none).
	heardAt [][]atomic.Int64
	// What the hooks counted over every node: messages and bytes sent and received by kind; messages about an id not of
	// the cell; header checks, those of a header not the aggregate's, aggregate checks, those of a proof not the
	// aggregate's; and deliveries.
	sentMsgs, sentBytes, recvMsgs, recvBytes [woof.NumKinds]atomic.Int64
	foreign, headerChecks, badHeaders        atomic.Int64
	aggChecks, badProofs, delivered          atomic.Int64
	// sf is SMSG_WOOF_STOPFETCH's rule (smallsgsukunstop_test.go), nil without the knob.
	sf *smallSGSukunStop
}

// newSmallSGSukun makes the engine's aggregates from the cell's chunks (chunks, message k's under the seacast-go cut;
// nil for a message of another kind) for n nodes, with msgs messages perSlot a slot. Message k's aggregate has the
// message's slot, the aggregator index k (one aggregator a message: the package keeps one aggregate of a slot and
// aggregator), a header of the claim's size that carries k, and as its proof the chunks' data in order. The header
// root is the header's SHA-256, standing in for the header's SSZ root. The header's other bytes are pseudo-random,
// as a signed header's are: the package snappy-compresses each message's pieces, and zeros would shrink to almost
// nothing, where network 3's binding writes its claim of the same size uncompressed.
func newSmallSGSukun(chunks [][][]byte, n, perSlot int, times smallSGWoofTimes, slot time.Duration) *smallSGSukun {
	sk := &smallSGSukun{times: times, slot: slot, ids: make([]woof.AggregateID, len(chunks)),
		headers: make([][]byte, len(chunks)), proofs: make([][]byte, len(chunks)), roots: make([]woof.Root, len(chunks)),
		idOf: map[woof.AggregateID]int{}, nodes: make([]*woof.Woof, n), topics: make([]*gw.Topic, n),
		admitted: make([]atomic.Bool, len(chunks)), heardAt: make([][]atomic.Int64, n)}
	for i := range n {
		sk.heardAt[i] = make([]atomic.Int64, len(chunks))
	}
	for k, cs := range chunks {
		if cs == nil {
			continue
		}
		h := gossipsim.HighEntropyPayload(smallSGClaimLen, 0x8529_0000_0000^uint64(k)) // lint:ignore uintcast -- a message index.
		binary.BigEndian.PutUint64(h, uint64(k))                                       // lint:ignore uintcast -- a message index.
		sk.headers[k] = h
		sk.proofs[k] = bytes.Join(cs, nil)
		_, sk.roots[k] = woof.ProofChunks(sk.proofs[k])
		sk.ids[k] = woof.AggregateID{Slot: uint64(k / max(perSlot, 1)), AggregatorIndex: uint64(k), HeaderRoot: sha256.Sum256(h)} // lint:ignore uintcast -- small indices.
		sk.idOf[sk.ids[k]] = k
		sk.msgs = append(sk.msgs, k)
		cut := woof.ComputeProofChunks(sk.proofs[k])
		same := len(cs) == len(cut)
		for j := 0; same && j < len(cs); j++ {
			same = bytes.Equal(cs[j], cut[j])
		}
		if same {
			sk.sameCut++
		}
	}
	return sk
}

// smallSGSukunTap is where node i's messages are counted beside the engine's own counts, as the binding's reads and
// writes count its chunks and control (smallSG.read, smallSG.wrote): the node's first chunk of each message, its
// kinds' bytes received and queued (own), its recording tracer's data and control received and data written, and a
// publisher's chunk messages of its own aggregate (later). The hook gives a message's whole size, its length prefix,
// id and metadata included, and a header when it carries one, where the binding counts a chunk's pieces alone. It
// doesn't tell a duplicate, so the tracer counts none of the engine's (its line has the package's), nor a push from
// an answer, so a publisher's sends of its own all count in later. A nil own or tracer counts nothing there.
type smallSGSukunTap struct {
	first  []atomic.Int64 // node i's, virtual UnixNano
	own    *smallTracer
	tracer *recordingTracer
	kind   []int          // each message's kind
	pub    []int          // each message's publisher
	later  []atomic.Int32 // each message's
}

// add makes node i's topic on its go-waggle gwi and its woof.Woof on it, with the slots counted from genesis, its
// deliveries written in rec and its messages counted through tap, and subscribes the topic. The node doesn't start
// (start).
func (sk *smallSGSukun) add(i int, gwi *gw.Waggle, genesis time.Time, rec *smallRecords, tap smallSGSukunTap) error {
	var wf *woof.Woof
	tp, err := gwi.NewTopic(smallSGSukunTopic, woof.SendQueueSize, func(ctx context.Context, p peer.ID) { wf.OnSendComplete(ctx, p) })
	if err != nil {
		return err
	}
	cfg := smallSGSukunConfig(sk.times, genesis, sk.slot)
	cfg.OnMessage = func(sent bool, _ peer.ID, id woof.AggregateID, kind woof.Kind, size int) {
		sk.message(i, sent, id, kind, size, tap)
	}
	app := &smallSGSukunApp{sk: sk, i: i, rec: rec}
	wf = woof.New(tp, cfg, app)
	app.res = wf
	tp.Subscribe() // once, right after the topic is made: go-waggle's error ("topic closed") can't come
	sk.nodes[i], sk.topics[i] = wf, tp
	return nil
}

// message counts one message node i sent or received about id, of kind and size, in the engine's counts and through
// tap; for a received one it records when the node first heard of the aggregate (a metadata message) and its first
// chunk. The package calls its hook before it checks the message, so these are messages received, not taken.
func (sk *smallSGSukun) message(i int, sent bool, id woof.AggregateID, kind woof.Kind, size int, tap smallSGSukunTap) {
	if kind >= woof.NumKinds {
		return
	}
	chunk, now := kind != woof.KindMetadata, time.Now().UnixNano()
	if sent {
		sk.sentMsgs[kind].Add(1)
		sk.sentBytes[kind].Add(int64(size))
		if chunk && tap.tracer != nil {
			tap.tracer.ExternalSent(size)
		}
	} else {
		sk.recvMsgs[kind].Add(1)
		sk.recvBytes[kind].Add(int64(size))
		if tap.tracer != nil {
			tap.tracer.ExternalRecv(size, chunk, false)
		}
	}
	var tl *smallTimeline // the slot timeline: a metadata message as control, a chunk message of a known id as data
	if tap.own != nil {
		tl = tap.own.tl
	}
	if !chunk {
		tl.externalCtl(i, 0, int64(size), sent) // woof_meta, the engine's one control type (timelineExtra)
	}
	k, ok := sk.idOf[id]
	if !ok {
		sk.foreign.Add(1)
		return
	}
	if chunk {
		tl.externalData(i, tap.kind[k], int64(size), sent)
	}
	switch {
	case sent && chunk:
		if tap.own != nil {
			tap.own.txKind[tap.kind[k]].Add(int64(size))
		}
		if i == tap.pub[k] {
			tap.later[k].Add(1)
		}
	case !sent && chunk:
		if tap.own != nil {
			tap.own.rxKind[tap.kind[k]].Add(int64(size))
		}
		tap.first[k].CompareAndSwap(0, now)
	case !sent:
		sk.heardAt[i][k].CompareAndSwap(0, now)
	}
}

// peers is node i's peers with room on its topic. Read only before the node starts: go-waggle reads them on the
// sender's goroutine.
func (sk *smallSGSukun) peers(i int) []peer.ID { return sk.topics[i].PeersWithCapacity() }

// start starts the woof nodes of the partition's nodes (owns). It reads only their entries: another partition writes
// its own in its bubble.
func (sk *smallSGSukun) start(owns func(int) bool) {
	for i := range sk.nodes {
		if owns(i) && sk.nodes[i] != nil {
			sk.nodes[i].Start()
		}
	}
}

// stop closes the woof nodes of the partition's nodes, and with each its topic. It reads only their entries, as start
// does.
func (sk *smallSGSukun) stop(owns func(int) bool) {
	for i := range sk.nodes {
		if owns(i) && sk.nodes[i] != nil {
			sk.nodes[i].Close()
		}
	}
}

// publish hands message k's aggregate to its publisher pub's woof node, and marks it admitted unless refused.
func (sk *smallSGSukun) publish(k, pub int) error {
	if sk.proofs[k] == nil {
		return fmt.Errorf("message %d is no aggregate of the engine", k)
	}
	if err := sk.nodes[pub].Publish(sk.ids[k], sk.headers[k], sk.proofs[k]); err != nil {
		return err
	}
	sk.admitted[k].Store(true)
	if sk.sf != nil { // the publisher holds its own aggregate
		sk.sf.hold(pub, k, sk.ids, sk.nodes[pub])
	}
	return nil
}

// smallSGSukunApp is node i's woof.App: it accepts an id of the cell's, accepts a header that is its aggregate's with
// the aggregate's proof_chunks_root, and accepts a complete aggregate whose proof is the published one, writing its
// arrival at node i there. Anything else it ignores or rejects and counts. It answers at once, on the package's own
// goroutine, through res (the node's Woof), whose answers wait in the node's inbox.
type smallSGSukunApp struct {
	sk  *smallSGSukun
	i   int
	rec *smallRecords
	res smallSGSukunResults
}

func (a *smallSGSukunApp) CheckID(id woof.AggregateID) woof.Result {
	if _, ok := a.sk.idOf[id]; !ok {
		return woof.Ignore
	}
	return woof.Accept
}

func (a *smallSGSukunApp) VerifyHeader(req woof.HeaderRequest) {
	a.sk.headerChecks.Add(1)
	k, ok := a.sk.idOf[req.ID]
	if !ok || !bytes.Equal(req.Header, a.sk.headers[k]) {
		a.sk.badHeaders.Add(1)
		a.res.HeaderResult(req, woof.Reject, woof.Root{})
		return
	}
	a.res.HeaderResult(req, woof.Accept, a.sk.roots[k])
	if a.sk.sf != nil {
		a.sk.sf.header(a.i, k, a.sk.ids, a.res)
	}
}

func (a *smallSGSukunApp) VerifyAggregate(req woof.AggregateRequest) {
	a.sk.aggChecks.Add(1)
	k, ok := a.sk.idOf[req.ID]
	if !ok || !bytes.Equal(req.Proof, a.sk.proofs[k]) {
		a.sk.badProofs.Add(1)
		a.res.AggregateResult(req, false)
		return
	}
	if a.rec.arr[a.i][k].CompareAndSwap(0, time.Now().UnixNano()) {
		a.sk.delivered.Add(1)
	}
	a.res.AggregateResult(req, true)
	if a.sk.sf != nil {
		a.sk.sf.hold(a.i, k, a.sk.ids, a.res)
	}
}

// label is the engine's name in the cell's lines: the author's at the recommended values, and the timings named
// otherwise.
func (sk *smallSGSukun) label() string {
	if !sk.times.set() {
		return "EIP-8529 at its recommended values (sukunrt's go-waggle woof package)"
	}
	return fmt.Sprintf("EIP-8529 at PUSH_PHASE %v and REQUEST_DELAY %v (sukunrt's go-waggle woof package)", sk.times.push, sk.times.delay)
}

// kindsLine is the engine's line in place of the seacast-go kinds' line.
func (sk *smallSGSukun) kindsLine() string {
	proof, chunk := 0, 0
	for _, k := range sk.msgs {
		proof += len(sk.proofs[k])
	}
	if len(sk.msgs) > 0 {
		proof /= len(sk.msgs)
		chunk = (proof + woof.TotalProofChunks - 1) / woof.TotalProofChunks
	}
	return fmt.Sprintf("%s (SMSG_WOOF_ENGINE=sukunrt): the aggregates on Waggle topic %q, %d aggregates, proofs of %d B mean (the "+
		"seacast-go cut's chunks in order; the package's %d chunks of about %d B equal the cut's in %d of %d), headers of %d B (the "+
		"claim's size, pseudo-random past the message's index, so that the package's compression doesn't shrink them); each "+
		"node one woof node on its own go-waggle, no seacast-go binding and no seacast-go beat; the kinds' gossipsub topics "+
		"carry no messages, only their subscriptions and mesh control; the per-node lines count the package's chunk messages "+
		"whole (framing, and a header when one rides along) as the aggregates' data received, and as written when the "+
		"package hands them to go-waggle (before the write, where the binding counts a write done), its metadata messages "+
		"received as control, no duplicates (the package's line has its own), and a publisher's chunk messages of its own "+
		"aggregate as sent later, pushes and answers together",
		sk.label(), smallSGSukunTopic, len(sk.msgs), proof, woof.TotalProofChunks, chunk, sk.sameCut, len(sk.msgs), smallSGClaimLen)
}

// setupLine is the engine's settings for the cell's setup lines.
func (sk *smallSGSukun) setupLine() string {
	c := smallSGSukunConfig(sk.times, time.Time{}, sk.slot)
	stop := "" // the line without SMSG_WOOF_STOPFETCH is the earlier cells' to the byte
	if sk.sf != nil {
		stop = "; SMSG_WOOF_STOPFETCH: a node calls the package's StopFetching on an aggregate whose votes a held aggregate " +
			"of its committee covers (EIP-8529's MAY), when it comes to hold the covering one and at the covered one's header"
	}
	return fmt.Sprintf("%s: PUSH_PEERS %d, PUSH_PHASE %v, ANNOUNCE_INTERVAL %v, MAX_REQUESTS_PER_PEER %d, REQUEST_DELAY %v, "+
		"REQUEST_TIMEOUT %v + %v a byte, serve limit %d, buffered messages a header check %d, slots of %v from the cell's first, "+
		"inclusion delay %d, clock disparity %v; the package's queue to a peer %d; go-waggle in its default stream mode (a "+
		"node sends on the streams its peers open, as the package's own tests run it; network 3's binding runs in the "+
		"outbound mode); headers and aggregates accepted at once; "+
		"no aggregate rule (pq-silver's isn't EIP-8529's); the package draws from its own source, seeded by the runtime, so two "+
		"runs of one seed can differ in the aggregates' timings%s",
		sk.label(), c.PushPeers, c.PushPhase, c.AnnounceInterval, c.MaxRequestsPerPeer, c.RequestDelay, c.RequestTimeout,
		c.RequestTimeoutPerByte, c.ServeLimit, c.MaxBuffered, c.SlotDuration, c.InclusionDelay, c.ClockDisparity, woof.SendQueueSize, stop)
}

// smallSGSukunPairs is the (node, aggregate) pairs of the aggregates published and admitted: delivered, and the
// undelivered split by what the node had received of the aggregate.
type smallSGSukunPairs struct {
	pairs, delivered int
	// heardNoChunk is the undelivered pairs where the node heard of the aggregate at least stallAfter before the count
	// and received no chunk of it. The package's stall (678: a peer it added after the peer's announcement, or one back
	// with the same have, is never asked) lands here when no other peer gave the node a chunk; so does a node whose
	// requests all waited, for a free slot or in a send queue, or expired. heardRecent is those that heard of it later: a request
	// can be on its way. someChunks is those where it received a chunk (a slow node, or a stall after some chunks:
	// the count can't tell them apart); unheard those where it received nothing.
	heardNoChunk, heardRecent, someChunks, unheard int
}

// stallAfter is how long after a node first hears of an aggregate a request it made at once has ended, answered or
// expired: REQUEST_DELAY, then a request's timeout at the largest chunk EIP-8529 allows.
func (sk *smallSGSukun) stallAfter() time.Duration {
	c := smallSGSukunConfig(sk.times, time.Time{}, sk.slot)
	return c.RequestDelay + c.RequestTimeout + time.Duration(woof.MaxProofChunkSize)*c.RequestTimeoutPerByte
}

// pairs counts, at now (virtual UnixNano), the pairs of the aggregates published through slot s (published: message
// k's release, and not skipped; pub its publisher) and admitted by the package, from the nodes' arrivals (arr), first
// chunks (first) and when they first heard of each.
func (sk *smallSGSukun) pairs(n, s, perSlot int, published func(int) bool, pub []int, arr, first [][]atomic.Int64, now int64) smallSGSukunPairs {
	var p smallSGSukunPairs
	recent := now - int64(sk.stallAfter())
	for _, k := range sk.msgs {
		if k >= (s+1)*perSlot || !published(k) || !sk.admitted[k].Load() {
			continue
		}
		for i := range n {
			if i == pub[k] {
				continue
			}
			p.pairs++
			h := sk.heardAt[i][k].Load()
			switch {
			case arr[i][k].Load() != 0:
				p.delivered++
			case first[i][k].Load() != 0:
				p.someChunks++
			case h != 0 && h <= recent:
				p.heardNoChunk++
			case h != 0:
				p.heardRecent++
			default:
				p.unheard++
			}
		}
	}
	return p
}

// stats is the nodes' woof.Stats summed.
func (sk *smallSGSukun) stats() woof.Stats {
	var t woof.Stats
	for _, wf := range sk.nodes {
		if wf == nil {
			continue
		}
		s := wf.Stats()
		for k := range t.Sent {
			t.Sent[k].Msgs += s.Sent[k].Msgs
			t.Sent[k].Bytes += s.Sent[k].Bytes
			t.Received[k].Msgs += s.Received[k].Msgs
			t.Received[k].Bytes += s.Received[k].Bytes
		}
		t.HeaderBytesSent += s.HeaderBytesSent
		t.HeaderBytesReceived += s.HeaderBytesReceived
		t.ChunksReceived += s.ChunksReceived
		t.DuplicateChunks += s.DuplicateChunks
		t.DuplicateChunkBytes += s.DuplicateChunkBytes
		t.DuplicateHeaders += s.DuplicateHeaders
		t.HeaderChecks += s.HeaderChecks
		t.Pushed += s.Pushed
		t.Served += s.Served
		t.RequestsIgnored += s.RequestsIgnored
		t.RequestsSent += s.RequestsSent
		t.RequestExpiries += s.RequestExpiries
		t.AnnouncesToComplete += s.AnnouncesToComplete
		t.Completed += s.Completed
		t.Invalid += s.Invalid
		t.Tracked += s.Tracked
		for r := range t.Rejects {
			t.Rejects[r] += s.Rejects[r]
			t.Ignores[r] += s.Ignores[r]
		}
	}
	return t
}

// line is the engine's slot line, in place of seacast-go's: s the slot, links and up the links set up and found up at
// setup, published, refused and routed the cell's counts (publishes, those refused, and messages delivered on the
// kinds' gossipsub topics), p the pairs and st the nodes' stats.
func (sk *smallSGSukun) line(s, links, up int, published, refused, routed int64, p smallSGSukunPairs, st woof.Stats) string {
	kinds := func(msgs, size *[woof.NumKinds]atomic.Int64) string {
		parts := make([]string, 0, woof.NumKinds)
		for k := range woof.NumKinds {
			parts = append(parts, fmt.Sprintf("%v %d (%d B)", k, msgs[k].Load(), size[k].Load()))
		}
		return strings.Join(parts, ", ")
	}
	reasons := func(counts [woof.NumReasons]int64) string {
		var parts []string
		for r, c := range counts {
			if c > 0 {
				parts = append(parts, fmt.Sprintf("%v %d", woof.Reason(r), c)) // lint:ignore uintcast -- a reason below NumReasons.
			}
		}
		if len(parts) == 0 {
			return "none"
		}
		return strings.Join(parts, ", ")
	}
	stop := "" // the line without SMSG_WOOF_STOPFETCH is the earlier cells' to the byte
	if sk.sf != nil {
		stop = sk.sf.line(sk.msgs)
	}
	return fmt.Sprintf("sukunrt's woof, slot %d (counts since setup, over every node): links %d of %d up at setup; publishes %d, "+
		"refused %d; delivered pairs %d of %d (of the admitted publishes), undelivered: heard of it at least %v before the "+
		"slot's end and received no chunk %d (where 678's stall lands: a peer the package added after its announcement, or one "+
		"back with the same have, is never asked; so does a node whose requests all waited, for a free slot or in a send "+
		"queue, or expired), heard of it later and "+
		"received no chunk %d, received some chunks %d, received nothing of it %d; header checks %d (not the aggregate's %d), "+
		"aggregates checked %d (proof not the published one %d), messages "+
		"about an id not of the cell %d; delivered on the kinds' gossipsub topics %d; sent %s; received %s; pushed %d, served "+
		"%d, requests sent %d, ignored %d, expired %d; chunks received %d, duplicates %d (%d B), duplicate headers %d; "+
		"announces to a peer with every chunk %d; completed %d, invalid %d; rejects: %s; ignores: %s%s",
		s+1, up, links, published, refused, p.delivered, p.pairs, sk.stallAfter(), p.heardNoChunk, p.heardRecent, p.someChunks, p.unheard,
		sk.headerChecks.Load(), sk.badHeaders.Load(), sk.aggChecks.Load(), sk.badProofs.Load(), sk.foreign.Load(), routed,
		kinds(&sk.sentMsgs, &sk.sentBytes), kinds(&sk.recvMsgs, &sk.recvBytes), st.Pushed, st.Served, st.RequestsSent,
		st.RequestsIgnored, st.RequestExpiries, st.ChunksReceived, st.DuplicateChunks, st.DuplicateChunkBytes,
		st.DuplicateHeaders, st.AnnouncesToComplete, st.Completed, st.Invalid, reasons(st.Rejects), reasons(st.Ignores), stop)
}

// TestSmallSGSukunCheck: SMSG_WOOF_ENGINE runs only as sukunrt, only in the WOOF arm's cell, and never with a knob that
// sets what only the binding has.
func TestSmallSGSukunCheck(t *testing.T) {
	for _, c := range []struct {
		env  map[string]string
		woof bool
		on   bool
		err  string
	}{
		{env: nil, woof: true},
		{env: nil, woof: false},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt"}, woof: true, on: true},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt"}, woof: false, err: "needs SMSG_SG_WOOF=1"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "kamil"}, woof: true, err: "bad SMSG_WOOF_ENGINE"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_SENDQ": "4"}, woof: true, err: "SMSG_SG_SENDQ"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_GOSSIP_PACE": "16"}, woof: true, err: "SMSG_SG_GOSSIP_PACE"},
		{env: map[string]string{"SMSG_SG_GOSSIP_PACE": "16"}, woof: true},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_KINDS": "aggregates", "SMSG_ORDER": "votes,aggregates"}, woof: true,
			err: "SMSG_ORDER naming aggregates"},
		{env: map[string]string{"SMSG_WOOF_ENGINE": "sukunrt", "SMSG_SG_KINDS": "aggregates", "SMSG_ORDER": "votes"}, woof: true, on: true},
		{env: map[string]string{"SMSG_SG_KINDS": "aggregates", "SMSG_ORDER": "aggregates"}, woof: true},
	} {
		on, err := smallSGSukunCheck(func(k string) string { return c.env[k] }, c.woof)
		switch {
		case c.err == "" && err != nil:
			t.Errorf("%v (woof %v): %v", c.env, c.woof, err)
		case c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)):
			t.Errorf("%v (woof %v): error %v, want one naming %q", c.env, c.woof, err, c.err)
		case on != c.on:
			t.Errorf("%v (woof %v): on %v, want %v", c.env, c.woof, on, c.on)
		}
	}
}

// TestSmallSGSukunConfig: the timings are EIP-8529's recommended 0/0 unless network 2's knobs set them, and every other
// setting is the package's DefaultConfig, but the slots, which are the cell's from its first.
func TestSmallSGSukunConfig(t *testing.T) {
	genesis := time.Unix(1000, 0)
	for _, times := range []smallSGWoofTimes{{}, {push: 250 * time.Millisecond, delay: 100 * time.Millisecond}} {
		c := smallSGSukunConfig(times, genesis, 4*time.Second)
		if c.PushPhase != times.push || c.RequestDelay != times.delay {
			t.Errorf("%+v: timings %v/%v", times, c.PushPhase, c.RequestDelay)
		}
		if !c.GenesisTime.Equal(genesis) || c.SlotDuration != 4*time.Second {
			t.Errorf("%+v: slots from %v of %v", times, c.GenesisTime, c.SlotDuration)
		}
		d := woof.DefaultConfig()
		c.PushPhase, c.RequestDelay, c.GenesisTime, c.SlotDuration = d.PushPhase, d.RequestDelay, d.GenesisTime, d.SlotDuration
		if fmt.Sprintf("%+v", c) != fmt.Sprintf("%+v", d) {
			t.Errorf("%+v: the rest %+v, want DefaultConfig's %+v", times, c, d)
		}
	}
	if (&smallSGSukun{}).label() != "EIP-8529 at its recommended values (sukunrt's go-waggle woof package)" {
		t.Errorf("the label at 0/0 is %q", (&smallSGSukun{}).label())
	}
}

// smallSGSukunResultsRec records an App's answers.
type smallSGSukunResultsRec struct {
	headers []woof.Result
	roots   []woof.Root
	aggs    []bool
}

func (r *smallSGSukunResultsRec) HeaderResult(_ woof.HeaderRequest, res woof.Result, root woof.Root) {
	r.headers, r.roots = append(r.headers, res), append(r.roots, root)
}

func (r *smallSGSukunResultsRec) AggregateResult(_ woof.AggregateRequest, valid bool) {
	r.aggs = append(r.aggs, valid)
}

func (r *smallSGSukunResultsRec) StopFetching(woof.AggregateID) {}

// TestSmallSGSukunApp: each aggregate is the cell's message, with one aggregator a message and the message's slot; its
// proof is the cut's chunks in order and its root the package's; the App accepts the aggregate's own header and proof,
// rejects others, ignores an id not of the cell, and writes an arrival once, at the first accepted aggregate.
func TestSmallSGSukunApp(t *testing.T) {
	chunk := func(b byte) []byte { return bytes.Repeat([]byte{b}, 100) }
	var cut [][]byte
	for j := range woof.TotalProofChunks {
		cut = append(cut, chunk(byte(j)))
	}
	chunks := [][][]byte{nil, cut, {chunk(7)}} // message 0 of another kind; 2 with one short chunk
	sk := newSmallSGSukun(chunks, 2, 2, smallSGWoofTimes{}, time.Second)
	if sk.proofs[0] != nil || len(sk.msgs) != 2 || sk.sameCut != 1 {
		t.Fatalf("aggregates %v, the package's cut equal to the cell's in %d", sk.msgs, sk.sameCut)
	}
	if id := sk.ids[1]; id.Slot != 0 || id.AggregatorIndex != 1 || sk.ids[2].Slot != 1 || sk.ids[2].AggregatorIndex != 2 {
		t.Errorf("ids %+v and %+v", id, sk.ids[2])
	}
	if !bytes.Equal(sk.proofs[1], bytes.Join(cut, nil)) || len(sk.headers[1]) != smallSGClaimLen {
		t.Errorf("message 1's proof or header")
	}
	if n := len(snappy.Encode(nil, sk.headers[1])); n < smallSGClaimLen || binary.BigEndian.Uint64(sk.headers[2]) != 2 {
		t.Errorf("headers: message 1's compresses to %d B, message 2's starts %d", n, binary.BigEndian.Uint64(sk.headers[2]))
	}
	if _, root := woof.ProofChunks(sk.proofs[1]); root != sk.roots[1] {
		t.Errorf("message 1's root")
	}
	rec := &smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 3), make([]atomic.Int64, 3)}}
	res := &smallSGSukunResultsRec{}
	app := &smallSGSukunApp{sk: sk, i: 1, rec: rec, res: res}
	if app.CheckID(sk.ids[1]) != woof.Accept || app.CheckID(woof.AggregateID{Slot: 9}) != woof.Ignore {
		t.Errorf("CheckID")
	}
	app.VerifyHeader(woof.HeaderRequest{ID: sk.ids[1], Header: sk.headers[1]})
	app.VerifyHeader(woof.HeaderRequest{ID: sk.ids[1], Header: sk.headers[2]})
	if len(res.headers) != 2 || res.headers[0] != woof.Accept || res.roots[0] != sk.roots[1] || res.headers[1] != woof.Reject ||
		sk.badHeaders.Load() != 1 {
		t.Errorf("header answers %v %v, bad %d", res.headers, res.roots, sk.badHeaders.Load())
	}
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[1], Header: sk.headers[1], Proof: sk.proofs[2]})
	if rec.arr[1][1].Load() != 0 || sk.badProofs.Load() != 1 {
		t.Errorf("a wrong proof arrived")
	}
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[1], Header: sk.headers[1], Proof: sk.proofs[1]})
	at := rec.arr[1][1].Load()
	app.VerifyAggregate(woof.AggregateRequest{ID: sk.ids[1], Header: sk.headers[1], Proof: sk.proofs[1]})
	if at == 0 || rec.arr[1][1].Load() != at || sk.delivered.Load() != 1 || fmt.Sprint(res.aggs) != "[false true true]" {
		t.Errorf("arrival %d then %d, delivered %d, answers %v", at, rec.arr[1][1].Load(), sk.delivered.Load(), res.aggs)
	}
}

// TestSmallSGSukunPairs: the pairs count every node but the publisher for each aggregate published through the slot,
// not skipped and admitted by the package, and split the undelivered by what the node had received: some chunk, a
// metadata message alone at least stallAfter before the count, one later, or nothing. Slot 1 has messages 0 to 2 and
// slot 2 message 3 (4 is of another kind); message 2's publish was refused.
func TestSmallSGSukunPairs(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{cut, cut, cut, cut, nil}, 4, 3, smallSGWoofTimes{}, time.Second)
	if w := sk.stallAfter(); w != 500*time.Millisecond+time.Duration(woof.MaxProofChunkSize)*16*time.Microsecond {
		t.Errorf("stallAfter at 0/0 %v", w)
	}
	if w := (&smallSGSukun{times: smallSGWoofTimes{push: 250 * time.Millisecond, delay: 100 * time.Millisecond}}).stallAfter(); w != 100*time.Millisecond+sk.stallAfter() {
		t.Errorf("stallAfter at 250/100 %v", w)
	}
	arr, first := make([][]atomic.Int64, 4), make([][]atomic.Int64, 4)
	for i := range 4 {
		arr[i], first[i] = make([]atomic.Int64, 5), make([]atomic.Int64, 5)
	}
	pub := []int{0, 1, 2, 3, 0}
	for _, k := range []int{0, 1, 3} {
		sk.admitted[k].Store(true)
	}
	now := int64(10 * time.Second)
	edge := now - int64(sk.stallAfter())
	arr[1][0].Store(1)               // message 0: node 1 delivered,
	first[2][0].Store(1)             // node 2 some chunks,
	sk.heardAt[3][0].Store(edge)     // node 3 heard stallAfter before the count
	arr[0][1].Store(1)               // message 1: node 0 delivered,
	sk.heardAt[2][1].Store(edge + 1) // node 2 heard later, node 3 nothing
	for i := range 4 {
		arr[i][2].Store(1) // refused: counted in no pair
	}
	all := func(int) bool { return true }
	want := smallSGSukunPairs{pairs: 6, delivered: 2, someChunks: 1, heardNoChunk: 1, heardRecent: 1, unheard: 1}
	if got := sk.pairs(4, 0, 3, all, pub, arr, first, now); got != want {
		t.Errorf("slot 1's pairs %+v, want %+v", got, want)
	}
	want = smallSGSukunPairs{pairs: 6, delivered: 1, someChunks: 1, heardNoChunk: 1, unheard: 3}
	if got := sk.pairs(4, 1, 3, func(k int) bool { return k != 1 }, pub, arr, first, now); got != want {
		t.Errorf("slot 2's pairs with message 1 unpublished %+v, want %+v", got, want)
	}
	if got := sk.pairs(4, 1, 3, all, pub, arr, first, now); got.pairs != 9 || got.unheard != 4 {
		t.Errorf("slot 2's pairs %+v, want 9 with 4 unheard", got)
	}
}

// TestSmallSGSukunTap: a node's messages count as the binding's reads and writes do: a received chunk message as its
// kind's bytes and the tracer's data, and its first chunk; a received metadata message as the tracer's control, and
// when the node heard of the aggregate; neither time moves once set; a sent chunk message as its kind's bytes queued
// and the tracer's data written, and the publisher's alone as its own sends; a sent metadata message in neither; a
// message about an id not of the cell in the tracer and the engine's own counts, not in a kind's. Node 1 publishes
// message 1, node 0 relays it, and node 2 had heard of it and had a chunk before.
func TestSmallSGSukunTap(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{nil, cut}, 3, 2, smallSGWoofTimes{}, time.Second)
	w := smallWorkload{kinds: []smallKind{{}, {}}, msgs: make([][][]byte, 2)}
	later := make([]atomic.Int32, 2)
	taps := make([]smallSGSukunTap, 3)
	for i := range taps {
		taps[i] = smallSGSukunTap{first: make([]atomic.Int64, 2), own: newSmallTracer(&w, make([]atomic.Int64, 2)),
			tracer: newRecordingTracer(), kind: []int{0, 1}, pub: []int{1, 1}, later: later}
	}
	taps[2].first[1].Store(5)
	sk.heardAt[2][1].Store(7)
	sk.message(0, false, sk.ids[1], woof.KindMetadata, 7, taps[0])
	sk.message(0, false, sk.ids[1], woof.KindHeaderChunk, 30, taps[0])
	sk.message(0, false, sk.ids[1], woof.KindChunk, 20, taps[0])
	sk.message(0, false, woof.AggregateID{Slot: 9}, woof.KindChunk, 11, taps[0])
	sk.message(1, true, sk.ids[1], woof.KindChunk, 20, taps[1])
	sk.message(1, true, sk.ids[1], woof.KindMetadata, 7, taps[1])
	sk.message(0, true, sk.ids[1], woof.KindChunk, 20, taps[0])
	sk.message(0, true, sk.ids[1], woof.KindChunk, 20, taps[0])
	sk.message(2, false, sk.ids[1], woof.KindMetadata, 7, taps[2])
	sk.message(2, false, sk.ids[1], woof.KindChunk, 20, taps[2])
	if sk.heardAt[0][1].Load() == 0 || taps[0].first[1].Load() == 0 || sk.heardAt[1][1].Load() != 0 || taps[1].first[1].Load() != 0 ||
		sk.heardAt[2][1].Load() != 7 || taps[2].first[1].Load() != 5 {
		t.Errorf("heard %d, %d and %d; first chunks %d, %d and %d; want set, 0 and 7; set, 0 and 5", sk.heardAt[0][1].Load(),
			sk.heardAt[1][1].Load(), sk.heardAt[2][1].Load(), taps[0].first[1].Load(), taps[1].first[1].Load(), taps[2].first[1].Load())
	}
	var rx, tx [3]int
	for i := range taps {
		_, _, rx[i], tx[i] = taps[i].tracer.Counts()
	}
	if rx != [3]int{61, 0, 20} || tx != [3]int{40, 20, 0} || taps[0].tracer.ControlSeen().BytesRecv != 7 ||
		taps[2].tracer.ControlSeen().BytesRecv != 7 || taps[1].tracer.ControlSeen().BytesSent != 0 {
		t.Errorf("tracers: data in %v, out %v; control in %d and %d, node 1's out %d", rx, tx, taps[0].tracer.ControlSeen().BytesRecv,
			taps[2].tracer.ControlSeen().BytesRecv, taps[1].tracer.ControlSeen().BytesSent)
	}
	if got := []int64{taps[0].own.rxKind[1].Load(), taps[0].own.txKind[1].Load(), taps[1].own.txKind[1].Load(), taps[0].own.rxKind[0].Load()}; fmt.Sprint(got) != "[50 40 20 0]" {
		t.Errorf("kinds' bytes: node 0 in %d, out %d; node 1 out %d; the other kind %d", got[0], got[1], got[2], got[3])
	}
	if later[1].Load() != 1 || sk.foreign.Load() != 1 || sk.recvMsgs[woof.KindChunk].Load() != 3 || sk.sentBytes[woof.KindChunk].Load() != 60 {
		t.Errorf("own sends %d, foreign %d, chunks received %d, chunk bytes sent %d", later[1].Load(), sk.foreign.Load(),
			sk.recvMsgs[woof.KindChunk].Load(), sk.sentBytes[woof.KindChunk].Load())
	}
}

// TestSmallSGSukunPublish: a publish the package takes marks its aggregate admitted; one it refuses (a header over
// EIP-8529's bound), or a message of another kind, doesn't. The node is never started: Publish only posts to its
// inbox, and New keeps the topic without using it, so none is made.
func TestSmallSGSukunPublish(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{nil, cut, cut}, 1, 3, smallSGWoofTimes{}, time.Second)
	sk.nodes[0] = woof.New(nil, smallSGSukunConfig(sk.times, time.Unix(1000, 0), time.Second), &smallSGSukunApp{sk: sk})
	sk.headers[2] = make([]byte, woof.MaxSignedAggregateHeaderSize+1)
	if err := sk.publish(1, 0); err != nil || !sk.admitted[1].Load() {
		t.Errorf("message 1: %v, admitted %v", err, sk.admitted[1].Load())
	}
	for _, k := range []int{0, 2} {
		if err := sk.publish(k, 0); err == nil || sk.admitted[k].Load() {
			t.Errorf("message %d: %v, admitted %v; want an error and not admitted", k, err, sk.admitted[k].Load())
		}
	}
}

// TestSmallSGSukunWaggleMode: the engine's go-waggle (smallSGWaggle(true)) is in go-waggle's default mode. A node made
// by it and one made as the package's own tests make theirs (gw.NewWaggle()) each get the other's message, over two
// libp2p hosts on loopback. With the outbound mode on the engine's node, both would write on the stream the engine's
// node opened, and neither message would arrive.
func TestSmallSGSukunWaggleMode(t *testing.T) {
	node := func(w *gw.Waggle) (host.Host, *gw.Topic) {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = h.Close() })
		stop, err := wlibp2p.ConfigureHost(w, h)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stop)
		tp, err := w.NewTopic("mode", woof.SendQueueSize, nil)
		if err != nil {
			t.Fatal(err)
		}
		tp.Subscribe()
		t.Cleanup(tp.Close)
		return h, tp
	}
	ha, ta := node(smallSGWaggle(true))
	hb, tb := node(gw.NewWaggle())
	if err := ha.Connect(context.Background(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); len(ta.PeersWithCapacity()) == 0 || len(tb.PeersWithCapacity()) == 0; {
		if time.Now().After(end) {
			t.Fatalf("no link after 10s: the engine's node has %d peers, the default node %d",
				len(ta.PeersWithCapacity()), len(tb.PeersWithCapacity()))
		}
		time.Sleep(10 * time.Millisecond)
	}
	got := func(tp *gw.Topic, from peer.ID, want string) {
		ch := make(chan *pb.ObjectPieces, 1)
		go func() {
			p, m := tp.ReceiveMessage()
			if p == from {
				ch <- m
			}
		}()
		select {
		case m := <-ch:
			if string(m.GetPieces()) != want {
				t.Errorf("got %q, want %q", m.GetPieces(), want)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("no message %q from %s within 5s", want, from)
		}
	}
	ta.SendMessage(hb.ID(), &pb.ObjectPieces{ObjectID: []byte{1}, Pieces: []byte("from the engine's node")})
	tb.SendMessage(ha.ID(), &pb.ObjectPieces{ObjectID: []byte{2}, Pieces: []byte("from the default node")})
	got(tb, ha.ID(), "from the engine's node")
	got(ta, hb.ID(), "from the default node")
}

// smallSukunOwnSends prints an engine kind's publishers' sends of their own aggregates, in place of smallKindOwnSends:
// the package's hook doesn't tell a push from an answer, so there is no push at the release to read, only every chunk
// message a publisher sent of its own aggregate (smallSGSukunTap's later).
func smallSukunOwnSends(t *testing.T, rec *smallRecords, kFirst, kLast int, name string) {
	t.Helper()
	msgs, sent, lo, hi := 0, 0, -1, 0
	for k := kFirst; k < kLast; k++ {
		if rec.skipped[k].Load() {
			continue
		}
		msgs++
		c := int(rec.later[k].Load())
		sent += c
		if lo < 0 || c < lo {
			lo = c
		}
		hi = max(hi, c)
	}
	t.Logf("        kind %s, own sends: on sukunrt's woof package (SMSG_WOOF_ENGINE), whose hook doesn't tell a push from an answer: "+
		"%d messages, chunk messages their publishers sent of them %d (%.2f a message, min %d, max %d)",
		name, msgs, sent, float64(sent)/float64(max(msgs, 1)), max(lo, 0), hi)
}

// sukunLine is the slot line under sukunrt's woof package: the links found up at setup, the publishes, the (node,
// aggregate) pairs of the aggregates published through slot s, and the nodes' counts.
func (sg *smallSG) sukunLine(s int) string {
	up, links := 0, 0
	for p := range sg.links {
		up, links = up+sg.linksUp[p], links+sg.links[p]
	}
	published := func(k int) bool { return sg.rec.pub[k].Load() != 0 && !sg.rec.skipped[k].Load() }
	p := sg.sk.pairs(sg.n, s, sg.w.perSlot, published, sg.w.pub, sg.rec.arr, sg.first, time.Now().UnixNano())
	return sg.sk.line(s, links, up, sg.published.Load(), sg.refused.Load(), sg.routerPath.Load(), p, sg.sk.stats())
}
