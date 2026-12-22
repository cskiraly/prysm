package segmentintegrationtest

// The rows network live on SEACAST's path (protocol-v2.md
// §1.1's row type and §6.2's RowDAS row): one row group (block_root, row) per row, N = 128 cells,
// K = 64, the row's family its subnet (EIP-8371's get_row_subnet over the node id, the rows mapped
// to subnets per block), rows pull-only under ALL_JOINED with START_DELAY, SERVE_LIMIT 64. Every
// node but the source and the samplers joins its subnet's topic (DERIVED, FORWARD on the row type;
// the source and the samplers DECLARED, NONE, as the toy's), and keeps one cell store per block
// shared by both types: the canonical cell once under (column, row), filed from either form and
// answered under either root as that axis's form. The row form of a cell is the cell with the row
// prefix (group the row root, index the column) and its stub proof over that prefix, a fidelity
// point: the real KZG cell proof is one proof for both axes, the stub's binding to the prefix is
// the harness's. The forms are the same at every node, so the block carries them once.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/encoder"
	"github.com/OffchainLabs/prysm/v7/config/params"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/ethereum/go-ethereum/p2p/enode"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// dasRowRoot is row r's group root in a block (beside dasColumnRoot).
func dasRowRoot(blockRoot [32]byte, r int) [32]byte {
	var b [7 + 32 + 4]byte
	copy(b[:7], "das-row")
	copy(b[7:39], blockRoot[:])
	binary.LittleEndian.PutUint32(b[39:], uint32(r)) // lint:ignore uintcast -- a row index below 2^31.
	return sha256.Sum256(b[:])
}

// dasRowTopic is row subnet s's topic.
func dasRowTopic(s int) string { return fmt.Sprintf("%s/row/%d", segmentTopic(), s) }

// dasRowMap maps a block's rows to subnets as the toy's sim.py does (d11): a permutation of the
// subnets when the rows are at most the subnets, the cyclic assignment otherwise; drawn from a
// generator of its own per block (the same rule as the toy's, not the same draw).
func dasRowMap(seed uint64, block, rows, subnets int) []int {
	out := make([]int, rows)
	if rows <= subnets {
		rng := rand.New(rand.NewPCG(seed^0x0DA5_0000_0000_0A5E, uint64(block))) // lint:ignore uintcast -- a block number.
		copy(out, rng.Perm(subnets)[:rows])
		return out
	}
	for r := range out {
		out[r] = r % subnets
	}
	return out
}

// dasBuildRows adds block b's rows: the rows' map to subnets and roots, the row form of every
// cell, and both forms' ids under the cells' message-id function (the structured prefix and
// Prysm's digest over the decompressed data and the topic). Called after dasBuild when the rows
// run live.
func dasBuildRows(t *testing.T, b *dasBlock, cfg *dasConfig, seed uint64) {
	t.Helper()
	b.rowMap = dasRowMap(seed, b.index, cfg.rows, cfg.rowSubnets)
	b.rowRoots = make([][32]byte, cfg.rows)
	for r := range cfg.rows {
		b.rowRoots[r] = dasRowRoot(b.blockRoot, r)
	}
	idOf := msgIDFn(make([]byte, 32)) // the cells' id function (structuredIDOpts: the zero genesis root)
	enc := encoder.SszNetworkEncoder{}
	b.rowWire = make([][][]byte, dasColumns)
	b.rowIDs = make([][]string, dasColumns)
	b.colIDs = make([][]string, dasColumns)
	for c := range dasColumns {
		b.rowWire[c] = make([][]byte, cfg.rows)
		b.rowIDs[c] = make([]string, cfg.rows)
		b.colIDs[c] = make([]string, cfg.rows)
		ct := dasTopic(c)
		for r := range cfg.rows {
			cell := b.cells[c][r]
			k := segKey{slot: uint64(b.slot), blockRoot: b.blockRoot, group: b.rowRoots[r], index: uint32(c)} // lint:ignore uintcast -- a column below 128.
			prefix := k.encode()
			seg := append(append(append([]byte(nil), prefix...), cell...), dasStubProof(prefix, cell)...)
			var buf bytes.Buffer
			_, err := enc.EncodeGossip(&buf, &ethpb.ExecutionPayloadSegment{Segment: seg})
			require.NoError(t, err)
			w := bytes.Clone(buf.Bytes())
			b.rowWire[c][r] = w
			rt := dasRowTopic(b.rowMap[r])
			b.rowIDs[c][r] = idOf(&pubsubpb.Message{Data: w, Topic: &rt})
			b.colIDs[c][r] = idOf(&pubsubpb.Message{Data: b.wire[c][r], Topic: &ct})
		}
	}
}

// dasVerifyRow is the stub verifier for a row subnet's topic: the message must be the row form of
// a cell of one of the block's rows mapped to this subnet, with a column index below 128 and its
// stub proof over the row prefix (dasVerify's rule on the other axis).
func (d *dasState) dasVerifyRow(data []byte, subnet int) bool {
	k, ok := segmentPrefixFromGossip(data)
	if !ok || k.index >= dasColumns || !dasSlotOK(k) {
		return false
	}
	d.mu.Lock()
	r, known := d.rootRow[string(k.group[:])]
	s := -1
	if known && r < len(d.rowMap) {
		s = d.rowMap[r]
	}
	d.mu.Unlock()
	if !known || s != subnet {
		return false
	}
	decoded, err := encoder.DecodeSnappy(data, params.BeaconConfig().MaxPayloadSize)
	if err != nil || len(decoded) != sszBytesFieldOffset+segIDPrefixLen+d.cfg.cellBytes+dasProofBytes {
		return false
	}
	seg := decoded[sszBytesFieldOffset:]
	prefix, cell, proof := seg[:segIDPrefixLen], seg[segIDPrefixLen:segIDPrefixLen+d.cfg.cellBytes], seg[segIDPrefixLen+d.cfg.cellBytes:]
	return bytes.Equal(proof, dasStubProof(prefix, cell))
}

// cellOf is the canonical (column, row) of a root and index on either axis, from the block's roots.
func (d *dasState) cellOf(root string, index uint32) (c, r int, isRow, ok bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if c, isCol := d.rootCol[root]; isCol {
		return c, int(index), false, int(index) < d.cfg.rows // lint:ignore uintcast -- a row below 2^31.
	}
	if r, known := d.rootRow[root]; known {
		return int(index), r, true, int(index) < dasColumns // lint:ignore uintcast -- a column below 2^31.
	}
	return 0, 0, false, false
}

// dasStore is what the path and the harness ask of a node's store: the path's CellStore, the
// harness's reset per block and count.
type dasStore interface {
	pubsub.CellStore
	Reset()
	Len() int
}

// dasCellStore is a node's cell store for a block under both axes:
// the canonical cell once under (column, row), filed from either form (the root names the axis,
// the index the other coordinate), and answered under either root as that axis's form from the
// block, which carries both. Put and Get run on the router goroutine; the watcher's feed (d9)
// carries each new canonical cell to the node's custody watcher, which the column subscriptions
// alone would miss for a cell that arrived as a row answer.
type dasCellStore struct {
	mu   sync.Mutex
	d    *dasState
	idx  int
	held map[[2]int]struct{}
	// prov is how the store first got a cell, where not from the network (known answer 7b's
	// provenance): rebuilt here by the decode, or
	// published here (the proposer's publication, the proxy's reconstruction).
	prov map[[2]int]uint8
	feed chan dasFeedCell
	// perRow counts the canonical cells per row; rowDone, when set, hears each row of the node's
	// subnet reaching every column (the stop-pull gate's completion per group).
	perRow  map[int]int
	rowDone func(root string)
}

func newDasCellStore(d *dasState, idx int) *dasCellStore {
	return &dasCellStore{d: d, idx: idx, held: map[[2]int]struct{}{}, prov: map[[2]int]uint8{}, perRow: map[int]int{}}
}

// A cell's provenance in the store: accepted from a peer, rebuilt by the node's decode (part 4's
// machine: a message the decoder built, from nobody), or published by the node itself (its
// ReceivedFrom is its own id: the proposer's publication, the proxy's reconstruction).
const (
	dasFromNetwork uint8 = iota
	dasRebuiltHere
	dasPublishedHere
)

// provenance classifies the message a cell was first filed from. peerIdx is written once at join,
// before any publication. Router goroutine, from Put.
func (s *dasCellStore) provenance(msg *pubsub.Message) uint8 {
	switch {
	case msg == nil:
		return dasPublishedHere
	case msg.ReceivedFrom == "":
		return dasRebuiltHere
	}
	if j, ok := s.d.peerIdx[msg.ReceivedFrom]; ok && j == s.idx {
		return dasPublishedHere
	}
	return dasFromNetwork
}

func (s *dasCellStore) Put(root string, index uint32, msg *pubsub.Message) {
	c, r, _, ok := s.d.cellOf(root, index)
	if !ok {
		return
	}
	s.mu.Lock()
	_, had := s.held[[2]int{c, r}]
	rowComplete := false
	if !had {
		s.held[[2]int{c, r}] = struct{}{}
		if p := s.provenance(msg); p != dasFromNetwork {
			s.prov[[2]int{c, r}] = p
		}
		s.perRow[r]++
		rowComplete = s.perRow[r] == dasColumns
	}
	feed, rowDone := s.feed, s.rowDone
	s.mu.Unlock()
	if had {
		return
	}
	if rowComplete && rowDone != nil {
		s.d.mu.Lock()
		b, sub := s.d.block, s.d.rowSubnet[s.idx]
		own := b != nil && r < len(b.rowMap) && b.rowMap[r] == sub
		s.d.mu.Unlock()
		if own {
			rowDone(string(b.rowRoots[r][:]))
		}
	}
	if feed == nil {
		return
	}
	select {
	case feed <- dasFeedCell{c: c, r: r, own: msg != nil && msg.Local}:
	default:
		s.d.feedDropped.Add(1) // the watcher's feed full: the cell stays in the store, the watcher's count misses it (reported)
	}
}

func (s *dasCellStore) Get(root string, index uint32) (*pubsub.Message, bool) {
	c, r, isRow, ok := s.d.cellOf(root, index)
	if !ok {
		return nil, false
	}
	s.mu.Lock()
	_, held := s.held[[2]int{c, r}]
	s.mu.Unlock()
	if !held {
		return nil, false
	}
	s.d.mu.Lock()
	b := s.d.block
	s.d.mu.Unlock()
	if b == nil {
		return nil, false
	}
	var data []byte
	var topic string
	if isRow {
		if b.rowWire == nil {
			return nil, false
		}
		data, topic = b.rowWire[c][r], dasRowTopic(b.rowMap[r])
	} else {
		data, topic = b.wire[c][r], dasTopic(c)
	}
	return &pubsub.Message{Message: &pubsubpb.Message{Data: data, Topic: &topic}}, true
}

// setFeed installs (or removes, with nil) the watcher's feed of new canonical cells.
func (s *dasCellStore) setFeed(ch chan dasFeedCell) {
	s.mu.Lock()
	s.feed = ch
	s.mu.Unlock()
}

func (s *dasCellStore) Reset() {
	s.mu.Lock()
	// The provenance goes with the block too: a cell of the next block's is first got
	// afresh.
	s.held, s.perRow, s.prov = map[[2]int]struct{}{}, map[int]int{}, map[[2]int]uint8{}
	s.mu.Unlock()
}

func (s *dasCellStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.held)
}

// missingInRow is the columns of row r the store lacks.
func (s *dasCellStore) missingInRow(r int) []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []int
	for c := range dasColumns {
		if _, held := s.held[[2]int{c, r}]; !held {
			out = append(out, c)
		}
	}
	return out
}

// cellsInRows is the canonical cells held in the rows given.
func (s *dasCellStore) cellsInRows(rows map[int]bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for k := range s.held {
		if rows[k[1]] {
			n++
		}
	}
	return n
}

// dasRowType is the row object type on a node: §1.1's row column of the table under §6.2's RowDAS
// row, with the node's store.
type dasRowType struct {
	d     *dasState
	store dasStore
	idx   int // the node it serves: its duties (part 4) are its own
}

func (*dasRowType) Name() string { return "rows" }

func (r *dasRowType) Params() pubsub.TypeParams {
	cfg := r.d.cfg
	p := pubsub.TypeParams{Eager: false, AnnounceExtra: pubsub.AnnounceAllJoined, ServeLimit: cfg.rowServeLimit, StartDelay: cfg.rowDelay, ProjectFanIn: 1}
	if !cfg.machine {
		return p
	}
	// Part 4's duties (§4.6, [D4]; the toy's node.py:127 and :1172–1183): a supernode or a row
	// reconstructor decodes its own subnet's row at K; a supernode keeps every other row (a local
	// interest) and decodes one still short at the second phase; a member of the row's subnet at the
	// third; each phase with a jitter drawn per (node, row).
	i := r.idx
	mine := func(root string) bool { s, ok := r.subnetOf(root); return ok && s == r.d.rowSubnet[i] }
	super := r.d.super[i]
	recon := r.d.recon != nil && r.d.recon[i]
	liar := os.Getenv("SEGMENT_DAS_FAULT") == "claim" && r.d.faulty[i]
	p.DecodeAtK = func(root string) bool { return (super || recon) && mine(root) }
	p.DecodeLater = func(root string) (time.Duration, bool) {
		jitter := time.Duration(0)
		if cfg.phaseJitter > 0 {
			jitter = time.Duration(geoMix(r.d.seed^uint64(i)<<20^uint64(len(root))^uint64(root[0])<<8^uint64(root[1])) % uint64(cfg.phaseJitter)) // lint:ignore uintcast -- a node index and root bytes.
		}
		switch {
		case super && !mine(root):
			return cfg.phase2 + jitter, true
		case mine(root) && !liar:
			return cfg.phase3 + jitter, true // a liar keeps no third-phase duty (the toy's node.py:1177)
		}
		return 0, false
	}
	p.WantsFamily = mine
	p.KeepsAll = func(root string) bool { return super }
	p.DeferWindow = cfg.deferWindow
	p.RepairSample, p.SampleWait, p.RepairReask = cfg.repairSample, cfg.sampleWait, cfg.repairReask
	return p
}

// boolCount is the true entries of m other than key skip (the proposer).
func boolCount(m map[int]bool, skip int) int {
	if m[skip] {
		return 1
	}
	return 0
}

// subnetOf is the row subnet a row root maps to in the current block.
func (r *dasRowType) subnetOf(root string) (int, bool) {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	row, ok := r.d.rootRow[root]
	if !ok || row >= len(r.d.rowMap) {
		return 0, false
	}
	return r.d.rowMap[row], true
}

// Decode is the row's level 2 under part 4's machine, a stub: from 64 held cells of a row, the
// others as the block holds them (the real scheme's Reed–Solomon over the row: a fidelity point),
// priced as the verification of the rebuilt cells on the node's shared verifier workers where
// verification is priced (SEGMENT_DAS_VERIFY_US), the stand-in for the decode's cost.
func (r *dasRowType) Decode(root string, held []uint32) func() (map[uint32]*pubsub.Message, bool) {
	// The block is taken here, on the router's goroutine, as the group's own: a later block's
	// arrival while the work runs does not change what it rebuilds.
	r.d.mu.Lock()
	row, ok := r.d.rootRow[root]
	b := r.d.block
	r.d.mu.Unlock()
	return func() (map[uint32]*pubsub.Message, bool) { return r.decode(b, row, ok, held) }
}

func (r *dasRowType) decode(b *dasBlock, row int, ok bool, held []uint32) (map[uint32]*pubsub.Message, bool) {
	if !ok || b == nil || b.rowWire == nil || len(held) < 64 {
		return nil, false
	}
	have := make(map[uint32]bool, len(held))
	for _, c := range held {
		have[c] = true
	}
	topic := dasRowTopic(b.rowMap[row])
	out := map[uint32]*pubsub.Message{}
	for c := range dasColumns {
		if !have[uint32(c)] { // lint:ignore uintcast -- a column below 128.
			tp := topic
			out[uint32(c)] = &pubsub.Message{Message: &pubsubpb.Message{Data: b.rowWire[c][row], Topic: &tp}} // lint:ignore uintcast -- a column below 128.
		}
	}
	if r.d.verifiers != nil && r.d.verifiers[r.idx] != nil && len(out) > 0 {
		r.d.verifiers[r.idx].verify(len(out))
	}
	r.d.decodes.Add(1)
	r.d.decodesBy[r.decodeRole(b, row)].Add(1)
	return out, true
}

// decodeRole is the decoding node's role in row (the duties of Params, read apart from them):
// 0 a supernode (any row), 1 a reconstructor of its own row, 2 a member of the row's subnet with a
// third phase (not a liar), 3 none of these: a decode no duty authorises.
func (r *dasRowType) decodeRole(b *dasBlock, row int) int {
	i := r.idx
	own := row < len(b.rowMap) && i < len(r.d.rowSubnet) && b.rowMap[row] == r.d.rowSubnet[i]
	liar := os.Getenv("SEGMENT_DAS_FAULT") == "claim" && r.d.faulty[i]
	switch {
	case r.d.super[i]:
		return 0
	case own && r.d.recon != nil && r.d.recon[i]:
		return 1
	case own && !liar:
		return 2
	}
	return 3
}

// machineLine is part 4's counters summed over the nodes (atomics: read outside the bubble), with
// the proxy's reconstruction beside them, which must submit nothing under the machine.
func (d *dasState) machineLine() string {
	var c struct{ done, late, failed, stale, rebuilt, pushes, offers, completed, armed, cancelled, claims, probes, answered, broken, none, penalties, verified, memberFailed, crossWaits, declined, rgroups, rnotype, rnoint, rnotshort, hrefused, hserved, sasked, srep, snot, snothing int64 }
	// The counters as the horizon snapshot read them, in the bubble; live after the run only where
	// no horizon was taken (labelled).
	at, decodes, recon := "live", d.decodes.Load(), d.reconCells.Load()
	var by [4]int64
	for k := range by {
		by[k] = d.decodesBy[k].Load()
	}
	tot := d.machAt
	if tot != nil {
		at, decodes, recon, by = strconv.FormatInt(d.horizonAt.Milliseconds(), 10)+"ms", d.machAtDecodes, d.machAtRecon, d.machAtBy
	} else {
		tot = d.seacastTotal()
	}
	{
		s := tot
		c.done += s.DecodesDone.Load()
		c.late += s.LateDecodes.Load()
		c.failed += s.DecodesFailed.Load()
		c.stale += s.DecodesStale.Load()
		c.rebuilt += s.CellsRebuilt.Load()
		c.pushes += s.RepairPushes.Load()
		c.offers += s.RepairOffers.Load()
		c.completed += s.GroupsCompleted.Load()
		c.armed += s.DutiesArmed.Load()
		c.cancelled += s.DutiesCancelled.Load()
		c.claims += s.ClaimsNoted.Load()
		c.probes += s.ProbesAsked.Load()
		c.answered += s.ProbesAnswered.Load()
		c.broken += s.ProbesBroken.Load()
		c.none += s.ProbesNone.Load()
		c.penalties += s.Penalties.Load()
		c.verified += s.ClaimsVerified.Load()
		c.memberFailed += s.MemberCheckFailed.Load()
		c.crossWaits += s.CrossWaits.Load()
		c.declined += s.StopPullDeclined.Load()
		c.rgroups += s.RepairGroups.Load()
		c.rnotype += s.RepairNoType.Load()
		c.rnoint += s.RepairNoInterest.Load()
		c.rnotshort += s.RepairNotShort.Load()
		c.hrefused += s.HoardRefused.Load()
		c.hserved += s.HoardServed.Load()
		c.sasked += s.SampleAsked.Load()
		c.srep += s.SampleRepaired.Load()
		c.snot += s.SampleNotRepaired.Load()
		c.snothing += s.SampleNothing.Load()
	}
	// The faults' counters print in every machine cell, an honest one's wanted at 0 (an absent
	// line would prove nothing).
	fname, fnodes := "none", 0
	if f := os.Getenv("SEGMENT_DAS_FAULT"); f != "" {
		fname, fnodes = f, len(d.faulty)-boolCount(d.faulty, 0)
	}
	faults := fmt.Sprintf("the faults (%s on %d nodes): hoarders refused %d asks for rebuilt cells and served %d probes (want 0 and 0 without faults); ", fname, fnodes, c.hrefused, c.hserved)
	if len(d.cfg.repairSample) > 0 {
		faults += fmt.Sprintf("the repair sample: verdicts asked %d, repaired %d, not repaired %d, nothing to sample %d; ", c.sasked, c.srep, c.snot, c.snothing)
	}
	return fmt.Sprintf("decode machine@%s: ", at) + faults + fmt.Sprintf("decode machine's repair filters: groups reached %d, without a type %d; candidates without interest %d, not short %d; the writers' dispatch at the horizon: cancelled %d, projected %d", c.rgroups, c.rnotype, c.rnoint, c.rnotshort, d.machQueue[0], d.machQueue[1]) +
		"; " + fmt.Sprintf("decode machine (part 4, SEGMENT_SEACAST_DECODE): groups completed %d, duties armed %d cancelled %d, late decodes %d; decodes done %d failed %d stale %d (stub decodes %d), cells rebuilt %d, repair pushes %d offers %d; stub decodes by role: supernodes %d, reconstructors of their row %d, members at the third phase %d, unauthorised %d (want 0); claims noted %d, probes asked %d answered %d broken %d none possible %d, penalties %d, verified claims ending a duty %d, member checks failed %d, cross-axis waits %d; asks declined by stop_pull %d; the proxy's reconstruction submitted %d cells (want 0); asks dropped from the writers at completion %d, probes cancelled with their connection %d, offers of expired groups left out %d",
		c.completed, c.armed, c.cancelled, c.late, c.done, c.failed, c.stale, decodes, c.rebuilt, c.pushes, c.offers, by[0], by[1], by[2], by[3],
		c.claims, c.probes, c.answered, c.broken, c.none, c.penalties, c.verified, c.memberFailed, c.crossWaits, c.declined, recon,
		tot.StopPullDiscards.Load(), tot.ProbesCancelled.Load(), tot.ExpiredOffersSkipped.Load())
}

// ka7bLine is known answer 7b at the horizon in either arm (the machine's, the proxy's: one
// instrument): the custody (node, column) pairs whole in
// the store per cohort, honest and faulty nodes apart, the proposer and the samplers excluded; and
// the withheld custody cells held, by how the store first got each. Want every honest pair whole;
// under the machine nothing published here but by the proposer (the proxy submits nothing), under
// the proxy nothing rebuilt here.
func (d *dasState) ka7bLine() string {
	at := "-"
	if d.storeAtHorizon != nil {
		at = strconv.FormatInt(d.horizonAt.Milliseconds(), 10)
	}
	arm := "proxy"
	if d.cfg.machine {
		arm = "machine"
	}
	p, w := d.ka7bPairs, d.ka7bWithheld
	return fmt.Sprintf("known answer 7b@%sms (%s arm): custody (node, column) pairs whole in the store, the proposer excluded: honest ordinary %d of %d, reconstructors %d of %d, supernodes %d of %d (want every one); faulty ordinary %d of %d, reconstructors %d of %d, supernodes %d of %d; withheld custody cells held: honest %d of %d (from the network %d, rebuilt here %d, published here %d), faulty %d of %d (from the network %d, rebuilt here %d, published here %d)",
		at, arm,
		p[0][0][0], p[0][0][1], p[0][1][0], p[0][1][1], p[0][2][0], p[0][2][1],
		p[1][0][0], p[1][0][1], p[1][1][0], p[1][1][1], p[1][2][0], p[1][2][1],
		w[0][0]+w[0][1]+w[0][2], w[0][3], w[0][0], w[0][1], w[0][2],
		w[1][0]+w[1][1]+w[1][2], w[1][3], w[1][0], w[1][1], w[1][2])
}

func (r *dasRowType) Topics() []string {
	out := make([]string, r.d.cfg.rowSubnets)
	for s := range out {
		out[s] = dasRowTopic(s)
	}
	return out
}

func (*dasRowType) HeaderKnown(string) bool { return true }
func (*dasRowType) IndexCount(string) int   { return dasColumns }
func (*dasRowType) Threshold(string) int    { return dasColumns / 2 }
func (r *dasRowType) Store() pubsub.CellStore {
	return r.store
}

// ChunkSlot is the slot a row cell's copy names, from its structured id (pubsub.ChunkSlotter).
func (*dasRowType) ChunkSlot(mid string) (uint64, bool) {
	k, ok := segIDKey(mid)
	return k.slot, ok
}

func (r *dasRowType) SlotOf(root string) (uint64, bool) {
	r.d.mu.Lock()
	s, ok := r.d.rootSlot[root]
	r.d.mu.Unlock()
	return s, ok
}

// TopicOf places a row root on its subnet's topic (the block's map).
func (r *dasRowType) TopicOf(root string) (string, bool) {
	r.d.mu.Lock()
	row, ok := r.d.rootRow[root]
	s := -1
	if ok && row < len(r.d.rowMap) {
		s = r.d.rowMap[row]
	}
	r.d.mu.Unlock()
	if s < 0 {
		return "", false
	}
	return dasRowTopic(s), true
}

// DerivedInterest is the row's rule (§1.1's table): all of the row if it is the node's row subnet
// (EIP-8371's get_row_subnet over the node id), else none.
func (r *dasRowType) DerivedInterest(root string, id pubsub.NodeID, _ pubsub.Join) ([]uint32, bool) {
	r.d.mu.Lock()
	row, ok := r.d.rootRow[root]
	s := -1
	if ok && row < len(r.d.rowMap) {
		s = r.d.rowMap[row]
	}
	r.d.mu.Unlock()
	if s < 0 {
		return nil, false
	}
	return nil, dasRowSubnet(enode.ID(id), r.d.cfg.rowSubnets) == s
}

// Cross is the cell's column pair: index c of row r is index r of column c, with the column
// form's id (the block carries both forms' ids).
func (r *dasRowType) Cross(root string, index uint32) (pubsub.GroupIndex, string, bool) {
	r.d.mu.Lock()
	row, ok := r.d.rootRow[root]
	b := r.d.block
	r.d.mu.Unlock()
	c := int(index) // lint:ignore uintcast -- a column below 2^31.
	if !ok || b == nil || b.colIDs == nil || c >= dasColumns || row >= len(b.colIDs[c]) {
		return pubsub.GroupIndex{}, "", false
	}
	return pubsub.GroupIndex{Root: string(b.roots[c][:]), Index: uint32(row)}, b.colIDs[c][row], true // lint:ignore uintcast -- a row below 2^31.
}

// Family is the row's subnet (§1.1's table).
func (r *dasRowType) Family(root string) string {
	topic, ok := r.TopicOf(root)
	if !ok {
		return ""
	}
	return topic[len(segmentTopic())+len("/row/"):]
}

// crossOfColumn is the column type's Cross with the rows live: index r of column c is index c of
// row r, with the row form's id.
func (d *dasState) crossOfColumn(root string, index uint32) (pubsub.GroupIndex, string, bool) {
	d.mu.Lock()
	c, ok := d.rootCol[root]
	b := d.block
	d.mu.Unlock()
	r := int(index) // lint:ignore uintcast -- a row below 2^31.
	if !ok || b == nil || b.rowIDs == nil || r >= d.cfg.rows {
		return pubsub.GroupIndex{}, "", false
	}
	return pubsub.GroupIndex{Root: string(b.rowRoots[r][:]), Index: uint32(c)}, b.rowIDs[c][r], true // lint:ignore uintcast -- a column below 128.
}

// rowsLive says whether the row type runs on the path (rows on, the path on, not the floors-only
// control).
func (c *dasConfig) rowsLive() bool { return c.rowSubnets > 0 && c.seacast && !c.rowsFloorsOnly }

// dasFeedCell is one canonical cell the store feeds the custody watcher: its coordinates, and
// whether it was the node's own publication.
type dasFeedCell struct {
	c, r int
	own  bool
}

// snapshotRows reads, at the horizon, the columns complete per node, the store's canonical cells
// and the cells of the node's own rows (none of the three under d.mu for long; the stores under
// their own locks). Driver goroutine, from takeHorizon.
func (d *dasState) snapshotRows() (colsAt []map[int]bool, storeAt, rowCellsAt []int) {
	if d.cfg.rowSubnets == 0 && d.cfg.withhold == 0 {
		return nil, nil, nil
	}
	colsAt = make([]map[int]bool, d.n)
	d.mu.Lock()
	for i := range d.n {
		if i < len(d.colAt) && d.colAt[i] != nil {
			m := make(map[int]bool, len(d.colAt[i]))
			for c := range d.colAt[i] {
				m[c] = true
			}
			colsAt[i] = m
		}
	}
	rowMap := d.rowMap
	d.mu.Unlock()
	if !d.cfg.rowsLive() {
		return colsAt, nil, nil
	}
	storeAt, rowCellsAt = make([]int, d.n), make([]int, d.n)
	var reach [3]int // the missing cells of own rows by reach: a connected custodian other than the source, the source alone, none
	for i := range d.n {
		if i >= len(d.stores) {
			continue
		}
		st, ok := d.stores[i].(*dasCellStore)
		if !ok {
			continue
		}
		storeAt[i] = st.Len()
		if i > 0 && !d.sampler[i] && d.cfg.withhold > 0 {
			// Known answer 7b's counts, in both arms (the machine's and the proxy's, one
			// instrument): per fault (honest, faulty) and
			// cohort, the custody (node, column) pairs whole in the store at the horizon, withheld
			// columns included; and the withheld custody cells held, by provenance.
			k := 0 // ordinary
			switch {
			case d.super[i]:
				k = 2
			case d.recon != nil && d.recon[i]:
				k = 1
			}
			f := 0
			if d.faulty[i] {
				f = 1
			}
			st.mu.Lock()
			for _, c := range d.custody[i] {
				whole := true
				for r := range d.cfg.rows {
					_, h := st.held[[2]int{c, r}]
					whole = whole && h
					if c >= dasColumns-d.cfg.withhold {
						d.ka7bWithheld[f][3]++
						if h {
							d.ka7bWithheld[f][st.prov[[2]int{c, r}]]++
						}
					}
				}
				d.ka7bPairs[f][k][1]++
				if whole {
					d.ka7bPairs[f][k][0]++
				}
			}
			st.mu.Unlock()
		}
		if d.rowSubnet[i] < 0 || d.sampler[i] {
			continue
		}
		rows := map[int]bool{}
		for r, s := range rowMap {
			if s == d.rowSubnet[i] {
				rows[r] = true
			}
		}
		rowCellsAt[i] = st.cellsInRows(rows)
		// The missing cells' reach (a diagnostic, as the samplers' is): whether the member has a
		// connected custodian of the column, the source apart (it announces no row).
		for r := range rows {
			for _, c := range st.missingInRow(r) {
				kind := 2
				for _, j := range d.linksOf(i) {
					if j == 0 {
						if kind == 2 {
							kind = 1
						}
						continue
					}
					if _, isCust := slices.BinarySearch(d.custody[j], c); isCust {
						kind = 0
						break
					}
				}
				reach[kind]++
			}
		}
	}
	d.mu.Lock()
	d.rowMissingReach = reach
	d.mu.Unlock()
	return colsAt, storeAt, rowCellsAt
}

// linksOf is node i's connected peers at the block's publish (the arm's record).
func (d *dasState) linksOf(i int) []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i < len(d.links) {
		return d.links[i]
	}
	return nil
}

// rowsLine is the rows' report for the block: the members over the subnets, the cells of their
// own rows at the deadline (the identity: at most 64 a row without repair), the canonical cells
// per node, the path's counters for the rows (served under the row id, pushes on a row topic,
// the cross-fill and its announce, the cross-axis duplicates by name, the deferred offers'
// dispositions), the row verifier, and the floors' links. Called under d.mu.
func (d *dasState) rowsLine() string {
	members, withMembers := 0, map[int]bool{}
	for i := 1; i < d.n; i++ {
		if d.rowSubnet[i] >= 0 && !d.sampler[i] {
			members++
			withMembers[d.rowSubnet[i]] = true
		}
	}
	rowsPer := make([]int, d.cfg.rowSubnets)
	for _, s := range d.rowMap {
		if s >= 0 && s < len(rowsPer) {
			rowsPer[s]++
		}
	}
	minRows, maxRows := d.cfg.rows, 0
	for _, k := range rowsPer {
		minRows, maxRows = min(minRows, k), max(maxRows, k)
	}
	if !d.cfg.rowsLive() {
		return fmt.Sprintf("das rows (floors only): %d members over %d of %d subnets (%d empty), rows a subnet min %d max %d; no row topics joined; the floors: subnet floor %d added %d links, repair floor %d added %d",
			members, len(withMembers), d.cfg.rowSubnets, d.cfg.rowSubnets-len(withMembers), minRows, maxRows, d.cfg.floor, d.addedSubnet, d.cfg.repairFloor, d.addedRepair)
	}
	qi := func(xs []int, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		ys := append([]int(nil), xs...)
		sort.Ints(ys)
		return strconv.Itoa(ys[int(float64(len(ys)-1)*p)])
	}
	var ownRows, canonical []int
	atMost, exact := 0, 0
	for i := 1; i < d.n; i++ {
		if i < len(d.storeAtHorizon) {
			canonical = append(canonical, d.storeAtHorizon[i])
		}
		if d.rowSubnet[i] < 0 || d.sampler[i] || i >= len(d.rowCellsAtHorizon) {
			continue
		}
		ownRows = append(ownRows, d.rowCellsAtHorizon[i])
		if d.cfg.withhold > 0 {
			bound := rowsPer[d.rowSubnet[i]] * (dasColumns - d.cfg.withhold)
			if d.rowCellsAtHorizon[i] <= bound {
				atMost++
			}
			if d.rowCellsAtHorizon[i] == bound {
				exact++
			}
		}
	}
	identity := ""
	if d.cfg.withhold > 0 {
		identity = fmt.Sprintf(" (without repair at most %d cells a row: %d of %d members within the identity, %d at exactly it, the delivery expectation)", dasColumns-d.cfg.withhold, atMost, len(ownRows), exact)
	}
	c := d.seacastTotal()
	pending := c.OffersDeferred.Load() - c.DeferredAsked.Load() - c.DeferredSatisfied.Load() - c.DeferredCancelled.Load()
	at := "-"
	if d.storeAtHorizon != nil {
		at = strconv.FormatInt(d.horizonAt.Milliseconds(), 10)
	}
	return fmt.Sprintf("das rows@%sms: %d members over %d of %d subnets (%d empty), rows a subnet min %d max %d; cells of own rows per member at the deadline p50 %s p99 %s max %s%s, missing by reach: %d with a connected custodian, %d the source alone, %d none; canonical cells per node p50 %s max %s (one map under (column, row): the row-id and column-id views are one set by construction); "+
		"row cells served %d, pushes on a row topic %d (want 0), pushes held %d; cross-filled %d (%d held already), announced on the other axis %d, cross-axis duplicates: row pulls %d, column pushes %d; offers deferred %d = asked %d + satisfied %d + cancelled %d (expired %d, no announcer %d, not allowed %d, outstanding %d) + pending %d, early %d; row verifier %d accepted %d rejected; the watcher's feed dropped %d; the floors: subnet floor %d added %d links, repair floor %d added %d",
		at, members, len(withMembers), d.cfg.rowSubnets, d.cfg.rowSubnets-len(withMembers), minRows, maxRows, qi(ownRows, 0.5), qi(ownRows, 0.99), qi(ownRows, 1), identity, d.rowMissingReach[0], d.rowMissingReach[1], d.rowMissingReach[2], qi(canonical, 0.5), qi(canonical, 1),
		c.ServedNonEager.Load(), c.NonEagerUnsolicited.Load(), c.NonEagerPushesHeld.Load(), c.CrossFilled.Load(), c.CrossHeld.Load(), c.CrossAnnounced.Load(), c.CrossDupNonEager.Load(), c.CrossDupEager.Load(),
		c.OffersDeferred.Load(), c.DeferredAsked.Load(), c.DeferredSatisfied.Load(), c.DeferredCancelled.Load(), c.DeferredExpired.Load(), c.DeferredNoAnnouncer.Load(), c.DeferredNotAllowed.Load(), c.DeferredOutstanding.Load(), pending, c.DeferredEarly.Load(), d.rowAccepts.Load(), d.rowRejects.Load(), d.feedDropped.Load(),
		d.cfg.floor, d.addedSubnet, d.cfg.repairFloor, d.addedRepair)
}

// knownAnswer7Line is the short set at the deadline (known answer 7): over the
// custodians checked (the proposer excluded, supernodes and samplers apart), the missing (node,
// column) pairs observed at the deadline against those derived from the custody and the withheld
// set, the incomplete custodians apart, and what the cell declares (no repair: supernodes and
// reconstructors; pre-seeding). Called under d.mu.
func (d *dasState) knownAnswer7Line() string {
	if d.colAtHorizon == nil {
		return "das known answer 7: no deadline snapshot (the horizon was not taken before this report)"
	}
	checked, incomplete, observed, derived, differ := 0, 0, 0, 0, 0
	for i := 1; i < d.n; i++ {
		if d.super[i] || d.sampler[i] || len(d.custody[i]) == 0 || i >= len(d.colAtHorizon) {
			continue
		}
		checked++
		done := d.colAtHorizon[i]
		same, short := true, false
		for _, c := range d.custody[i] {
			withheld := c >= dasColumns-d.cfg.withhold
			if withheld {
				derived++
			}
			if !done[c] {
				observed++
				short = true
			}
			if done[c] == withheld {
				same = false
			}
		}
		if short {
			incomplete++
		}
		if !same {
			differ++
		}
	}
	nSuper, nRecon, preseeded := 0, 0, 0
	for i := 1; i < d.n; i++ {
		if d.super[i] {
			nSuper++
		}
		if d.recon[i] {
			nRecon++
		}
		if d.preseed[i] != 0 {
			preseeded++
		}
	}
	// The identity is the unrepaired cell's: with repair declared (supernodes rebuild the withheld
	// columns' rows, reconstructors the rows) the custodians complete past the derivation by design,
	// and the pairs are reported without a verdict.
	identity := "held"
	switch {
	case nSuper > 0 || nRecon > 0 || preseeded > 0:
		identity = "not expected (repair or pre-seeding declared)"
	case differ > 0 || observed != derived:
		identity = "BROKEN"
	}
	return fmt.Sprintf("das known answer 7@%dms: custodians checked %d (the proposer excluded, %d supernodes and %d samplers apart), incomplete %d; missing (node, column) pairs observed %d, derived from the custody and the %d withheld columns %d, identity %s (%d custodians differ); repair declared: %d supernodes, %d reconstructors; pre-seeded %d",
		d.horizonAt.Milliseconds(), checked, nSuper, d.samplerCount(), incomplete, observed, d.cfg.withhold, derived, identity, differ, nSuper, nRecon, preseeded)
}

// samplerCount is the samplers in the cell.
func (d *dasState) samplerCount() int {
	n := 0
	for i := range d.n {
		if d.sampler != nil && d.sampler[i] {
			n++
		}
	}
	return n
}

// TestDasRowMap is the rows' map to subnets (d11): a permutation of the subnets when the rows are
// at most the subnets, seeded per block (two blocks differ), the cyclic assignment otherwise.
// TestDasCellStoreProvenance is known answer 7b's provenance classes:
// a message from nobody is the decode's rebuilt cell, one from the node itself
// its own publication (the proposer's, the proxy's reconstruction), one from a peer the network's;
// the store keeps the first, a later copy changes nothing, and the block's reset clears it.
func TestDasCellStoreProvenance(t *testing.T) {
	self, other := peer.ID("self"), peer.ID("other")
	d := &dasState{peerIdx: map[peer.ID]int{self: 1, other: 2}}
	st := newDasCellStore(d, 1)
	for _, c := range []struct {
		msg  *pubsub.Message
		want uint8
	}{
		{nil, dasPublishedHere},
		{&pubsub.Message{}, dasRebuiltHere},
		{&pubsub.Message{ReceivedFrom: self}, dasPublishedHere},
		{&pubsub.Message{ReceivedFrom: other}, dasFromNetwork},
	} {
		if got := st.provenance(c.msg); got != c.want {
			t.Fatalf("provenance of %+v: %d, want %d", c.msg, got, c.want)
		}
	}
	// Through Put and Reset: the first acquisition
	// is kept, and the block's reset clears it, so a network copy in the next block reads as such.
	d.cfg, d.rootCol = &dasConfig{rows: 32}, map[string]int{"col": 3}
	st.Put("col", 5, &pubsub.Message{})                    // rebuilt here
	st.Put("col", 5, &pubsub.Message{ReceivedFrom: other}) // a later copy: nothing changes
	if p, ok := st.prov[[2]int{3, 5}]; !ok || p != dasRebuiltHere || st.Len() != 1 {
		t.Fatalf("after a rebuild and a copy: provenance %d (recorded %v), cells %d; want rebuilt, 1", p, ok, st.Len())
	}
	st.Reset()
	st.Put("col", 5, &pubsub.Message{ReceivedFrom: other})
	if p, ok := st.prov[[2]int{3, 5}]; ok || st.Len() != 1 {
		t.Fatalf("the next block's network copy: provenance %d recorded %v, cells %d; want none recorded (network), 1", p, ok, st.Len())
	}
}

// TestDasRowDuties is the row type's duties under part 4's machine (the toy's node.py:127 and
// :1172–1183): a supernode and a
// reconstructor decode their own subnet's row at K; a supernode decodes another row at the second
// phase and keeps every row; an honest member decodes its row at the third phase; a liar member
// keeps no third phase; a node outside the row's subnet has no duty in it.
func TestDasRowDuties(t *testing.T) {
	t.Setenv("SEGMENT_DAS_FAULT", "claim")
	own, other := strings.Repeat("o", 32), strings.Repeat("x", 32)
	cfg := &dasConfig{machine: true, phase2: time.Second, phase3: 2 * time.Second}
	// node 1 a supernode, 2 a reconstructor, 3 an honest member, 4 a liar member, 5 outside; the
	// own row on subnet 0, the other on subnet 1.
	d := &dasState{cfg: cfg, super: []bool{false, true, false, false, false, false}, recon: []bool{false, false, true, false, false, false},
		faulty: map[int]bool{4: true}, rowSubnet: []int{-1, 0, 0, 0, 0, 1}, rootRow: map[string]int{own: 0, other: 1}, rowMap: []int{0, 1}}
	type duty struct {
		later time.Duration // 0: none
		atK   bool
		keeps bool
	}
	for _, c := range []struct {
		node        int
		root        string
		want        duty
		description string
	}{
		{1, own, duty{atK: true, later: 2 * time.Second, keeps: true}, "a supernode, its own row: at K (the third phase too, unused once complete)"},
		{1, other, duty{later: time.Second, keeps: true}, "a supernode, another row: the second phase"},
		{2, own, duty{atK: true, later: 2 * time.Second}, "a reconstructor, its own row: at K"},
		{2, other, duty{}, "a reconstructor, another row: none"},
		{3, own, duty{later: 2 * time.Second}, "an honest member: the third phase"},
		{4, own, duty{}, "a liar member: no third phase (node.py:1177)"},
		{5, own, duty{}, "outside the row's subnet: none"},
	} {
		p := (&dasRowType{d: d, idx: c.node}).Params()
		later, ok := p.DecodeLater(c.root)
		if !ok {
			later = 0
		}
		got := duty{atK: p.DecodeAtK(c.root), later: later, keeps: p.KeepsAll(c.root)}
		if got != c.want {
			t.Fatalf("%s: %+v, want %+v", c.description, got, c.want)
		}
	}
	// The decode's role, read apart from the duties (the machine line's instrument): a decode
	// with no duty behind it is unauthorised.
	b := &dasBlock{rowMap: d.rowMap}
	for _, c := range []struct{ node, row, want int }{
		{1, 0, 0}, {1, 1, 0}, {2, 0, 1}, {2, 1, 3}, {3, 0, 2}, {4, 0, 3}, {5, 0, 3},
	} {
		if got := (&dasRowType{d: d, idx: c.node}).decodeRole(b, c.row); got != c.want {
			t.Fatalf("node %d decoding row %d: role %d, want %d", c.node, c.row, got, c.want)
		}
	}
}

// TestDasRowDecodeBlock is the case "a block transition during a decode":
// the row's decode takes the group's block when the router
// starts it; a next block installed before the work runs does not change what it rebuilds, which is
// the first block's row form of every missing column.
func TestDasRowDecodeBlock(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1, seacast: true, machine: true}
	d := newDasState(t, cfg, 100, 7)
	b1 := dasBuild(t, cfg, 1)
	dasBuildRows(t, b1, cfg, 7)
	d.newMessage(b1)
	r := 7
	root := string(b1.rowRoots[r][:])
	held := make([]uint32, 0, 64)
	for c := range 64 {
		held = append(held, uint32(c)) // lint:ignore uintcast -- a column below 64.
	}
	work := (&dasRowType{d: d, idx: 1}).Decode(root, held)
	b2 := dasBuild(t, cfg, 2)
	dasBuildRows(t, b2, cfg, 7)
	require.Equal(t, false, bytes.Equal(b1.rowWire[100][r], b2.rowWire[100][r]), "the two blocks' cells differ (the fixture's precondition)")
	d.newMessage(b2) // the next block arrives before the decode's work runs
	cells, ok := work()
	require.Equal(t, true, ok, "the decode of the first block's row")
	require.Equal(t, 64, len(cells))
	for c := 64; c < dasColumns; c++ {
		m := cells[uint32(c)] // lint:ignore uintcast -- a column below 128.
		require.NotNil(t, m)
		require.Equal(t, true, bytes.Equal(m.GetData(), b1.rowWire[c][r]), fmt.Sprintf("column %d rebuilt from the first block", c))
	}
}

func TestDasRowMap(t *testing.T) {
	m1, m2 := dasRowMap(7, 1, 32, 32), dasRowMap(7, 2, 32, 32)
	seen := map[int]bool{}
	for _, s := range m1 {
		require.Equal(t, true, s >= 0 && s < 32 && !seen[s], fmt.Sprintf("subnet %d once", s))
		seen[s] = true
	}
	require.Equal(t, 32, len(seen))
	require.NotEqual(t, fmt.Sprint(m1), fmt.Sprint(m2), "two blocks draw two permutations")
	require.Equal(t, fmt.Sprint(m1), fmt.Sprint(dasRowMap(7, 1, 32, 32)), "the draw is the block's")
	m3 := dasRowMap(7, 1, 32, 16)
	for r, s := range m3 {
		require.Equal(t, r%16, s, fmt.Sprintf("row %d cyclic", r))
	}
}

// TestDasRowForms is the row form and the store under two ids: the
// row form verifies on its subnet's topic and nowhere else, fails the column verifier, both forms'
// ids name their groups, the store files the canonical cell once from either form and answers
// under either root with that axis's form, and the column type's and the row type's Cross name
// each other's pair and id.
func TestDasRowForms(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1, seacast: true, rowDelay: time.Second, rowServeLimit: 64}
	d := newDasState(t, cfg, 100, 7)
	b := dasBuild(t, cfg, 1)
	dasBuildRows(t, b, cfg, 7)
	d.newMessage(b)
	c, r := 5, 7
	s := b.rowMap[r]
	require.Equal(t, true, d.dasVerifyRow(b.rowWire[c][r], s), "the row form on its subnet's topic")
	require.Equal(t, false, d.dasVerifyRow(b.rowWire[c][r], (s+1)%32), "the row form on another subnet's topic")
	require.Equal(t, false, dasVerify(b.rowWire[c][r], c, cfg.rows, cfg.cellBytes), "the row form under the column verifier")
	require.Equal(t, false, d.dasVerifyRow(b.wire[c][r], s), "the column form under the row verifier")
	root, index, ok := haveIndexOf(b.rowIDs[c][r])
	require.Equal(t, true, ok)
	require.Equal(t, string(b.rowRoots[r][:]), root, "the row form's id names the row")
	require.Equal(t, uint32(c), index, "the row form's id names the column as the index")
	root, index, ok = haveIndexOf(b.colIDs[c][r])
	require.Equal(t, true, ok)
	require.Equal(t, string(b.roots[c][:]), root, "the column form's id names the column")
	require.Equal(t, uint32(r), index)
	st := newDasCellStore(d, 1)
	colTopic := dasTopic(c)
	colMsg := &pubsub.Message{Message: &pubsubpb.Message{Data: b.wire[c][r], Topic: &colTopic}}
	st.Put(string(b.roots[c][:]), uint32(r), colMsg)
	st.Put(string(b.rowRoots[r][:]), uint32(c), colMsg) // the cross-fill's put under the row id, the same cell
	require.Equal(t, 1, st.Len(), "the canonical cell once")
	m, held := st.Get(string(b.rowRoots[r][:]), uint32(c))
	require.Equal(t, true, held)
	require.Equal(t, true, bytes.Equal(m.GetData(), b.rowWire[c][r]), "the row form under the row id")
	require.Equal(t, dasRowTopic(s), m.GetTopic())
	m, held = st.Get(string(b.roots[c][:]), uint32(r))
	require.Equal(t, true, held)
	require.Equal(t, true, bytes.Equal(m.GetData(), b.wire[c][r]), "the column form under the column id")
	_, held = st.Get(string(b.roots[c][:]), uint32(r+1))
	require.Equal(t, false, held, "a cell not filed")
	col := &dasColumnType{rows: cfg.rows, store: st, d: d}
	other, id, ok := col.Cross(string(b.roots[c][:]), uint32(r))
	require.Equal(t, true, ok)
	require.Equal(t, pubsub.GroupIndex{Root: string(b.rowRoots[r][:]), Index: uint32(c)}, other)
	require.Equal(t, b.rowIDs[c][r], id)
	row := &dasRowType{d: d, store: st}
	other, id, ok = row.Cross(string(b.rowRoots[r][:]), uint32(c))
	require.Equal(t, true, ok)
	require.Equal(t, pubsub.GroupIndex{Root: string(b.roots[c][:]), Index: uint32(r)}, other)
	require.Equal(t, b.colIDs[c][r], id)
	topic, ok := row.TopicOf(string(b.rowRoots[r][:]))
	require.Equal(t, true, ok)
	require.Equal(t, dasRowTopic(s), topic)
	require.Equal(t, strconv.Itoa(s), row.Family(string(b.rowRoots[r][:])))
	require.Equal(t, 64, row.Threshold(""))
	require.Equal(t, 128, row.IndexCount(""))
	// The watcher's feed carries a new canonical cell once, with the own flag.
	feed := make(chan dasFeedCell, 4)
	st.setFeed(feed)
	own := &pubsub.Message{Message: &pubsubpb.Message{Data: b.wire[c][r+1], Topic: &colTopic}, Local: true}
	st.Put(string(b.roots[c][:]), uint32(r+1), own)
	st.Put(string(b.roots[c][:]), uint32(r+1), own)
	require.Equal(t, 1, len(feed), "one feed item for one new cell")
	fc := <-feed
	require.Equal(t, dasFeedCell{c: c, r: r + 1, own: true}, fc)
}

// TestDasShapeSamplersOut is d8: with samplers and the rows network, the samplers are in no row
// subnet, no floor link touches them, and the floors hold over the actual members of each subnet.
func TestDasShapeSamplersOut(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_SEED", "7")
	base := meshGraph(t, 500)
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1, seacast: true, samplersPct: 20, samples: 8}
	d := newDasState(t, cfg, 500, 7)
	e := d.shape(append([]edge(nil), base...))
	samplers := 0
	for i := range 500 {
		if d.sampler[i] {
			samplers++
			require.Equal(t, -1, d.rowSubnet[i], fmt.Sprintf("sampler %d in a subnet", i))
		}
	}
	require.Equal(t, 100, samplers)
	for _, se := range d.shaped {
		if se.Pass == "subnet_floor" || se.Pass == "repair_floor" {
			require.Equal(t, false, d.sampler[se.A] || d.sampler[se.B], fmt.Sprintf("a %s link touches a sampler: %d-%d", se.Pass, se.A, se.B))
		}
	}
	conns := make([]map[int]bool, 500)
	for i := range conns {
		conns[i] = map[int]bool{}
	}
	for _, x := range e {
		conns[x.A][x.B], conns[x.B][x.A] = true, true
	}
	members := make([][]int, 32)
	for v := 1; v < 500; v++ {
		if d.rowSubnet[v] >= 0 {
			members[d.rowSubnet[v]] = append(members[d.rowSubnet[v]], v)
		}
	}
	for v := 1; v < 500; v++ {
		if d.rowSubnet[v] < 0 {
			continue
		}
		fellows := 0
		for _, u := range members[d.rowSubnet[v]] {
			if u != v && conns[v][u] {
				fellows++
			}
		}
		require.Equal(t, true, fellows >= min(6, len(members[d.rowSubnet[v]])-1), fmt.Sprintf("member %d has %d fellows of %d", v, fellows, len(members[d.rowSubnet[v]])))
	}
}

// TestDasKnownAnswer7Line is the short set's identity at the deadline on a synthetic snapshot:
// every custodian complete in exactly its non-withheld columns reads as held, with the observed
// and derived pairs equal; one custodian short of one more column breaks it.
func TestDasKnownAnswer7Line(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, withhold: 64}
	d := newDasState(t, cfg, 100, 7)
	d.horizonAt = 8 * time.Second
	d.colAtHorizon = make([]map[int]bool, d.n)
	derived := 0
	for i := 1; i < d.n; i++ {
		d.colAtHorizon[i] = map[int]bool{}
		for _, c := range d.custody[i] {
			if c < dasColumns-cfg.withhold {
				d.colAtHorizon[i][c] = true
			} else {
				derived++
			}
		}
	}
	line := d.knownAnswer7Line()
	require.Equal(t, true, strings.Contains(line, fmt.Sprintf("observed %d, derived from the custody and the 64 withheld columns %d, identity held (0 custodians differ)", derived, derived)), line)
	// One custodian short of a column it should hold.
	for i := 1; i < d.n; i++ {
		if len(d.colAtHorizon[i]) > 0 {
			for c := range d.colAtHorizon[i] {
				delete(d.colAtHorizon[i], c)
				break
			}
			break
		}
	}
	line = d.knownAnswer7Line()
	require.Equal(t, true, strings.Contains(line, "identity BROKEN (1 custodians differ)"), line)
}

// TestDasRepairFloorCoverage is the repair floor at the rows smoke's size and the gate's: after
// shaping, every member has a connected custodian for every column that has one; at n = 100 the
// columns no node custodies are the cells a member cannot gather (the source alone holds them and
// announces no row), the rows smoke's known answer of 125 to 126 cells a member.
func TestDasRepairFloorCoverage(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_SEED", "7")
	for _, n := range []int{100, 500} {
		base := meshGraph(t, n)
		cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1, seacast: true, samplersPct: 20, samples: 8}
		d := newDasState(t, cfg, n, 7)
		e := d.shape(append([]edge(nil), base...))
		conns := make([]map[int]bool, n)
		for i := range conns {
			conns[i] = map[int]bool{}
		}
		for _, x := range e {
			conns[x.A][x.B], conns[x.B][x.A] = true, true
		}
		uncovered, noCustodian, pairs := 0, 0, 0
		for v := 1; v < n; v++ {
			if d.rowSubnet[v] < 0 {
				continue
			}
			for c := range dasColumns {
				if _, own := slices.BinarySearch(d.custody[v], c); own {
					continue
				}
				pairs++
				if len(d.custodians[c]) == 0 {
					noCustodian++
					continue
				}
				ok := false
				for _, u := range d.custodians[c] {
					if conns[v][u] {
						ok = true
						break
					}
				}
				if !ok {
					uncovered++
				}
			}
		}
		t.Logf("n=%d: (member, column) pairs %d, columns without a custodian %d pairs, uncovered by a connected custodian %d; repair floor added %d, subnet floor %d", n, pairs, noCustodian, uncovered, d.addedRepair, d.addedSubnet)
		if uncovered > 0 {
			t.Errorf("n=%d: %d (member, column) pairs without a connected custodian after the repair floor", n, uncovered)
		}
	}
}
