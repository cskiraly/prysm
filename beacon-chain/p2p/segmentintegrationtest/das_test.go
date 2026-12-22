package segmentintegrationtest

// The column proxy (D1 to D3): a block of
// SEGMENT_DAS_ROWS blobs (32) carried as 128 column groups of one cell per blob, each column on a
// topic of its own, and each node subscribed to the columns of its custody, drawn by das-core's
// get_custody_groups (Prysm's peerdas.CustodyGroups) over a node id of the cell's own. Tier 4 runs
// unchanged on every column: to the fork a column is one structured-id group of 32 frames, its root
// the column's, its index the row. SEGMENT_DAS=columns turns it on, on the phase arm.
//
// It is a proxy for the PeerDAS comparison on the protocol the harness runs today, and every line
// it prints says so: there are no sidecars, no KZG (the stub verifier below), no req/resp, no
// subnet discovery (a floor of custodian links stands in for it), no getBlobs semantics beyond
// pre-seeding, and nothing of SEACAST v2 (no JOIN, no derived interest on the wire).
//
// On the whole arm (SEGMENT_ARMS=whole) the same block, custody, graph, pre-seeding, withholding and
// supernodes run as PeerDAS's Fulu gossip does: each column one DataColumnSidecar (its 32 cells, the
// 32 commitments, a proof per cell, the signed header and the inclusion proof) on stock gossipsub
// with Prysm's options and message id. A node pre-seeded with every blob publishes the sidecars of
// its columns; one missing a blob publishes nothing, since engine_getBlobsV2 returns all or nothing;
// a supernode holding half the columns publishes the sidecars it lacks. No req/resp either.
//
//	SEGMENT_DAS_VERIFY_US=f,p      price KZG verification: a call costs f + p per cell (µs of
//	                               virtual time), c-kzg's verify_cell_kzg_proof_batch; unset is free
//	SEGMENT_DAS_VERIFY_WORKERS=4   calls a node runs at once
//	SEGMENT_DAS_VERIFY_BATCH=0     0: one message a call (Prysm's per-sidecar check); n: a free worker
//	                               takes every waiting message while their cells fit in n
//	SEGMENT_DAS_VERIFY_WAIT_US=0   with a batch, a call starts this long after its oldest message
//	                               arrived unless a full batch waits: CPU for latency
//	SEGMENT_DAS_VERIFY_ADAPT=1     the wait only while another call of the node runs: an idle CPU
//	                               starts at once, a busy one batches what queues behind it
//
//	SEGMENT_DAS_CGC=8              custody columns per node (one column per custody group)
//	SEGMENT_DAS_FLOOR=6            custodian links a node keeps per custody column, or all there are
//	SEGMENT_DAS_SOURCE_FLOOR=2     custodian links the source keeps per column
//	SEGMENT_DAS_PRESEED=full,miss1 percent of the other nodes holding every blob, and every blob but
//	                               the block's last, from their mempool (D2); each publishes the cells
//	                               of its own columns SEGMENT_DAS_PRESEED_MS (100) after the block
//	SEGMENT_DAS_WITHHOLD=k         the source does not publish the last k columns (D3)
//	SEGMENT_DAS_SUPERNODES=pct     that share of the other nodes, the first by index (the datacenter
//	                               block, when SEGMENT_DATACENTER_PCT is the same), custodies every
//	                               column and, holding half of them, publishes the cells of the rest
//	                               SEGMENT_DAS_RECON_MS (1000) after the block plus up to
//	                               SEGMENT_DAS_RECON_JITTER_MS (200), or when it reaches half if later
//	SEGMENT_DAS_RECON_PUSH=r       a supernode pushes each cell it publishes (its rebuilt ones) to r
//	                               peers (the fork's source push degree, on supernodes only)
//	SEGMENT_DAS_RECON_ORDER=column a supernode publishes its rebuilt cells column by column (default
//	                               row by row, as it rebuilds them)
//	SEGMENT_DAS_TRACE=prefix       per block, write prefix.m<block>.tsv.gz: each node's first copy of
//	                               each message (its validator's entry, its verdict, its sender), each
//	                               reconstruction, each column's completion (dasTrace)
//	SEGMENT_DAS_PULL_TRACE=i[,j..] with SEGMENT_DAS_TRACE, per block, write prefix.pull.m<block>.tsv.gz:
//	                               the named nodes' holdings, offers, asks, GRAFTs, PRUNEs and cells,
//	                               in and out, event by event (daspull_test.go; observation only)
//	SEGMENT_SEACAST=1              the column topics on SEACAST's path in the fork (seacast.go),
//	                               the phase matcher excluding them; this step
//	                               runs the proxy's cells on it under the type's push budget
//	                               (proxy-compat), and the seacast line counts what the path did
//	SEGMENT_SEACAST_WINDOW=<n>     the path's live window in slots (default 2): a cell's messages are
//	                               its slots, every router's slot advancing as each message starts
//
// The rows network, resolved for the cross-check dump only (SEGMENT_XC_DUMP_ONLY=1; a running cell
// refuses these until rows are built): the toy's rows setting on the proxy's draw, so that the toy
// and the network models run on the harness's graph.
//
//	SEGMENT_DAS_ROW_SUBNETS=32     one designated row subnet per node (EIP-8371's get_row_subnet over
//	                               the node id), none for the source
//	SEGMENT_DAS_RECONSTRUCTORS=10  percent of the other nodes custodying 64 columns (row reconstructors)
//	SEGMENT_DAS_REPAIR_FLOOR=1     custodian links a row member keeps per column it does not custody
//	                               (the rebuilders' fanout, protocol-v2.md §4.6), drawn after the floors
//
// The source is node 0, the fixed publisher of every block, subscribed to every column and not
// waited for. A node completes when it holds every cell of every one of its columns.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"reflect"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/core/peerdas"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/encoder"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/consensus-types/primitives"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/gossipsim"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/ethereum/go-ethereum/p2p/enode"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

const (
	dasColumns      = 128
	dasProofBytes   = 48
	dasLabel        = "das proxy (column proxy on tier 4, not PeerDAS, not v2)"
	dasSidecarLabel = "das peerdas (column sidecars on stock gossipsub, Fulu's gossip; no req/resp, stub KZG)"
)

// dasTopic names column c's topic. Under segmentTopic's prefix, so the structured-id function
// gives its cells structured ids.
func dasTopic(c int) string { return fmt.Sprintf("%s/col/%d", segmentTopic(), c) }

// dasConfig is what the environment says about the column proxy; nil when SEGMENT_DAS is unset.
type dasConfig struct {
	// Fields by type (Bazel's maligned check): the counts, then the durations, then the strings
	// and the flags.
	rows, cellBytes, cgc     int
	floor, sourceFloor       int
	preseedFull, preseedMiss int
	withhold, superPct       int
	// The verification cost's workers and batch (SEGMENT_DAS_VERIFY_WORKERS, _BATCH), as the header
	// says.
	verifyWorkers, verifyBatch int
	// reconPush is SEGMENT_DAS_RECON_PUSH: the supernodes' own push degree, 0 for the arm's.
	reconPush int
	// The rows network's knobs: row subnets, reconstructors percent, repair floor (the dump's, and
	// live on the path with SEGMENT_SEACAST, das_rows_test.go); the row type's serving limit
	// (SEGMENT_DAS_ROW_SERVE_LIMIT, 64).
	rowSubnets, reconPct, repairFloor int
	rowServeLimit                     int
	// The samplers and the sampler's parameters (SEGMENT_DAS_SAMPLERS, _SAMPLES, _SAMPLE_OUTSTANDING,
	// _ROUTE_HOPS, _FORWARD_LIMIT, _SERVE_LIMIT; protocol-v2.md §4.10, §6.3).
	samplersPct, samples, sampleOutstanding int
	// sampleCover and coverHigh are D12's coverage floor (SEGMENT_DAS_SAMPLE_COVER, 0: none;
	// SEGMENT_DAS_COVER_HIGH, 1): each sampler's links serving each column, a high-custody peer
	// counting for at most coverHigh of them (protocol-v2 §1.3, §4.1's keep_coverage).
	sampleCover, coverHigh              int
	routeHops, forwardLimit, serveLimit int
	preseedDelay                        time.Duration
	reconDelay, reconJitter             time.Duration
	// The verification cost (SEGMENT_DAS_VERIFY_US), zero when free, and the batch's wait.
	verifyFixed, verifyPerCell time.Duration
	verifyWait                 time.Duration
	// The sampler's waits (SEGMENT_DAS_SAMPLE_RETRY_MS, _RETRY2_MS).
	sampleRetry, sampleRetry2 time.Duration
	// rowDelay is the row type's START_DELAY (SEGMENT_DAS_ROW_DELAY_MS, 1000: the toy's ROW_DELAY).
	rowDelay time.Duration
	// machine is SEGMENT_SEACAST_DECODE=1, part 4's group machine in the fork (completion, the
	// claims, the probe, the member check, decode_group, push_rebuilt) in place of the proxy's
	// reconstruction; phase2 and phase3 the second and third phases' delays from known_at
	// (SEGMENT_DAS_PHASE2_MS 1000, _PHASE3_MS 2000), phaseJitter their jitter's bound
	// (SEGMENT_DAS_PHASE_JITTER_MS 200), deferWindow DEFER_WINDOW (SEGMENT_DAS_DEFER_WINDOW_MS 1000),
	// rebuiltSeen SEGMENT_SEACAST_REBUILT_SEEN=1 (decision 1: only ever with the repair sample).
	machine, rebuiltSeen, repairReask, repairBudget bool
	// joinPush is SEGMENT_SEACAST_JOIN_PUSH=1: part 6's join_push in the fork (protocol-v2.md §4.1 on
	// v0.3's wire: a peer entering a column topic's mesh is offered what the node holds of it).
	joinPush bool
	// repairTo is SEGMENT_DAS_REPAIR_TO: push (the default), keepers (offered to high custody), offer (every rebuilt cell offered).
	repairTo                                 string
	phase2, phase3, phaseJitter, deferWindow time.Duration
	// repairSample, sampleWait and repairReask are the repair sample (decision 1: on in the defended
	// cells): SEGMENT_DAS_REPAIR_SAMPLE "S1:L1,S2:L2" (none: off), SEGMENT_DAS_SAMPLE_WAIT_MS (500),
	// SEGMENT_DAS_REPAIR_REASK=1.
	repairSample []pubsub.SampleStep
	sampleWait   time.Duration
	// seacastWindow is SEGMENT_SEACAST_WINDOW: the path's live window in slots (default 2; a cell's
	// messages are its slots, seacast_window.go). Among the 8-byte fields, ahead of the flags.
	seacastWindow uint64
	// trace is SEGMENT_DAS_TRACE's file prefix, empty for none.
	trace string
	// seacast is SEGMENT_SEACAST=1: the column topics on SEACAST's path (phase arm only).
	seacast bool
	// payload is SEGMENT_DAS_PAYLOAD=1: the cell's segmented payload published on the segment topic
	// beside the block's columns, so every router carries the phase path and SEACAST's at once
	// (known answer 1b); its figures are reported apart from the columns'.
	payload bool
	// payloadFirst is SEGMENT_DAS_PAYLOAD=first: the segment topic joined before the columns, not after.
	payloadFirst bool
	// control is SEGMENT_DAS_CONTROL=1: the source also publishes one tampered cell of column 0 per
	// block, which its peers' stub verifiers must reject (the reject counter's positive control).
	control bool
	// sidecars is the whole arm: each column one DataColumnSidecar instead of one message per cell.
	sidecars bool
	// verifyAdapt is SEGMENT_DAS_VERIFY_ADAPT: the batch's wait only while another call runs.
	verifyAdapt bool
	// reconByColumn is SEGMENT_DAS_RECON_ORDER=column: rebuilt cells published column-major.
	reconByColumn bool
	// rowsFloorsOnly is SEGMENT_DAS_ROWS_MODE=floors: the subnet and repair links built, no row
	// topics joined and no row type (the gate's floors-only control (f)).
	rowsFloorsOnly bool
}

// verifies says whether verification is priced.
func (c *dasConfig) verifies() bool { return c.verifyFixed+c.verifyPerCell > 0 }

// msgCells is a message's cells: a column's rows for a sidecar, one otherwise.
func (c *dasConfig) msgCells() int {
	if c.sidecars {
		return c.rows
	}
	return 1
}

func dasFromEnv(t *testing.T, arms []string) *dasConfig {
	t.Helper()
	switch v := os.Getenv("SEGMENT_DAS"); v {
	case "":
		return nil
	case "columns":
	default:
		t.Fatalf("bad SEGMENT_DAS %q (want columns)", v)
	}
	sidecars := false
	switch {
	case slices.Equal(arms, []string{"phase"}):
		if !structuredIDsEnabled() {
			t.Fatal("SEGMENT_DAS needs SEGMENT_STRUCTURED_IDS on the phase arm: a column is a structured-id group")
		}
	case slices.Equal(arms, []string{"whole"}):
		sidecars = true
		if structuredIDsEnabled() {
			t.Fatal("SEGMENT_DAS on the whole arm keeps Prysm's message id: unset SEGMENT_STRUCTURED_IDS")
		}
	default:
		t.Fatal("SEGMENT_DAS runs on one arm: SEGMENT_ARMS=phase (cells on tier 4) or whole (sidecars on stock gossipsub)")
	}
	// Knobs that read the payload as one group on one topic, or node 0 as more than the source.
	for _, k := range []string{"SEGMENT_PAIR", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER",
		"SEGMENT_PUBLISH_REPLAY", "SEGMENT_FAIL_PUBLISH_NARROW", "SEGMENT_FAIL_PUBLISH_WITHHOLD", "SEGMENT_SRC_PER_PEER",
		"SEGMENT_WARMUP", "SEGMENT_REBUILT", "SEGMENT_HAVE_PREDICT_MS", "SEGMENT_HAVE_PREDICT_PEER", "SEGMENT_TAIL_HEDGE_K",
		"SEGMENT_STOP_PULL_H", "SEGMENT_PUBLISHER", "SEGMENT_SPY_TRACE", "SEGMENT_ASK_TRACE", "SEGMENT_SRC_HAVE",
		"SEGMENT_LINK_DISCLOSE", "SEGMENT_FAIL_WITHHOLD_PCT", "SEGMENT_FAIL_IDW_SPOOF_PCT", "SEGMENT_DIFFUSION"} {
		if os.Getenv(k) != "" {
			// The dump-only mode runs nothing: there the faulty set is an assignment to dump.
			if k == "SEGMENT_FAIL_WITHHOLD_PCT" && os.Getenv("SEGMENT_XC_DUMP_ONLY") != "" {
				continue
			}
			// Part 4's faults (SEGMENT_DAS_FAULT) are drawn as the withholders are: the same set.
			if k == "SEGMENT_FAIL_WITHHOLD_PCT" && os.Getenv("SEGMENT_DAS_FAULT") != "" {
				continue
			}
			t.Fatalf("SEGMENT_DAS does not run with %s", k)
		}
	}
	atoi := func(k string, def, lo int) int {
		v := os.Getenv(k)
		if v == "" {
			return def
		}
		x, err := strconv.Atoi(v)
		if err != nil || x < lo {
			t.Fatalf("bad %s %q (want an integer >= %d)", k, v, lo)
		}
		return x
	}
	c := &dasConfig{
		rows:         atoi("SEGMENT_DAS_ROWS", 32, 1),
		cellBytes:    atoi("SEGMENT_DAS_CELL_BYTES", 2048, 1),
		cgc:          atoi("SEGMENT_DAS_CGC", 8, 1),
		floor:        atoi("SEGMENT_DAS_FLOOR", 6, 0),
		sourceFloor:  atoi("SEGMENT_DAS_SOURCE_FLOOR", 2, 0),
		withhold:     atoi("SEGMENT_DAS_WITHHOLD", 0, 0),
		superPct:     atoi("SEGMENT_DAS_SUPERNODES", 0, 0),
		preseedDelay: time.Duration(atoi("SEGMENT_DAS_PRESEED_MS", 100, 0)) * time.Millisecond,
		reconDelay:   time.Duration(atoi("SEGMENT_DAS_RECON_MS", 1000, 0)) * time.Millisecond,
		reconJitter:  time.Duration(atoi("SEGMENT_DAS_RECON_JITTER_MS", 200, 0)) * time.Millisecond,
	}
	c.control = os.Getenv("SEGMENT_DAS_CONTROL") != ""
	c.sidecars = sidecars
	c.trace = os.Getenv("SEGMENT_DAS_TRACE")
	c.reconPush = atoi("SEGMENT_DAS_RECON_PUSH", 0, 0)
	c.seacast = os.Getenv("SEGMENT_SEACAST") != ""
	c.seacastWindow = uint64(atoi("SEGMENT_SEACAST_WINDOW", 2, 1)) // lint:ignore uintcast -- a small positive slot count.
	// The samplers (protocol-v2.md §4.10): SEGMENT_DAS_SAMPLERS is the percent of
	// nodes that sample instead of custodying (the toy's --samplers; 0: none), SEGMENT_DAS_SAMPLES the
	// cells each declares per block (8); the waits SAMPLE_RETRY (2000 ms) and SAMPLE_RETRY2 (500 ms),
	// SAMPLE_OUTSTANDING (4), ROUTE_HOPS (1), FORWARD_LIMIT and SERVE_LIMIT (0: none, the table's ∞).
	c.samplersPct = atoi("SEGMENT_DAS_SAMPLERS", 0, 0)
	c.sampleCover = atoi("SEGMENT_DAS_SAMPLE_COVER", 0, 0)
	c.coverHigh = atoi("SEGMENT_DAS_COVER_HIGH", 1, 0)
	c.samples = atoi("SEGMENT_DAS_SAMPLES", 8, 0) // 0: the samplers chosen, no draw (the gate's custody-change control)
	c.sampleRetry = time.Duration(atoi("SEGMENT_DAS_SAMPLE_RETRY_MS", 2000, 1)) * time.Millisecond
	c.sampleRetry2 = time.Duration(atoi("SEGMENT_DAS_SAMPLE_RETRY2_MS", 500, 1)) * time.Millisecond
	c.sampleOutstanding = atoi("SEGMENT_DAS_SAMPLE_OUTSTANDING", 4, 0)
	c.routeHops = atoi("SEGMENT_DAS_ROUTE_HOPS", 1, 0)
	c.forwardLimit = atoi("SEGMENT_DAS_FORWARD_LIMIT", 0, 0)
	c.serveLimit = atoi("SEGMENT_DAS_SERVE_LIMIT", 0, 0)
	if c.samplersPct > 0 && !c.seacast {
		t.Fatal("SEGMENT_DAS_SAMPLERS needs SEGMENT_SEACAST: the samplers run on the path")
	}
	if c.seacast && sidecars {
		t.Fatal("SEGMENT_SEACAST runs on the phase arm's cells, not the whole arm's sidecars")
	}
	c.payload = os.Getenv("SEGMENT_DAS_PAYLOAD") != ""
	c.payloadFirst = os.Getenv("SEGMENT_DAS_PAYLOAD") == "first"
	if c.payload && sidecars {
		t.Fatal("SEGMENT_DAS_PAYLOAD puts the segmented payload beside the cells: the phase arm only")
	}
	c.rowSubnets = atoi("SEGMENT_DAS_ROW_SUBNETS", 0, 0)
	c.reconPct = atoi("SEGMENT_DAS_RECONSTRUCTORS", 0, 0)
	c.repairFloor = atoi("SEGMENT_DAS_REPAIR_FLOOR", 0, 0)
	c.rowDelay = time.Duration(atoi("SEGMENT_DAS_ROW_DELAY_MS", 1000, 0)) * time.Millisecond
	c.rowServeLimit = atoi("SEGMENT_DAS_ROW_SERVE_LIMIT", 64, 0)
	c.machine = os.Getenv("SEGMENT_SEACAST_DECODE") != ""
	c.joinPush = os.Getenv("SEGMENT_SEACAST_JOIN_PUSH") != ""
	if c.joinPush && !c.seacast {
		t.Fatal("SEGMENT_SEACAST_JOIN_PUSH runs on the path (SEGMENT_SEACAST=1)")
	}
	c.rebuiltSeen = os.Getenv("SEGMENT_SEACAST_REBUILT_SEEN") != ""
	c.phase2 = time.Duration(atoi("SEGMENT_DAS_PHASE2_MS", 1000, 0)) * time.Millisecond
	c.phase3 = time.Duration(atoi("SEGMENT_DAS_PHASE3_MS", 2000, 0)) * time.Millisecond
	c.phaseJitter = time.Duration(atoi("SEGMENT_DAS_PHASE_JITTER_MS", 200, 0)) * time.Millisecond
	c.deferWindow = time.Duration(atoi("SEGMENT_DAS_DEFER_WINDOW_MS", 1000, 1)) * time.Millisecond
	if c.machine && (!c.seacast || c.rowSubnets == 0) {
		t.Fatal("SEGMENT_SEACAST_DECODE runs part 4's machine on the path with the rows live (SEGMENT_SEACAST=1, SEGMENT_DAS_ROW_SUBNETS)")
	}
	if v := os.Getenv("SEGMENT_DAS_REPAIR_SAMPLE"); v != "" {
		for _, step := range strings.Split(v, ",") {
			var s, l int
			if _, err := fmt.Sscanf(step, "%d:%d", &s, &l); err != nil || s <= 0 || l < 0 {
				t.Fatalf("bad SEGMENT_DAS_REPAIR_SAMPLE %q (want S1:L1,S2:L2,...)", v)
			}
			c.repairSample = append(c.repairSample, pubsub.SampleStep{S: s, L: l})
		}
	}
	c.sampleWait = time.Duration(atoi("SEGMENT_DAS_SAMPLE_WAIT_MS", 500, 1)) * time.Millisecond
	c.repairReask = os.Getenv("SEGMENT_DAS_REPAIR_REASK") != ""
	c.repairBudget = os.Getenv("SEGMENT_DAS_REPAIR_BUDGET") != ""
	switch c.repairTo = os.Getenv("SEGMENT_DAS_REPAIR_TO"); c.repairTo {
	case "", "push", "keepers", "offer":
	default:
		t.Fatalf("bad SEGMENT_DAS_REPAIR_TO %q (want push, keepers or offer)", c.repairTo)
	}
	if (c.repairBudget || (c.repairTo != "" && c.repairTo != "push")) && !c.machine {
		t.Fatal("SEGMENT_DAS_REPAIR_BUDGET and _REPAIR_TO need SEGMENT_SEACAST_DECODE")
	}
	if (len(c.repairSample) > 0 || c.repairReask) && !c.machine {
		t.Fatal("SEGMENT_DAS_REPAIR_SAMPLE and _REASK need SEGMENT_SEACAST_DECODE")
	}
	if c.rebuiltSeen && !c.machine {
		t.Fatal("SEGMENT_SEACAST_REBUILT_SEEN needs SEGMENT_SEACAST_DECODE")
	}
	if c.rebuiltSeen && len(c.repairSample) == 0 {
		t.Fatal("SEGMENT_SEACAST_REBUILT_SEEN is only ever on with the repair sample (decision 1)")
	}
	switch f := os.Getenv("SEGMENT_DAS_FAULT"); f {
	case "":
	case "claim", "hoard", "hoardm":
		if !c.machine || os.Getenv("SEGMENT_FAIL_WITHHOLD_PCT") == "" {
			t.Fatal("SEGMENT_DAS_FAULT needs SEGMENT_SEACAST_DECODE and SEGMENT_FAIL_WITHHOLD_PCT (the drawn set)")
		}
	default:
		t.Fatalf("bad SEGMENT_DAS_FAULT %q (want claim, hoard or hoardm)", f)
	}
	switch v := os.Getenv("SEGMENT_DAS_ROWS_MODE"); v {
	case "", "live":
	case "floors":
		c.rowsFloorsOnly = true
	default:
		t.Fatalf("bad SEGMENT_DAS_ROWS_MODE %q (want live or floors)", v)
	}
	if (c.rowSubnets > 0 || c.reconPct > 0 || c.repairFloor > 0) && os.Getenv("SEGMENT_XC_DUMP_ONLY") == "" && !c.seacast {
		t.Fatal("SEGMENT_DAS_ROW_SUBNETS, SEGMENT_DAS_RECONSTRUCTORS and SEGMENT_DAS_REPAIR_FLOOR resolve the rows network for the dump (SEGMENT_XC_DUMP_ONLY=1) or run it live on SEACAST's path (SEGMENT_SEACAST=1)")
	}
	if c.rowsFloorsOnly && c.rowSubnets == 0 {
		t.Fatal("SEGMENT_DAS_ROWS_MODE=floors needs SEGMENT_DAS_ROW_SUBNETS")
	}
	if (c.reconPct > 0 || c.repairFloor > 0) && c.rowSubnets == 0 {
		t.Fatal("SEGMENT_DAS_RECONSTRUCTORS and SEGMENT_DAS_REPAIR_FLOOR need SEGMENT_DAS_ROW_SUBNETS")
	}
	if c.reconPush > 0 && sidecars {
		t.Fatal("SEGMENT_DAS_RECON_PUSH is the phase arm's source push degree")
	}
	switch v := os.Getenv("SEGMENT_DAS_RECON_ORDER"); v {
	case "", "row":
	case "column":
		c.reconByColumn = true
	default:
		t.Fatalf("bad SEGMENT_DAS_RECON_ORDER %q (want row or column)", v)
	}
	if c.control && c.sidecars {
		t.Fatal("SEGMENT_DAS_CONTROL tampers a cell: the phase arm only")
	}
	if v := os.Getenv("SEGMENT_DAS_VERIFY_US"); v != "" {
		var f, p int
		if n, err := fmt.Sscanf(v, "%d,%d", &f, &p); err != nil || n != 2 || f < 0 || p < 0 {
			t.Fatalf("bad SEGMENT_DAS_VERIFY_US %q (want fixed,per-cell in microseconds)", v)
		}
		c.verifyFixed, c.verifyPerCell = time.Duration(f)*time.Microsecond, time.Duration(p)*time.Microsecond
		if procCost() > 0 {
			t.Fatal("SEGMENT_DAS_VERIFY_US and SEGMENT_PROC_US would both price the check")
		}
	}
	c.verifyWorkers = atoi("SEGMENT_DAS_VERIFY_WORKERS", 4, 1)
	c.verifyBatch = atoi("SEGMENT_DAS_VERIFY_BATCH", 0, 0)
	c.verifyWait = time.Duration(atoi("SEGMENT_DAS_VERIFY_WAIT_US", 0, 0)) * time.Microsecond
	if c.verifyWait > 0 && c.verifyBatch == 0 {
		t.Fatal("SEGMENT_DAS_VERIFY_WAIT_US waits to fill a batch: set SEGMENT_DAS_VERIFY_BATCH")
	}
	c.verifyAdapt = os.Getenv("SEGMENT_DAS_VERIFY_ADAPT") == "1"
	if c.verifyAdapt && c.verifyWait == 0 {
		t.Fatal("SEGMENT_DAS_VERIFY_ADAPT adapts the batching wait: set SEGMENT_DAS_VERIFY_WAIT_US")
	}
	if c.cgc > dasColumns || c.withhold > dasColumns || c.superPct > 100 {
		t.Fatalf("bad column proxy: cgc %d, withhold %d, supernodes %d %% (columns %d)", c.cgc, c.withhold, c.superPct, dasColumns)
	}
	// Every per-block goroutine must be done before the next block resets the counters: the
	// pre-seed and the reconstruction start within the deadline, which the multi-message plan
	// already holds below the gap between blocks.
	if dl := failureDeadline(t); c.preseedDelay >= dl || c.reconDelay+c.reconJitter >= dl {
		t.Fatalf("SEGMENT_DAS_PRESEED_MS %v and SEGMENT_DAS_RECON_MS + _JITTER_MS %v must be below the deadline %v", c.preseedDelay, c.reconDelay+c.reconJitter, dl)
	}
	if v := os.Getenv("SEGMENT_DAS_PRESEED"); v != "" {
		if n, err := fmt.Sscanf(v, "%d,%d", &c.preseedFull, &c.preseedMiss); err != nil || n != 2 ||
			c.preseedFull < 0 || c.preseedMiss < 0 || c.preseedFull+c.preseedMiss > 100 {
			t.Fatalf("bad SEGMENT_DAS_PRESEED %q (want full,miss1 in percent, summing to at most 100)", v)
		}
	}
	if n := params.BeaconConfig().NumberOfCustodyGroups; n != dasColumns {
		t.Fatalf("the column proxy assumes %d custody groups, one column each; the config has %d", dasColumns, n)
	}
	return c
}

// dasNodeID is node i's id in the custody draw: a hash of the seed and the index, standing in for
// the discv5 node id the harness's hosts do not have when the graph is drawn.
func dasNodeID(seed uint64, i int) enode.ID {
	var b [8 + 16]byte
	copy(b[:8], "dasnode1")
	binary.LittleEndian.PutUint64(b[8:], seed)
	binary.LittleEndian.PutUint64(b[16:], uint64(i)) // lint:ignore uintcast -- a node index.
	return enode.ID(sha256.Sum256(b[:]))
}

// dasCustody is das-core's get_custody_groups and compute_columns_for_custody_group for one id:
// the node's custody columns, sorted.
func dasCustody(t *testing.T, id enode.ID, cgc int) []int {
	t.Helper()
	cols, err := dasCustodyOf(id, cgc)
	require.NoError(t, err)
	return cols
}

// dasCustodyOf is dasCustody without the test: the column type's derived interest uses it.
func dasCustodyOf(id enode.ID, cgc int) ([]int, error) {
	groups, err := peerdas.CustodyGroups(id, uint64(cgc)) // lint:ignore uintcast -- at most 128.
	if err != nil {
		return nil, err
	}
	var cols []int
	for _, g := range groups {
		cs, err := peerdas.ComputeColumnsForCustodyGroup(g)
		if err != nil {
			return nil, err
		}
		for _, c := range cs {
			cols = append(cols, int(c)) // lint:ignore uintcast -- a column index below 128.
		}
	}
	sort.Ints(cols)
	return cols, nil
}

// dasColumnRoot is column c's group root in a block.
func dasColumnRoot(blockRoot [32]byte, c int) [32]byte {
	var b [7 + 32 + 4]byte
	copy(b[:7], "das-col")
	copy(b[7:39], blockRoot[:])
	binary.LittleEndian.PutUint32(b[39:], uint32(c)) // lint:ignore uintcast -- a column index below 128.
	return sha256.Sum256(b[:])
}

// dasStubProof is the stub verifier's proof of a cell: what a KZG cell proof is to the cell, a 48-byte
// value binding it to its (block, column, row), here a hash of the prefix that names them and the cell.
// dasSlotOK is level 1's slot check (protocol-v2.md §1's table, the verify row; protocol.md §3's
// validate_chunk; spec f6c19db): a copy whose slot is not its header's is rejected. A cell block's root
// is cellBlockRoot of its header's slot (dasBuild), so the copy names its header's slot exactly when
// its block root is that slot's.
func dasSlotOK(k segKey) bool {
	return k.blockRoot == cellBlockRoot(primitives.Slot(k.slot))
}

func dasStubProof(prefix, cell []byte) []byte {
	h := sha512.New()
	h.Write(prefix)
	h.Write(cell)
	return h.Sum(nil)[:dasProofBytes]
}

// dasBlock is one block's cells: wire bytes per column and row, and the roots.
type dasBlock struct {
	slot      primitives.Slot
	index     int // the block's number in the cell (the path's slot, seacast_window.go)
	blockRoot [32]byte
	roots     [][32]byte // per column
	wire      [][][]byte // [column][row]
	arm       wireArm    // every cell, index column*rows+row; need is a column's row count
	// The whole arm's: each column's sidecar on the wire, and every sidecar, index the column.
	side    [][]byte
	sideArm wireArm
	// The rows (das_rows_test.go, with the rows live): the cells themselves, the rows' map to
	// subnets and roots, the row form of every cell [column][row], and both forms' ids.
	cells          [][][]byte
	rowMap         []int
	rowRoots       [][32]byte
	rowWire        [][][]byte
	rowIDs, colIDs [][]string
}

// msgArm is the arm a variant carries: the sidecars on the whole arm, the cells otherwise.
func (b *dasBlock) msgArm(cfg *dasConfig) wireArm {
	if cfg.sidecars {
		return b.sideArm
	}
	return b.arm
}

// dasCommitment stands in for row r's KZG commitment in a block: 48 bytes that do not compress.
func dasCommitment(blockRoot [32]byte, r int) []byte {
	h := sha512.New()
	h.Write([]byte("das-commitment"))
	h.Write(blockRoot[:])
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(r)) // lint:ignore uintcast -- a row below 2^31.
	h.Write(b[:])
	return h.Sum(nil)[:48]
}

// dasBuild makes block m's cells. Cell data is seeded pseudo-random: cells of an erasure-coded blob
// do not compress, so the gossip encoder's snappy leaves them their size.
func dasBuild(t *testing.T, cfg *dasConfig, m int) *dasBlock {
	t.Helper()
	slot := primitives.Slot(2048)
	if m > 1 {
		slot = primitives.Slot(4096 + m) // lint:ignore uintcast -- m is a small positive message number.
	}
	b := &dasBlock{slot: slot, index: m, blockRoot: cellBlockRoot(slot)}
	b.arm = wireArm{name: fmt.Sprintf("das/%dx%d", dasColumns, cfg.rows), known: make(map[digest]int, dasColumns*cfg.rows), need: cfg.rows}
	enc := encoder.SszNetworkEncoder{}
	b.roots = make([][32]byte, dasColumns)
	b.wire = make([][][]byte, dasColumns)
	var header *ethpb.SignedBeaconBlockHeader
	var commitments, inclusion [][]byte
	if cfg.sidecars {
		b.side = make([][]byte, dasColumns)
		b.sideArm = wireArm{name: fmt.Sprintf("das/%d sidecars of %d", dasColumns, cfg.rows), known: make(map[digest]int, dasColumns), need: 1}
		// The header's body root carries the block root, from which the stub verifier derives the
		// column root; the other roots, the signature and the inclusion proof are bytes of their
		// sizes that do not compress, as the real ones do not, and are not checked.
		filler := func(k, n int) []byte {
			var out []byte
			for len(out) < n {
				out = append(out, dasCommitment(b.blockRoot, -1-k-len(out))...)
			}
			return out[:n]
		}
		header = &ethpb.SignedBeaconBlockHeader{
			Header:    &ethpb.BeaconBlockHeader{Slot: slot, ParentRoot: filler(1000, 32), StateRoot: filler(2000, 32), BodyRoot: bytes.Clone(b.blockRoot[:])},
			Signature: filler(3000, 96),
		}
		for r := range cfg.rows {
			commitments = append(commitments, dasCommitment(b.blockRoot, r))
		}
		for i := range 4 {
			inclusion = append(inclusion, filler(4000+100*i, 32))
		}
	}
	for c := range dasColumns {
		b.roots[c] = dasColumnRoot(b.blockRoot, c)
		b.wire[c] = make([][]byte, cfg.rows)
		var cells, proofs [][]byte
		for r := range cfg.rows {
			rng := rand.New(rand.NewPCG(uint64(m)<<32|uint64(c), uint64(r))) // lint:ignore uintcast -- small indices.
			cell := make([]byte, cfg.cellBytes)
			for i := 0; i < len(cell); i += 8 {
				var w [8]byte
				binary.LittleEndian.PutUint64(w[:], rng.Uint64())
				copy(cell[i:], w[:])
			}
			k := segKey{slot: uint64(slot), blockRoot: b.blockRoot, group: b.roots[c], index: uint32(r)} // lint:ignore uintcast -- a row below 32.
			prefix := k.encode()
			proof := dasStubProof(prefix, cell)
			seg := append(append(append([]byte(nil), prefix...), cell...), proof...)
			var buf bytes.Buffer
			_, err := enc.EncodeGossip(&buf, &ethpb.ExecutionPayloadSegment{Segment: seg})
			require.NoError(t, err)
			w := bytes.Clone(buf.Bytes())
			b.wire[c][r] = w
			b.arm.msgs = append(b.arm.msgs, w)
			b.arm.known[digestOf(w)] = c*cfg.rows + r
			b.arm.total += len(w)
			b.arm.max = max(b.arm.max, len(w))
			cells, proofs = append(cells, cell), append(proofs, proof)
		}
		if cfg.rowSubnets > 0 {
			if b.cells == nil {
				b.cells = make([][][]byte, dasColumns)
			}
			b.cells[c] = cells // the rows' forms are built from them (dasBuildRows)
		}
		if cfg.sidecars {
			sc := &ethpb.DataColumnSidecar{Index: uint64(c), Column: cells, KzgCommitments: commitments, KzgProofs: proofs, // lint:ignore uintcast -- a column below 128.
				SignedBlockHeader: header, KzgCommitmentsInclusionProof: inclusion}
			var buf bytes.Buffer
			_, err := enc.EncodeGossip(&buf, sc)
			require.NoError(t, err)
			w := bytes.Clone(buf.Bytes())
			b.side[c] = w
			b.sideArm.msgs = append(b.sideArm.msgs, w)
			b.sideArm.known[digestOf(w)] = c
			b.sideArm.total += len(w)
			b.sideArm.max = max(b.sideArm.max, len(w))
		}
	}
	return b
}

// dasVerifySidecar is the stub verifier for a sidecar on column c's topic: a DataColumnSidecar of
// column c with a cell of the right length and a stub proof per row, each proof binding its cell
// to the block (the header's body root here) and the column, as dasVerify's does for one cell. It
// stands in for verify_data_column_sidecar and its KZG proofs; the header's signature and the
// inclusion proof are not checked, and the cost is SEGMENT_DAS_VERIFY_US's.
func dasVerifySidecar(data []byte, c, rows, cellBytes int) bool {
	sc := &ethpb.DataColumnSidecar{}
	if err := (encoder.SszNetworkEncoder{}).DecodeGossip(data, sc); err != nil {
		return false
	}
	h := sc.GetSignedBlockHeader().GetHeader()
	if sc.Index != uint64(c) || len(sc.Column) != rows || len(sc.KzgProofs) != rows || h == nil || len(h.BodyRoot) != 32 { // lint:ignore uintcast -- a column below 128.
		return false
	}
	var root [32]byte
	copy(root[:], h.BodyRoot)
	group := dasColumnRoot(root, c)
	for r := range rows {
		k := segKey{slot: uint64(h.Slot), blockRoot: root, group: group, index: uint32(r)} // lint:ignore uintcast -- a row below 2^31.
		if len(sc.Column[r]) != cellBytes || !bytes.Equal(sc.KzgProofs[r], dasStubProof(k.encode(), sc.Column[r])) {
			return false
		}
	}
	return true
}

// dasVerifier is a node's verification CPU under SEGMENT_DAS_VERIFY_US: at most the configured
// workers verify at once, a call costing fixed + per cell × its cells of virtual time. With a batch
// a free worker takes every waiting message whose cells fit (at least one) into one call, as a node
// receiving single cells would; without, each message is its own call, as Prysm checks each gossip
// sidecar. Per block it keeps the CPU time, the calls, the cells and each message's wait from its
// arrival at the validator to the verdict.
type dasVerifier struct {
	cfg    *dasConfig
	mu     sync.Mutex
	queue  []*dasVerifyReq
	queued int // the cells in queue
	// full is closed, and replaced, when a full batch has queued: every worker waiting out the
	// batching wait captured it under mu, so all of them wake.
	full   chan struct{}
	active int
	// inCall is the calls running; under SEGMENT_DAS_VERIFY_ADAPT a call's end also closes full.
	inCall int
	busy   time.Duration
	calls  int
	cells  int
	// largest is the most cells one call took.
	largest int
	waits   []time.Duration
}

// newDasVerifier is a verifier for cfg. Its wake-up channel is made at the first message, inside the
// cell's synctest bubble: a worker waiting on a channel made outside it would not be durably
// blocked, and virtual time would stop.
func newDasVerifier(cfg *dasConfig) *dasVerifier {
	return &dasVerifier{cfg: cfg}
}

type dasVerifyReq struct {
	cells int
	at    time.Time
	done  chan struct{}
}

// verify blocks for the message's verification.
func (v *dasVerifier) verify(cells int) {
	r := &dasVerifyReq{cells: cells, at: time.Now(), done: make(chan struct{})}
	v.mu.Lock()
	if v.full == nil {
		v.full = make(chan struct{})
	}
	v.queue = append(v.queue, r)
	v.queued += cells
	if v.cfg.verifyWait > 0 && v.queued >= v.cfg.verifyBatch {
		close(v.full)
		v.full = make(chan struct{})
	}
	if v.active < v.cfg.verifyWorkers {
		v.active++
		go v.work()
	}
	v.mu.Unlock()
	<-r.done
}

// work is one worker: it takes calls from the queue until the queue is empty, then exits, so no
// goroutine outlives the messages it serves.
func (v *dasVerifier) work() {
	for {
		v.mu.Lock()
		if len(v.queue) == 0 {
			v.active--
			v.mu.Unlock()
			return
		}
		if w := v.cfg.verifyWait; w > 0 && (!v.cfg.verifyAdapt || v.inCall > 0) {
			if age := time.Since(v.queue[0].at); age < w && v.queued < v.cfg.verifyBatch {
				full := v.full
				v.mu.Unlock()
				select {
				case <-time.After(w - age):
				case <-full:
				}
				continue
			}
		}
		n, cells := 1, v.queue[0].cells
		for v.cfg.verifyBatch > 0 && n < len(v.queue) && cells+v.queue[n].cells <= v.cfg.verifyBatch {
			cells += v.queue[n].cells
			n++
		}
		take := append([]*dasVerifyReq(nil), v.queue[:n]...)
		v.queue = v.queue[n:]
		v.queued -= cells
		cost := v.cfg.verifyFixed + time.Duration(cells)*v.cfg.verifyPerCell
		v.busy += cost
		v.calls++
		v.cells += cells
		v.largest = max(v.largest, cells)
		v.inCall++
		v.mu.Unlock()
		time.Sleep(cost)
		now := time.Now()
		v.mu.Lock()
		for _, r := range take {
			v.waits = append(v.waits, now.Sub(r.at))
		}
		v.inCall--
		if v.cfg.verifyAdapt && v.inCall == 0 {
			// The CPU is idle again: a worker waiting out the batching wait starts now.
			close(v.full)
			v.full = make(chan struct{})
		}
		v.mu.Unlock()
		for _, r := range take {
			close(r.done)
		}
	}
}

func (v *dasVerifier) reset() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.busy, v.calls, v.cells, v.largest, v.waits = 0, 0, 0, 0, nil
}

// dasVerify is the stub verifier for column c's topic: the message must be a cell of a block's
// column c, of the right length, with its stub proof. It stands in for
// verify_data_column_sidecar_kzg_proofs per cell, without its cost (SEGMENT_PROC_US prices it) and
// without the commitments' binding to the block.
func dasVerify(data []byte, c, rows, cellBytes int) bool {
	k, ok := segmentPrefixFromGossip(data)
	if !ok || k.index >= uint32(rows) || k.group != dasColumnRoot(k.blockRoot, c) || !dasSlotOK(k) { // lint:ignore uintcast -- rows below 2^31.
		return false
	}
	decoded, err := encoder.DecodeSnappy(data, params.BeaconConfig().MaxPayloadSize)
	if err != nil || len(decoded) != sszBytesFieldOffset+segIDPrefixLen+cellBytes+dasProofBytes {
		return false
	}
	seg := decoded[sszBytesFieldOffset:]
	prefix, cell, proof := seg[:segIDPrefixLen], seg[segIDPrefixLen:segIDPrefixLen+cellBytes], seg[segIDPrefixLen+cellBytes:]
	return bytes.Equal(proof, dasStubProof(prefix, cell))
}

// dasState is the column proxy's live state for a cell.
type dasState struct {
	cfg  *dasConfig
	n    int
	seed uint64
	// custody per node, sorted; node 0 and the supernodes hold every column.
	custody    [][]int
	custodians [][]int // per column, node 0 excluded
	super      []bool
	// preseed per node: 0 none, 1 every blob, 2 every blob but the block's last.
	preseed []int8
	// the graph: links the floor added for custody, for the source and for the repair floor, each
	// added link with its pass (the dump's shape record), and each node-column's custodian links
	// after it (node 0 excluded).
	addedCustody, addedSource, addedSubnet, addedRepair int
	// addedCover is D12's coverage floor's links, coverAdded each sampler's, coverShort the
	// (sampler, column) pairs it left short with no candidate left.
	addedCover, coverShort int
	coverAdded             []int
	shaped                 []xcShapeEdge
	linksPerNodeCol        []int
	// The rows network (dump only): each node's row subnet, -1 for none; the row reconstructors.
	rowSubnet []int
	recon     []bool
	// sampler per node (SEGMENT_DAS_SAMPLERS): interest DECLARED, duty NONE, no custody; sampleDraw
	// its cells per block (newMessage), sampleDoneAt when its last sample arrived (zero while short).
	sampler      []bool
	sampleDraw   [][]pubsub.SampleItem
	sampleDoneAt []time.Duration
	// sampleReports is each sampler's status report as its watcher last read it inside the bubble
	// (at completion or at the deadline): the report runs outside the bubble and cannot ask the
	// router then (memory `report-reads-after-teardown`); links each node's connected peers at the
	// block's publish (arm), for the samples line's reach diagnostic.
	sampleReports [][]pubsub.SampleReport
	// sampleAtHorizon is each sampler's status report read at the horizon (the deadline) on the
	// driver goroutine, inside the bubble (takeHorizon): the statuses at the instant the gate's rule
	// names, which the watcher's snapshot is not (it lands at the sampler's completion or at the
	// run's timeout).
	sampleAtHorizon [][]pubsub.SampleReport
	links           [][]int
	nw              *simNetwork
	// The rows live (das_rows_test.go): per node its subnet's topic and subscription; the block's
	// row roots to rows and rows to subnets; the row verifier's counts; the watcher's feed drops;
	// the deadline's snapshots (the columns complete per node, the store's canonical cells and
	// the cells of the node's own rows), for known answer 7 and the rows line.
	rowTopics              []*pubsub.Topic
	rowSubs                []*pubsub.Subscription
	rootRow                map[string]int
	rowMap                 []int
	rowAccepts, rowRejects atomic.Int64
	feedDropped            atomic.Int64
	colAtHorizon           []map[int]bool
	storeAtHorizon         []int
	rowCellsAtHorizon      []int
	rowMissingReach        [3]int
	// sourceLinks is, per column, the source's links to its custodians: its topic peers there.
	sourceLinks []int
	// per node, column -> topic and subscription; joined is the topic set for the I3 check.
	topics  []map[int]*pubsub.Topic
	subs    []map[int]*pubsub.Subscription
	joined  []map[string]bool
	tracers []*dasTracer
	// pull is SEGMENT_DAS_PULL_TRACE's tracers by node index (daspull_test.go), nil when unset; a
	// node not named has none.
	pull []*dasPullTracer
	// verifiers per node when verification is priced, nil when it is free.
	verifiers []*dasVerifier
	block     *dasBlock
	wg        *sync.WaitGroup
	// per message
	mu                       sync.Mutex
	colAt                    []map[int]time.Duration // per node, column -> completion after publish
	start                    time.Time
	accepts                  atomic.Int64
	rejects                  atomic.Int64
	misroute                 atomic.Int64
	preseedCells, reconCells atomic.Int64
	// machQueue is the writers' dispatch drops summed over every node's queues at the horizon
	// (cancelled, projected), under part 4's machine: read inside the bubble (diagnostic).
	machQueue [2]int64
	// ka7bWithheld is, per fault (honest, faulty), the withheld custody cells the stores hold at the
	// horizon by provenance (from the network, rebuilt here, published here) and all of them (index
	// 3): known answer 7b's instrument in both arms (das_rows_test.go's ka7bLine).
	ka7bWithheld [2][4]int
	// ka7bPairs is known answer 7b's custody pairs whole at the horizon and all of them, per fault
	// (honest, faulty) and cohort (ordinary, reconstructors, supernodes), in both arms.
	ka7bPairs [2][3][2]int
	// machAt is the path's counters summed at the horizon, in the bubble, with the stub decodes and
	// the proxy's submitted cells at that instant: machineLine reads them.
	machAt                     *pubsub.SeacastCounters
	machAtDecodes, machAtRecon int64
	machAtBy                   [4]int64
	// ka12 is the machine's events per subnet, kind and class this block; ka12At their snapshot at
	// the horizon (das_order_test.go, known answer 12).
	ka12Mu sync.Mutex
	ka12   map[ka12Key]int
	ka12At map[ka12Key]int
	// verdicts is the probe's verdicts this block (WithSeacastProbeVerdicts, protocol-v2 §4.6's R5),
	// by the claimant's class and the outcome; verdictsAt their snapshot at the horizon, under ka12Mu.
	verdicts, verdictsAt *[2][2]int
	// decodes counts the row type's stub decodes under part 4's machine (das_rows_test.go).
	decodes atomic.Int64
	// decodesBy is the stub decodes by the decoding node's role in the row (das_rows_test.go's
	// decodeRole): a supernode, a reconstructor of its own row, a member of the row's subnet with a
	// third phase, and none of these (a decode no duty authorises:
	// want 0).
	decodesBy [4]atomic.Int64
	// faulty is the nodes drawn for SEGMENT_DAS_FAULT (the withholders' draw, the toy's set).
	faulty    map[int]bool
	reconRows atomic.Int64
	reconBy   map[int]bool
	// superRows is each supernode's cells held per row, as its watcher last saw them (diagnostic).
	superRows map[int][]int
	// fromLocal and fromGossip are, per node, the cells first acquired from its own publication
	// (mempool or reconstruction) and from a peer.
	fromLocal, fromGossip []atomic.Int64
	reconFirst, reconLast time.Duration
	// trace is SEGMENT_DAS_TRACE's record, nil without it; peerIdx maps a host to its node index.
	trace   *dasTrace
	peerIdx map[peer.ID]int
	// stores are the nodes' cell stores on the path, one per block: the map store, or with the
	// rows live the store under both axes (das_rows_test.go).
	stores []dasStore
	// seacastCtrs are the path's counters per node (the reporting path: by population at the
	// horizon); seacastAt is their snapshot at the horizon, with its instant.
	seacastCtrs []pubsub.SeacastCounters
	seacastAt   []seacastSnap
	horizonAt   time.Duration
	// rootCol maps the block's column roots to their columns (the derived interest).
	rootCol map[string]int
	// rootSlot maps every block's column roots to the block's number, the path's slot (the live
	// window, seacast_window.go): never cleared within a cell, a window's worth of groups by name.
	rootSlot map[string]uint64
	// The payload beside the columns (SEGMENT_DAS_PAYLOAD): the message's segmented arm and, per
	// node, its completion after publish (zero while incomplete).
	payloadArm wireArm
	payloadAt  []time.Duration
	// payloadRxAtComp is, per node, the payload's bytes received when its columns completed: the
	// driver's rxAtComp counts every topic's data, and the columns' copies leave the payload's out.
	payloadRxAtComp []int64
	// payloadHeld is, per node, the payload's segments held so far (the watcher's count), for the
	// incomplete nodes' diagnostic; uplinks the nodes' uplinks, as the variant built them.
	payloadHeld []atomic.Int64
	uplinks     []int
	// payloadMesh is, per node, the segment topic's mesh size at the block's publish (the report
	// runs after the unsubscribe has pruned every mesh, so it cannot read the tracers then).
	payloadMesh []int
	// payloadMeshPeers is that mesh's peers per node at the publish, for the hops from the source
	// and the short nodes' short neighbours.
	payloadMeshPeers [][]peer.ID
	// geo is the cell's latency model, for the short nodes' mean one-way delay to their mesh peers.
	geo cellGeo
}

// dasColumnType is the column object type on SEACAST's path (pubsub.ObjectType): its topics are
// the column topics, its push budget the node's own (the fast class's where it applies), and it
// pushes eagerly, as tier 4 does. The lookups the later parts need come with them.
type dasColumnType struct {
	degree   int
	rows     int
	announce pubsub.AnnounceExtra
	// store is the node's cell store, one per block (the type's store: filled at ACCEPT and with
	// the node's own cells, asked when the message cache has let a cell go).
	store dasStore
	// d is the cell's state: the block's column roots for the derived interest.
	d *dasState
}

func (*dasColumnType) Name() string { return "columns" }

// dasSeacastAnnounce is SEGMENT_SEACAST_ANNOUNCE, the column type's announce width (protocol-v2.md
// §6.3's ANNOUNCE_EXTRA): sample (the default: the heartbeat's gossip as the phase path's, the
// width every path cell ran with through parts 1 and 1b, kept until the ALL_JOINED
// comparison is read), all (the toy's table for
// columns: every forwarded cell offered at once to every joined peer of its topic, no heartbeat
// gossip on the path's topics), none. A gate cell names its width explicitly.
func dasSeacastAnnounce() pubsub.AnnounceExtra {
	switch v := os.Getenv("SEGMENT_SEACAST_ANNOUNCE"); v {
	case "", "sample":
		return pubsub.AnnounceSample
	case "all":
		return pubsub.AnnounceAllJoined
	case "none":
		return pubsub.AnnounceNone
	default:
		panic(fmt.Sprintf("bad SEGMENT_SEACAST_ANNOUNCE %q (want all, sample or none)", v))
	}
}

func (c *dasColumnType) Params() pubsub.TypeParams {
	cfg := c.d.cfg
	return pubsub.TypeParams{AnnounceExtra: c.announce, Eager: true, RNode: c.degree,
		RouteHops: uint8(cfg.routeHops), ForwardLimit: cfg.forwardLimit, ServeLimit: cfg.serveLimit, // lint:ignore uintcast -- a small hop count.
		SampleRetry: cfg.sampleRetry, SampleRetry2: cfg.sampleRetry2, SampleOutstanding: cfg.sampleOutstanding,
		// Part 4's repair into the columns (§4.6, REPAIR_TO and REPAIR_BUDGET; off unless set).
		RepairBudget: cfg.repairBudget, RepairOfferKeepers: cfg.repairTo == "keepers", RepairOfferAll: cfg.repairTo == "offer"}
}

// HeaderKnown is the gate (§4.2): the harness's blocks validate the header before any cell
// installs (the declared experimental ordering), so a column's gate is open from the start.
func (*dasColumnType) HeaderKnown(string) bool { return true }

// IndexCount is a column's cells: the block's rows.
func (c *dasColumnType) IndexCount(string) int { return c.rows }

// Store is the node's cell store.
func (c *dasColumnType) Store() pubsub.CellStore { return c.store }

// SlotOf is the block's number for one of its column roots (the path's slot; the live window).
// ChunkSlot is the slot a cell's copy names, from its structured id (pubsub.ChunkSlotter; protocol.md
// §4.2's f.slot): what waits for a root that never installs goes when it leaves the live window.
func (*dasColumnType) ChunkSlot(mid string) (uint64, bool) {
	k, ok := segIDKey(mid)
	return k.slot, ok
}

func (c *dasColumnType) SlotOf(root string) (uint64, bool) {
	c.d.mu.Lock()
	s, ok := c.d.rootSlot[root]
	c.d.mu.Unlock()
	return s, ok
}

// TopicOf places a column root on its topic from the root alone (ObjectType, §7's rendezvous): a
// WANT may name the root before any cell reached the node (a sampler's at block arrival, a routed
// request at a forwarder). Router goroutine; the block's roots are set in newMessage.
func (c *dasColumnType) TopicOf(root string) (string, bool) {
	c.d.mu.Lock()
	col, ok := c.d.rootCol[root]
	c.d.mu.Unlock()
	if !ok {
		return "", false
	}
	return dasTopic(col), true
}

// Threshold is K: nothing is coded across a column's cells, so every index is needed (§1.1's
// table, K = N) and the window projects nothing of a column (§4.9).
func (c *dasColumnType) Threshold(string) int { return c.rows }

// Cross is the cell's row pair, index r of column c being index c of row r (§1.1, R4), with the
// row form's id, when the row type runs beside the columns (das_rows_test.go); none otherwise,
// so the fill stays the column's alone.
func (c *dasColumnType) Cross(root string, index uint32) (pubsub.GroupIndex, string, bool) {
	if !c.d.cfg.rowsLive() {
		return pubsub.GroupIndex{}, "", false
	}
	return c.d.crossOfColumn(root, index)
}

// Family is the column's index (§1.1's table): the relation key, one topic per column.
func (c *dasColumnType) Family(root string) string {
	c.d.mu.Lock()
	col, ok := c.d.rootCol[root]
	c.d.mu.Unlock()
	if !ok {
		return ""
	}
	return strconv.Itoa(col)
}

// DerivedInterest is the column's rule (§1.2's table): all of the column if it is in
// get_custody_groups(node_id, custody_count), else none.
func (c *dasColumnType) DerivedInterest(root string, id pubsub.NodeID, j pubsub.Join) ([]uint32, bool) {
	c.d.mu.Lock()
	col, ok := c.d.rootCol[root]
	c.d.mu.Unlock()
	if !ok || j.CustodyCount == 0 {
		return nil, false
	}
	cols, err := dasCustodyOf(enode.ID(id), int(j.CustodyCount)) // lint:ignore uintcast -- at most 128.
	if err != nil {
		return nil, false
	}
	return nil, slices.Contains(cols, col)
}

// dasRoles is the role table from the cell's assignment, out of band and trusted: the source (ALL,
// FORWARD) on the columns; a supernode a custodian of every column (DERIVED, FORWARD, custody count
// every group); every other node (DERIVED, FORWARD) with the cell's custody count; node ids the
// custody draw's.
type dasRoles struct{ d *dasState }

func (r dasRoles) JoinOf(p peer.ID, T pubsub.ObjectType) (pubsub.Join, bool) {
	i, ok := r.d.peerIdx[p]
	if !ok {
		return pubsub.Join{}, false
	}
	if T.Name() == "rows" {
		// The row type (das_rows_test.go): the source and the samplers DECLARED, NONE (no row
		// duty, as the toy's); every member of a subnet DERIVED, FORWARD; a node of no subnet none.
		switch {
		case i == 0 || r.d.sampler[i]:
			return pubsub.Join{Interest: pubsub.InterestDeclared, Duty: pubsub.DutyNone}, true
		case r.d.rowSubnet[i] >= 0:
			return pubsub.Join{Interest: pubsub.InterestDerived, Duty: pubsub.DutyForward}, true
		}
		return pubsub.Join{}, false
	}
	if T.Name() != "columns" {
		return pubsub.Join{}, false
	}
	switch {
	case i == 0:
		return pubsub.Join{Interest: pubsub.InterestAll, Duty: pubsub.DutyForward}, true
	case r.d.sampler[i]:
		return pubsub.Join{Interest: pubsub.InterestDeclared, Duty: pubsub.DutyNone}, true // a sampler (§1.2, §4.10)
	case r.d.super[i]:
		return pubsub.Join{Interest: pubsub.InterestDerived, CustodyCount: dasColumns, Duty: pubsub.DutyForward}, true
	case r.d.recon != nil && r.d.recon[i]:
		// A row reconstructor custodies 64 columns (its draw, newDasState) and declares them; the
		// base count here misnamed its custody.
		return pubsub.Join{Interest: pubsub.InterestDerived, CustodyCount: uint64(len(r.d.custody[i])), Duty: pubsub.DutyForward}, true // lint:ignore uintcast -- at most 128.
	}
	return pubsub.Join{Interest: pubsub.InterestDerived, CustodyCount: uint64(r.d.cfg.cgc), Duty: pubsub.DutyForward}, true // lint:ignore uintcast -- at most 128.
}

func (r dasRoles) NodeIDOf(p peer.ID) (pubsub.NodeID, bool) {
	i, ok := r.d.peerIdx[p]
	if !ok {
		return pubsub.NodeID{}, false
	}
	return pubsub.NodeID(dasNodeID(r.d.seed, i)), true
}
func (*dasColumnType) Topics() []string {
	out := make([]string, dasColumns)
	for c := range out {
		out[c] = dasTopic(c)
	}
	return out
}

// seacastOpts is the path's options for node i with push degree r: the column type on it, with
// the shared counters and the node's store. The caller's phase matcher must exclude the column
// topics (q6_mesh_test.go).
func (d *dasState) seacastOpts(i, r int) []pubsub.Option {
	d.mu.Lock()
	if d.stores == nil {
		d.stores = make([]dasStore, d.n)
	}
	if d.stores[i] == nil {
		if d.cfg.rowsLive() {
			d.stores[i] = newDasCellStore(d, i)
		} else {
			d.stores[i] = pubsub.NewMapCellStore()
		}
	}
	st := d.stores[i]
	if d.seacastCtrs == nil {
		d.seacastCtrs = make([]pubsub.SeacastCounters, d.n)
	}
	d.mu.Unlock()
	types := []pubsub.ObjectType{&dasColumnType{degree: r, rows: d.cfg.rows, store: st, d: d, announce: dasSeacastAnnounce()}}
	if d.cfg.rowsLive() {
		types = append(types, &dasRowType{d: d, store: st, idx: i}) // the row type on the same store
	}
	opts := []pubsub.Option{pubsub.WithSeacast(types, &d.seacastCtrs[i]),
		pubsub.WithSeacastLimits(pubsub.SeacastLimits{PendingPerPeer: pubsub.DefaultSeacastLimits.PendingPerPeer, LiveWindow: d.cfg.seacastWindow,
			BaseCustody: uint64(d.cfg.cgc), FullCustody: dasColumns}), // lint:ignore uintcast -- at most 128: the base custody count, above which a peer is of high custody; a keeper of every row custodies every column.
		pubsub.WithSeacastRoles(dasRoles{d: d})}
	if d.cfg.joinPush {
		opts = append(opts, pubsub.WithSeacastJoinPush()) // part 6
	}
	if d.cfg.machine {
		opts = append(opts, pubsub.WithSeacastMachine()) // part 4 (das_rows_test.go's row type carries the duties)
		if d.cfg.rowsLive() {
			opts = append(opts, pubsub.WithSeacastEvents(func(k pubsub.SeacastEvent, root string) { d.noteMachineEvent(i, k, root) }))
			opts = append(opts, pubsub.WithSeacastProbeVerdicts(func(root string, claimant peer.ID, passed bool) { d.noteVerdict(root, claimant, passed) }))
		}
		if d.cfg.rebuiltSeen {
			opts = append(opts, pubsub.WithSeacastRebuiltSeen())
		}
	}
	// SEGMENT_DAS_FAULT=claim|hoard|hoardm with SEGMENT_FAIL_WITHHOLD_PCT=<pct>: the toy's faults on the
	// harness's drawn set (the toy's scenario_fail_select), under the machine (seacast_fault.go). A
	// liar also withholds (topology_test.go); a hoarder does not.
	if f := os.Getenv("SEGMENT_DAS_FAULT"); f != "" && d.cfg.machine && d.faulty[i] {
		opts = append(opts, pubsub.WithSeacastFault(f))
	}
	return opts
}

// seacastSnap is one node's path counters read at an instant (the horizon).
type seacastSnap struct {
	arrived, own, accepted, rejected, pending, announced, dupAcked, stored, served, wantsSent, admitted, writeBytes, holdingsV4, wantsV4 int64
}

func (d *dasState) seacastSnapOf(i int) seacastSnap {
	c := &d.seacastCtrs[i]
	return seacastSnap{arrived: c.Arrived.Load(), own: c.Own.Load(), accepted: c.Accepted.Load(), rejected: c.Rejected.Load(), pending: c.Pending.Load(),
		announced: c.HoldingsSent.Load(), dupAcked: c.DupAcked.Load(), stored: c.Stored.Load(), served: c.ServedFromStore.Load(), wantsSent: c.WantsSent.Load(),
		admitted: c.AdmittedByWant.Load(), writeBytes: c.WriteBytes.Load(), holdingsV4: c.HoldingsV4.Load(), wantsV4: c.WantsV4.Load()}
}

// seacastTotal sums the per-node counters into one, for the summary line: every atomic field of
// the counters, by reflection as the fork's Reset walks them, so a counter added with a part is
// summed without a list to extend (part 2's were missing from the list this replaces).
func (d *dasState) seacastTotal() *pubsub.SeacastCounters {
	var t pubsub.SeacastCounters
	tv := reflect.ValueOf(&t).Elem()
	for i := range d.seacastCtrs {
		cv := reflect.ValueOf(&d.seacastCtrs[i]).Elem()
		for f := 0; f < cv.NumField(); f++ {
			src, ok := cv.Field(f).Addr().Interface().(*atomic.Int64)
			if !ok {
				continue
			}
			tv.Field(f).Addr().Interface().(*atomic.Int64).Add(src.Load())
		}
	}
	return &t
}

// takeHorizon snapshots every node's path counters at the horizon (in the bubble, at the deadline):
// the DAS reporting path, read per population by horizonLines after the run.
func (d *dasState) takeHorizon(at time.Duration) {
	if !d.cfg.seacast {
		return
	}
	snaps := make([]seacastSnap, d.n)
	for i := range snaps {
		snaps[i] = d.seacastSnapOf(i)
	}
	// The samplers' statuses at this instant, each a round trip through its router's eval loop
	// (never under d.mu, which the router's callbacks take): the gate's rule reads the samplers at
	// the deadline, and the watchers' snapshots land at completion or at the run's timeout.
	var samples [][]pubsub.SampleReport
	if d.cfg.samplersPct > 0 && d.nw != nil {
		d.mu.Lock()
		b := d.block
		d.mu.Unlock()
		if b != nil {
			slot := d.rootSlot[string(b.roots[0][:])]
			samples = make([][]pubsub.SampleReport, d.n)
			for i := 1; i < d.n && i < len(d.nw.Pubsubs); i++ {
				if d.sampler[i] {
					samples[i] = d.nw.Pubsubs[i].SeacastSampleStatus(slot)
				}
			}
		}
	}
	// The deadline's snapshots for the rows and known answer 7 (das_rows_test.go): the columns
	// complete per node, the store's canonical cells, and the cells of the node's own rows.
	colsAt, storeAt, rowCellsAt := d.snapshotRows()
	if d.cfg.machine && d.nw != nil {
		var q [2]int64
		for i := range d.nw.Pubsubs {
			for _, s := range d.nw.Pubsubs[i].OutboundStats() {
				q[0] += s.Cancelled
				q[1] += s.Projected
			}
		}
		d.machQueue = q
		d.machAt, d.machAtDecodes, d.machAtRecon = d.seacastTotal(), d.decodes.Load(), d.reconCells.Load()
		for k := range d.decodesBy {
			d.machAtBy[k] = d.decodesBy[k].Load()
		}
		d.ka12At = d.ka12Snapshot()
		d.verdictsAt = d.verdictsSnapshot()
	}
	d.mu.Lock()
	d.seacastAt, d.horizonAt = snaps, at
	d.sampleAtHorizon = samples
	d.colAtHorizon, d.storeAtHorizon, d.rowCellsAtHorizon = colsAt, storeAt, rowCellsAt
	d.mu.Unlock()
}

// horizonLines is the path at the horizon by population: the source, the supernodes, the other
// custodians; admission, write, arrival and acceptance apart, the WANT kinds apart (repair modes
// come with the parts that have them).
func (d *dasState) horizonLines() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seacastAt == nil {
		return nil
	}
	pops := []struct {
		name string
		in   func(i int) bool
	}{
		{"source", func(i int) bool { return i == 0 }},
		{"supernodes", func(i int) bool { return i > 0 && d.super[i] }},
		{"custodians", func(i int) bool { return i > 0 && !d.super[i] }},
	}
	var out []string
	for _, pop := range pops {
		var s seacastSnap
		n := 0
		for i := range d.seacastAt {
			if !pop.in(i) {
				continue
			}
			c := d.seacastAt[i]
			n++
			s.arrived += c.arrived
			s.own += c.own
			s.accepted += c.accepted
			s.rejected += c.rejected
			s.pending += c.pending
			s.announced += c.announced
			s.dupAcked += c.dupAcked
			s.stored += c.stored
			s.served += c.served
			s.wantsSent += c.wantsSent
			s.admitted += c.admitted
			s.writeBytes += c.writeBytes
			s.holdingsV4 += c.holdingsV4
			s.wantsV4 += c.wantsV4
		}
		if n == 0 {
			continue
		}
		per := func(x int64) int64 { return x / int64(n) }
		// The labels say what is measured: "Publish dispatched" is the bytes of the RPCs Publish
		// handed to the queues on the path's topics (IWANT answers and holdings sent apart are not
		// in it; the queue may still filter a frame); "holdings attempted" is the fills whose
		// holding was sent for, not the emissions; "duplicates acknowledged" counts at the send.
		out = append(out, fmt.Sprintf("seacast@%dms [%s %d] per node: admission: %d pending, %d admitted by WANT, %d WANTs sent; Publish dispatched %dB on the path's topics; arrival %d from peers, %d own; acceptance %d accepted, %d rejected, %d holdings attempted, %d duplicates acknowledged, %d filed, %d served from the store; the wire: %d v4 holdings absorbed, %d v4 WANTs",
			d.horizonAt.Milliseconds(), pop.name, n, per(s.pending), per(s.admitted), per(s.wantsSent), per(s.writeBytes), per(s.arrived), per(s.own), per(s.accepted), per(s.rejected), per(s.announced), per(s.dupAcked), per(s.stored), per(s.served), per(s.holdingsV4), per(s.wantsV4)))
	}
	return out
}

// dasTrace records, per block, each node's first copy of each message as its validator saw it: the
// entry (the copy's arrival, pubsub's queue being free of virtual time), the verdict (after the
// priced check), and the node it came from (itself for its own publication). A node forwards a
// message only after its verdict, so a node's last message, its sender's record of the same
// message and so on back to the publication are the chain that set its completion: each hop's
// check (verdict less entry) and the rest (entry less the sender's verdict: the sender's queue and
// scheduling, the wire, the latency). Reconstructions are kept apart, with their time and size.
type dasTrace struct {
	mu    sync.Mutex
	start time.Time
	recs  []dasTraceRec
	recon []dasTraceRecon
}

type dasTraceRec struct {
	node, from  int32
	col, row    int16 // row -1: a sidecar, every row
	at, verdict time.Duration
}

type dasTraceRecon struct {
	node        int
	at          time.Duration
	rows, cells int
}

func (tr *dasTrace) add(node, from, col, row int, at, verdict time.Time) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.recs = append(tr.recs, dasTraceRec{node: int32(node), from: int32(from), col: int16(col), row: int16(row), // lint:ignore uintcast -- node indices and a column and row below 2^15.
		at: at.Sub(tr.start), verdict: verdict.Sub(tr.start)})
}

// dump writes the block's trace, gzip'd, one record a line, times in µs after the publish:
//
//	n node super preseed custody   (custody comma-separated)
//	u node col row from at verdict (row -1: a sidecar)
//	r node at rows cells           (a supernode's reconstruction)
//	c node col at                  (the node completed the column)
func (d *dasState) dumpTrace(msg int) error {
	tr := d.trace
	tr.mu.Lock()
	defer tr.mu.Unlock()
	f, err := os.Create(fmt.Sprintf("%s.m%d.tsv.gz", d.cfg.trace, msg))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }() // the early returns below; the Close at the end reports its error
	zw := gzip.NewWriter(f)
	w := bufio.NewWriter(zw)
	us := func(x time.Duration) int64 { return x.Microseconds() }
	var werr error // the first write error, returned after the loops
	write := func(format string, a ...any) {
		if werr == nil {
			_, werr = fmt.Fprintf(w, format, a...)
		}
	}
	write("# das trace: seed %d block %d n %d sidecars %v rows %d withhold %d verify %v+%v batch %d wait %v; times in µs after the publish\n",
		d.seed, msg, d.n, d.cfg.sidecars, d.cfg.rows, d.cfg.withhold, d.cfg.verifyFixed, d.cfg.verifyPerCell, d.cfg.verifyBatch, d.cfg.verifyWait)
	for i := range d.n {
		cs := make([]string, len(d.custody[i]))
		for k, c := range d.custody[i] {
			cs[k] = strconv.Itoa(c)
		}
		sup := 0
		if d.super[i] {
			sup = 1
		}
		write("n %d %d %d %s\n", i, sup, d.preseed[i], strings.Join(cs, ","))
	}
	for _, r := range tr.recs {
		write("u %d %d %d %d %d %d\n", r.node, r.col, r.row, r.from, us(r.at), us(r.verdict))
	}
	for _, r := range tr.recon {
		write("r %d %d %d %d\n", r.node, us(r.at), r.rows, r.cells)
	}
	for i, m := range d.colAt {
		for c, at := range m {
			write("c %d %d %d\n", i, c, us(at))
		}
	}
	if werr != nil {
		return werr
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return f.Close()
}

// newDasState draws custody, supernodes and pre-seeding for an n-node cell at seed.
func newDasState(t *testing.T, cfg *dasConfig, n int, seed uint64) *dasState {
	t.Helper()
	startMemoryWatch()
	d := &dasState{cfg: cfg, n: n, seed: seed, custody: make([][]int, n), super: make([]bool, n), preseed: make([]int8, n),
		fromLocal: make([]atomic.Int64, n), fromGossip: make([]atomic.Int64, n)}
	if os.Getenv("SEGMENT_DAS_FAULT") != "" {
		d.faulty = failWithholdSet(t, n) // the toy's scenario_fail_select: the harness's drawn set
	}
	all := make([]int, dasColumns)
	for c := range all {
		all[c] = c
	}
	nSuper := 0
	if cfg.superPct > 0 {
		// meshLinkCounts' formula, so that with SEGMENT_DATACENTER_PCT at the same share the
		// supernodes are exactly the datacenter block.
		nSuper = max(1, cfg.superPct*(n-1)/100)
	}
	for i := range n {
		if i == 0 || i <= nSuper {
			d.custody[i] = all
			d.super[i] = i > 0
			continue
		}
		d.custody[i] = dasCustody(t, dasNodeID(seed, i), cfg.cgc)
	}
	// The rows network (dump only): a row subnet per node but the source, and the reconstructors,
	// a seeded rank of the nodes that are neither the source nor supernodes, on a domain of its
	// own, each custodying 64 columns (EIP-8371's reconstructors; the toy's --reconstructors).
	d.rowSubnet = make([]int, n)
	d.recon = make([]bool, n)
	for i := range n {
		d.rowSubnet[i] = -1
		if i > 0 && cfg.rowSubnets > 0 {
			d.rowSubnet[i] = dasRowSubnet(dasNodeID(seed, i), cfg.rowSubnets)
		}
	}
	if cfg.reconPct > 0 {
		var pool []int
		for i := nSuper + 1; i < n; i++ {
			pool = append(pool, i)
		}
		s := geoMix(seed ^ 0x5EC0_4EC0_4EC0_4EC0)
		sort.Slice(pool, func(a, b int) bool { return geoMix(s^uint64(pool[a])) > geoMix(s^uint64(pool[b])) }) // lint:ignore uintcast -- node indices.
		k := max(1, (cfg.reconPct*(n-1)+50)/100)
		for _, i := range pool[:min(k, len(pool))] {
			d.recon[i] = true
			d.custody[i] = dasCustody(t, dasNodeID(seed, i), 64)
		}
	}
	// The samplers (SEGMENT_DAS_SAMPLERS): the toy's count, max(1, (pct · (n − 1) + 50) / 100), a
	// seeded rank on its own domain of the nodes that are neither the source nor supernodes nor
	// reconstructors; they custody nothing (interest DECLARED, duty NONE) and draw their samples
	// per block (newMessage).
	d.sampler = make([]bool, n)
	if cfg.samplersPct > 0 {
		var pool []int
		for i := 1; i < n; i++ {
			if !d.super[i] && !d.recon[i] {
				pool = append(pool, i)
			}
		}
		s := geoMix(seed ^ 0x5A4D_5A4D_5A4D_5A4D)
		sort.Slice(pool, func(a, b int) bool { return geoMix(s^uint64(pool[a])) > geoMix(s^uint64(pool[b])) }) // lint:ignore uintcast -- node indices.
		k := max(1, (cfg.samplersPct*(n-1)+50)/100)
		for _, i := range pool[:min(k, len(pool))] {
			d.sampler[i] = true
			d.custody[i] = nil
		}
	}
	d.custodians = make([][]int, dasColumns)
	for i := 1; i < n; i++ {
		for _, c := range d.custody[i] {
			d.custodians[c] = append(d.custodians[c], i)
		}
	}
	if cfg.trace != "" {
		d.trace = &dasTrace{}
	}
	if cfg.verifies() {
		d.verifiers = make([]*dasVerifier, n)
		for i := range d.verifiers {
			d.verifiers[i] = newDasVerifier(cfg)
		}
	}
	// Pre-seeding by a seeded rank of the other nodes, on a domain of its own.
	if cfg.preseedFull+cfg.preseedMiss > 0 {
		order := make([]int, 0, n-1)
		for i := 1; i < n; i++ {
			order = append(order, i)
		}
		s := geoMix(seed ^ 0xDA5DA5DA5DA5DA5D)
		sort.Slice(order, func(a, b int) bool { return geoMix(s^uint64(order[a])) > geoMix(s^uint64(order[b])) }) // lint:ignore uintcast -- node indices.
		full := (cfg.preseedFull*(n-1) + 50) / 100
		miss := (cfg.preseedMiss*(n-1) + 50) / 100
		for k, i := range order {
			switch {
			case k < full:
				d.preseed[i] = 1
			case k < full+miss:
				d.preseed[i] = 2
			}
		}
	}
	return d
}

// shape adds the links subnet peer search would: in a seeded order each node other than the
// source adds custodian links for each of its columns until it has cfg.floor of them or all there
// are, then the source until it has cfg.sourceFloor for every column (the toy's custody_topology).
func (d *dasState) shape(edges []edge) []edge {
	// The samplers leave the row subnets before the floors are drawn (d8): a sampler is in no
	// family (DECLARED, NONE on both types), as the toy assigns it none.
	for i := range d.n {
		if d.sampler != nil && d.sampler[i] {
			d.rowSubnet[i] = -1
		}
	}
	conns := make([]map[int]bool, d.n)
	for i := range conns {
		conns[i] = map[int]bool{}
	}
	for _, e := range edges {
		conns[e.A][e.B], conns[e.B][e.A] = true, true
	}
	isCust := func(u, c int) bool { _, ok := slices.BinarySearch(d.custody[u], c); return ok }
	rng := rand.New(rand.NewPCG(d.seed, 0xDA5F100D))
	link := func(a, b int, pass string) {
		conns[a][b], conns[b][a] = true, true
		edges = append(edges, newEdge(a, b))
		d.shaped = append(d.shaped, xcShapeEdge{A: min(a, b), B: max(a, b), Pass: pass})
	}
	order := rng.Perm(d.n - 1)
	for _, o := range order {
		v := o + 1
		for _, c := range d.custody[v] {
			have := 0
			var pool []int
			for _, u := range d.custodians[c] {
				switch {
				case u == v:
				case conns[v][u]:
					have++
				default:
					pool = append(pool, u)
				}
			}
			need := min(d.cfg.floor, len(d.custodians[c])-1) - have
			rng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
			for k := 0; k < need && k < len(pool); k++ {
				link(v, pool[k], "custody_floor")
				d.addedCustody++
			}
		}
	}
	for c := range dasColumns {
		have := 0
		var pool []int
		for _, u := range d.custodians[c] {
			if conns[0][u] {
				have++
			} else {
				pool = append(pool, u)
			}
		}
		need := min(d.cfg.sourceFloor, len(d.custodians[c])) - have
		rng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
		for k := 0; k < need && k < len(pool); k++ {
			link(0, pool[k], "source_fanout")
			d.addedSource++
		}
	}
	// The subnet floor (dump only, the toy's family_topology over the row subnets, as peer search
	// for subnet coverage does): each row member, in a seeded order, adds fellow members of its
	// subnet until it has cfg.floor of them, or all there are; the source is in no subnet. Drawn
	// from a generator of its own, after the custody floor and the source's fanout, so that with
	// reconstructors at 0 those two passes draw what a cell without rows draws.
	if d.cfg.rowSubnets > 0 {
		members := make([][]int, d.cfg.rowSubnets)
		for v := 1; v < d.n; v++ {
			if s := d.rowSubnet[v]; s >= 0 {
				members[s] = append(members[s], v)
			}
		}
		srng := rand.New(rand.NewPCG(d.seed, 0xDA5_5B4E7))
		order := srng.Perm(d.n - 1)
		for _, o := range order {
			v := o + 1
			s := d.rowSubnet[v]
			if s < 0 {
				continue
			}
			have := 0
			var pool []int
			for _, u := range members[s] {
				switch {
				case u == v:
				case conns[v][u]:
					have++
				default:
					pool = append(pool, u)
				}
			}
			need := min(d.cfg.floor, len(members[s])-1) - have
			srng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
			for k := 0; k < need && k < len(pool); k++ {
				link(v, pool[k], "subnet_floor")
				d.addedSubnet++
			}
		}
	}
	// The repair floor (dump only, the toy's custody_topology rule): each row member, in index
	// order, adds custodian links for every column it does not custody until it has the floor of
	// them, or all there are; drawn from a generator of its own after the other passes.
	if d.cfg.repairFloor > 0 {
		rrng := rand.New(rand.NewPCG(d.seed, 0xDA54EFA12))
		for v := 1; v < d.n; v++ {
			if d.rowSubnet[v] < 0 {
				continue
			}
			for c := range dasColumns {
				if isCust(v, c) {
					continue
				}
				have := 0
				var pool []int
				for _, u := range d.custodians[c] {
					switch {
					case u == v:
					case conns[v][u]:
						have++
					default:
						pool = append(pool, u)
					}
				}
				need := min(d.cfg.repairFloor, len(d.custodians[c])) - have
				rrng.Shuffle(len(pool), func(a, b int) { pool[a], pool[b] = pool[b], pool[a] })
				for k := 0; k < need && k < len(pool); k++ {
					link(v, pool[k], "repair_floor")
					d.addedRepair++
				}
			}
		}
	}
	d.coverFloor(conns, link)
	for v := 1; v < d.n; v++ {
		for _, c := range d.custody[v] {
			k := 0
			for u := range conns[v] {
				if u != 0 && isCust(u, c) {
					k++
				}
			}
			d.linksPerNodeCol = append(d.linksPerNodeCol, k)
		}
	}
	d.sourceLinks = make([]int, dasColumns)
	for u := range conns[0] {
		for _, c := range d.custody[u] {
			d.sourceLinks[c]++
		}
	}
	return edges
}

// coverCounted is §1.3's counted: the columns still short of need that a link to u serves (u
// custodies them; a sampler custodies nothing), a high-custody peer (a supernode, a reconstructor,
// the source, more than the base custody) counting for at most coverHigh of them, the lowest first.
func (d *dasState) coverCounted(need []int, u int) []int {
	var short []int
	for _, c := range d.custody[u] {
		if need[c] > 0 {
			short = append(short, c)
		}
	}
	if d.super[u] || d.recon[u] || len(d.custody[u]) > d.cfg.cgc {
		short = short[:min(len(short), d.cfg.coverHigh)]
	}
	return short
}

// coverFloor is D12's coverage floor at graph build (§4.1's keep_coverage, the static network's
// form: the floor once, before the run): each sampler, in node order, counts every link it has
// (the source, custodying every column, as high custody), then adds sampling-only links while a
// column is short, each to a candidate covering the most short columns, at random among equals,
// from a generator of its own. The source is no candidate: node 0 is every block's proposer here,
// and a link to it is a link to every block's source. A sampler subscribes to no column topic, so an
// added link carries no relation, push or offer.
func (d *dasState) coverFloor(conns []map[int]bool, link func(a, b int, pass string)) {
	if d.cfg.sampleCover <= 0 || d.sampler == nil {
		return
	}
	crng := rand.New(rand.NewPCG(d.seed, 0xDA5C0FE2))
	d.coverAdded = d.coverAdded[:0]
	for v := 1; v < d.n; v++ {
		if !d.sampler[v] {
			continue
		}
		need := make([]int, dasColumns)
		for c := range need {
			need[c] = d.cfg.sampleCover
		}
		for _, u := range slices.Sorted(maps.Keys(conns[v])) {
			for _, c := range d.coverCounted(need, u) {
				need[c]--
			}
		}
		added := 0
		for slices.ContainsFunc(need, func(k int) bool { return k > 0 }) {
			best, cands := 0, []int(nil)
			for u := 1; u < d.n; u++ {
				if u == v || conns[v][u] {
					continue
				}
				switch k := len(d.coverCounted(need, u)); {
				case k > best:
					best, cands = k, []int{u}
				case k == best && k > 0:
					cands = append(cands, u)
				}
			}
			if best == 0 {
				break // nobody left for the short columns
			}
			r := cands[crng.IntN(len(cands))]
			for _, c := range d.coverCounted(need, r) {
				need[c]--
			}
			link(v, r, "sample_cover")
			added++
			d.addedCover++
		}
		for _, k := range need {
			d.coverShort += max(0, k)
		}
		d.coverAdded = append(d.coverAdded, added)
	}
}

// join joins and subscribes every node to its columns' topics, with the stub verifier on each, and
// waits for the meshes as the custody wait does: a loose floor, what formed is reported.
func (d *dasState) join(t *testing.T, nw *simNetwork, v *q6Variant) {
	t.Helper()
	d.topics = make([]map[int]*pubsub.Topic, d.n)
	d.subs = make([]map[int]*pubsub.Subscription, d.n)
	d.peerIdx = make(map[peer.ID]int, d.n)
	for i, h := range nw.Hosts {
		d.peerIdx[h.ID()] = i
	}
	d.nw = nw
	for i, ps := range nw.Pubsubs {
		d.topics[i], d.subs[i] = map[int]*pubsub.Topic{}, map[int]*pubsub.Subscription{}
		self := nw.Hosts[i].ID()
		for c := range dasColumns {
			// On the path a node receives cells on columns outside its custody too (a sampler's
			// samples, a forwarder's routed answers, admitted by their WANTs), so every node
			// verifies every column; off the path, as before, its custody's columns.
			custodied := slices.Contains(d.custody[i], c)
			if !custodied && !d.cfg.seacast {
				continue
			}
			ts := dasTopic(c)
			col := c
			opts := []pubsub.ValidatorOpt{}
			if procCost() == 0 && !d.cfg.verifies() {
				opts = append(opts, pubsub.WithValidatorInline(true))
			}
			// The source built every cell and receives none it needs; it verifies nothing, which is
			// also what lets the control cell (SEGMENT_DAS_CONTROL) leave it.
			if i > 0 {
				require.NoError(t, ps.RegisterTopicValidator(ts, func(_ context.Context, _ peer.ID, m *pubsub.Message) pubsub.ValidationResult {
					var entry time.Time
					if d.trace != nil {
						entry = time.Now()
					}
					if dc := procCost(); dc > 0 {
						time.Sleep(dc)
					}
					// A node's own publication (its mempool's or its reconstruction's cells) is
					// built, not received: no proof to check.
					if d.verifiers != nil && m.ReceivedFrom != self {
						d.verifiers[i].verify(d.cfg.msgCells())
					}
					ok := false
					if d.cfg.sidecars {
						ok = dasVerifySidecar(m.Data, col, d.cfg.rows, d.cfg.cellBytes)
					} else {
						ok = dasVerify(m.Data, col, d.cfg.rows, d.cfg.cellBytes)
					}
					if !ok {
						d.rejects.Add(1)
						return pubsub.ValidationReject
					}
					d.accepts.Add(1)
					if d.trace != nil {
						row := -1
						if !d.cfg.sidecars {
							k, _ := segmentPrefixFromGossip(m.Data)
							row = int(k.index) // lint:ignore uintcast -- a row below 2^31.
						}
						from, known := d.peerIdx[m.ReceivedFrom]
						if !known {
							from = -1
						}
						d.trace.add(i, from, col, row, entry, time.Now())
					}
					return pubsub.ValidationAccept
				}, opts...))
			}
			if !custodied {
				continue // verified when asked for, joined never (a sampler subscribes to nothing)
			}
			topic, err := ps.Join(ts)
			require.NoError(t, err)
			sub, err := topic.Subscribe(pubsub.WithBufferSize(gossipsim.SubscriptionBuffer))
			require.NoError(t, err)
			d.topics[i][c], d.subs[i][c] = topic, sub
			d.tracers[i].join(ts)
		}
		// The rows live (das_rows_test.go): a member joins its subnet's topic with the row verifier.
		if d.cfg.rowsLive() && i > 0 && d.rowSubnet[i] >= 0 && !d.sampler[i] {
			if d.rowTopics == nil {
				d.rowTopics = make([]*pubsub.Topic, d.n)
				d.rowSubs = make([]*pubsub.Subscription, d.n)
			}
			s := d.rowSubnet[i]
			rt := dasRowTopic(s)
			opts := []pubsub.ValidatorOpt{}
			if procCost() == 0 && !d.cfg.verifies() {
				opts = append(opts, pubsub.WithValidatorInline(true))
			}
			rowValidator := func(s int) func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
				return func(_ context.Context, _ peer.ID, m *pubsub.Message) pubsub.ValidationResult {
					if dc := procCost(); dc > 0 {
						time.Sleep(dc)
					}
					if d.verifiers != nil && m.ReceivedFrom != self {
						d.verifiers[i].verify(1)
					}
					if !d.dasVerifyRow(m.Data, s) {
						d.rowRejects.Add(1)
						return pubsub.ValidationReject
					}
					d.rowAccepts.Add(1)
					return pubsub.ValidationAccept
				}
			}
			require.NoError(t, ps.RegisterTopicValidator(rt, rowValidator(s), opts...))
			if d.cfg.machine && d.super[i] {
				// Part 4 (f15): a supernode keeps every row and may ask a claimant of another subnet's
				// row for a cell (the probe); its answer arrives on that row's topic, which the node
				// does not join, and is verified there as on its own subnet's.
				for s2 := range d.cfg.rowSubnets {
					if s2 != s {
						require.NoError(t, ps.RegisterTopicValidator(dasRowTopic(s2), rowValidator(s2), opts...))
					}
				}
			}
			topic, err := ps.Join(rt)
			require.NoError(t, err)
			sub, err := topic.Subscribe(pubsub.WithBufferSize(gossipsim.SubscriptionBuffer))
			require.NoError(t, err)
			d.rowTopics[i], d.rowSubs[i] = topic, sub
			d.tracers[i].join(rt)
			if st, ok := d.stores[i].(*dasCellStore); ok && v != nil && v.stopPull {
				// A row of the node's subnet complete in the store closes the stop-pull gate for
				// its group, as a completed column does (the gate stays open node-wide with the
				// rows live: watchNode).
				st.rowDone = func(root string) { v.gate(i).completeGroup(root) }
			}
		}
	}
	time.Sleep(gossipsim.MeshFormation)
	gossipsim.Settle(false)
	if d.cfg.seacast {
		// A Join refused for an overlap of the two paths is a configuration error, never a result.
		require.Equal(t, int64(0), d.seacastTotal().Refused.Load(), "SEACAST's path refused Joins: a column topic is matched by the phase path too")
	}
}

func (d *dasState) cancel() {
	for _, m := range d.subs {
		for _, s := range m {
			s.Cancel()
		}
	}
	for _, s := range d.rowSubs {
		if s != nil {
			s.Cancel()
		}
	}
}

// settle waits for the column meshes on a loose floor (half of Dlo per column, capped at the
// custodian links a node has) and summarises mesh slots per node-column.
func (d *dasState) settle(t *testing.T, tracers []*recordingTracer) string {
	t.Helper()
	lo := meshParams().Dlo / 2
	deadline := time.Now().Add(meshSettleTimeout)
	for {
		short := 0
		for i := 1; i < d.n; i++ {
			if tracers[i].MeshSlots() < lo*len(d.custody[i]) {
				short++
			}
		}
		if short <= d.n/20 || time.Now().After(deadline) {
			break
		}
		time.Sleep(meshPollInterval)
		settle(false)
	}
	per := make([]int, 0, d.n-1)
	for i := 1; i < d.n; i++ {
		per = append(per, tracers[i].MeshSlots()*100/max(1, len(d.custody[i])))
	}
	sort.Ints(per)
	return fmt.Sprintf("column meshes: slots per node-column min %.2f median %.2f max %.2f (source %d slots over %d columns)",
		float64(per[0])/100, float64(per[len(per)/2])/100, float64(per[len(per)-1])/100, tracers[0].MeshSlots(), dasColumns)
}

// graphLine describes the custody draw and the graph.
func (d *dasState) graphLine() string {
	per := make([]int, dasColumns)
	for c := range per {
		per[c] = len(d.custodians[c])
	}
	sort.Ints(per)
	links := append([]int(nil), d.linksPerNodeCol...)
	sort.Ints(links)
	zero := 0
	for _, k := range links {
		if k == 0 {
			zero++
		}
	}
	src := append([]int(nil), d.sourceLinks...)
	sort.Ints(src)
	nSuper, full, miss := 0, 0, 0
	for i := range d.n {
		if d.super[i] {
			nSuper++
		}
		switch d.preseed[i] {
		case 1:
			full++
		case 2:
			miss++
		}
	}
	line := fmt.Sprintf("%s: %d columns x %d rows, cell %d B + %d B stub proof; custody %d columns per node (das-core get_custody_groups), %d supernodes; "+
		"custodians per column min %d median %d max %d; custodian links per node-column min %d median %d max %d (%d with none), floor %d added %d links, source floor %d added %d (source's custodian links per column min %d median %d max %d; it is a member of every column's mesh, the toy's source of none); "+
		"pre-seeded %d with every blob, %d missing the last, at +%v; withheld %d columns",
		dasLabel, dasColumns, d.cfg.rows, d.cfg.cellBytes, dasProofBytes, d.cfg.cgc, nSuper,
		per[0], per[len(per)/2], per[len(per)-1], links[0], links[len(links)/2], links[len(links)-1], zero,
		d.cfg.floor, d.addedCustody, d.cfg.sourceFloor, d.addedSource, src[0], src[len(src)/2], src[len(src)-1], full, miss, d.cfg.preseedDelay, d.cfg.withhold)
	if d.cfg.rowSubnets > 0 {
		members, recon := 0, 0
		for i := range d.n {
			if d.rowSubnet[i] >= 0 {
				members++
			}
			if d.recon[i] {
				recon++
			}
		}
		line += fmt.Sprintf("; rows network (dump only): %d row subnets over %d members, %d reconstructors of 64 columns, subnet floor %d added %d links, repair floor %d added %d links", d.cfg.rowSubnets, members, recon, d.cfg.floor, d.addedSubnet, d.cfg.repairFloor, d.addedRepair)
	}
	if d.cfg.sampleCover > 0 {
		added := slices.Clone(d.coverAdded)
		slices.Sort(added)
		q := func(f float64) int {
			if len(added) == 0 {
				return 0
			}
			return added[int(f*float64(len(added)-1))]
		}
		line += fmt.Sprintf("; coverage floor (D12, SAMPLE_COVER %d, COVER_HIGH %d): %d samplers added %d sampling-only links (per sampler min %d median %d max %d), %d sampler-column pairs left short",
			d.cfg.sampleCover, d.cfg.coverHigh, len(added), d.addedCover, q(0), q(0.5), q(1), d.coverShort)
	}
	return line
}

// predictedComplete is the withholding known answer: the nodes other than the source whose custody
// lies wholly in the published columns, which are the only ones that can complete without repair.
func (d *dasState) predictedComplete() int {
	k := 0
	for i := 1; i < d.n; i++ {
		if d.super[i] || len(d.custody[i]) == 0 {
			continue // supernodes rebuild; a sampler custodies nothing
		}
		if d.custody[i][len(d.custody[i])-1] < dasColumns-d.cfg.withhold {
			k++
		}
	}
	return k
}

// newMessage starts block m.
func (d *dasState) newMessage(b *dasBlock) {
	d.mu.Lock()
	d.block = b
	d.rootCol = make(map[string]int, dasColumns)
	if d.rootSlot == nil {
		d.rootSlot = make(map[string]uint64, dasColumns)
	}
	for c := range dasColumns {
		d.rootCol[string(b.roots[c][:])] = c
		d.rootSlot[string(b.roots[c][:])] = uint64(b.index) // lint:ignore uintcast -- a small block number.
	}
	// The rows live: the block's row roots to rows and the rows' map to subnets (das_rows_test.go).
	d.rootRow, d.rowMap = make(map[string]int, len(b.rowRoots)), b.rowMap
	d.ka12Reset() // the machine's events go with the block's map (das_order_test.go)
	for r, root := range b.rowRoots {
		d.rootRow[string(root[:])] = r
		d.rootSlot[string(root[:])] = uint64(b.index) // lint:ignore uintcast -- a small block number.
	}
	d.colAtHorizon, d.storeAtHorizon, d.rowCellsAtHorizon = nil, nil, nil
	d.colAt = make([]map[int]time.Duration, d.n)
	d.payloadAt = make([]time.Duration, d.n)
	for _, st := range d.stores {
		if st != nil {
			st.Reset() // a store per block; the previous block's cells go with it
		}
	}
	// The path's counters are per block too, as the proxy's are: the gate's blocks 2 and 3 read
	// cumulative figures before this (gate2's logs), their per-block values the differences. The
	// reset stores zero atomically into each counter (the routers may add meanwhile); the stores'
	// reset is under their mutex.
	for i := range d.seacastCtrs {
		d.seacastCtrs[i].Reset()
	}
	d.seacastAt = nil
	// The samplers' draw for this block (§4.10; the toy's sim.py draws cells among the (column, row)
	// pairs, seeded on its own domain, never narrowed to what the links serve); declared when the
	// sampler's watcher starts at the measured publish (watchSampler).
	d.sampleDoneAt = make([]time.Duration, d.n)
	d.sampleReports = make([][]pubsub.SampleReport, d.n)
	d.sampleAtHorizon = nil
	if d.cfg.samplersPct > 0 {
		d.sampleDraw = make([][]pubsub.SampleItem, d.n)
		for i := 1; i < d.n; i++ {
			if !d.sampler[i] {
				continue
			}
			rng := rand.New(rand.NewPCG(d.seed^uint64(i)<<20^0x5A4D_0000_0000_0001, uint64(b.index))) // lint:ignore uintcast -- a node index and a block number.
			seen := map[int]bool{}
			for len(d.sampleDraw[i]) < d.cfg.samples && len(seen) < dasColumns*d.cfg.rows {
				cell := rng.IntN(dasColumns * d.cfg.rows)
				if seen[cell] {
					continue
				}
				seen[cell] = true
				col, row := cell/d.cfg.rows, cell%d.cfg.rows
				d.sampleDraw[i] = append(d.sampleDraw[i], pubsub.SampleItem{Root: string(b.roots[col][:]), Index: uint32(row)}) // lint:ignore uintcast -- a row below 2^31.
			}
		}
	}
	d.payloadRxAtComp = make([]int64, d.n)
	d.payloadHeld = make([]atomic.Int64, d.n)
	d.payloadMesh = make([]int, d.n)
	d.payloadMeshPeers = make([][]peer.ID, d.n)
	d.reconFirst, d.reconLast = 0, 0
	d.mu.Unlock()
	d.accepts.Store(0)
	d.rejects.Store(0)
	d.misroute.Store(0)
	d.preseedCells.Store(0)
	d.reconCells.Store(0)
	d.decodes.Store(0)
	for k := range d.decodesBy {
		d.decodesBy[k].Store(0)
	}
	d.ka7bPairs, d.ka7bWithheld, d.machQueue = [2][3][2]int{}, [2][4]int{}, [2]int64{} // per block
	d.machAt, d.machAtDecodes, d.machAtRecon, d.machAtBy = nil, 0, 0, [4]int64{}
	d.ka12At, d.verdictsAt = nil, nil
	d.reconRows.Store(0)
	for i := range d.fromLocal {
		d.fromLocal[i].Store(0)
		d.fromGossip[i].Store(0)
	}
	d.mu.Lock()
	d.reconBy, d.superRows = nil, nil
	d.mu.Unlock()
	for _, tr := range d.tracers {
		tr.reset()
	}
	for _, v := range d.verifiers {
		v.reset()
	}
	if d.trace != nil {
		d.trace.mu.Lock()
		d.trace.recs, d.trace.recon = nil, nil
		d.trace.mu.Unlock()
	}
}

// arm takes the message's publish instant, which every completion and delay is measured from, and
// the wait group its goroutines join. Called by q6Run.watch before any watcher starts.
func (d *dasState) arm(wg *sync.WaitGroup, start time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wg, d.start = wg, start
	if d.cfg.samplersPct > 0 && d.nw != nil {
		// Each node's links at the publish, inside the bubble, for the samples line's reach diagnostic.
		d.links = make([][]int, d.n)
		for i, h := range d.nw.Hosts {
			for _, p := range h.Network().Peers() {
				if j, ok := d.peerIdx[p]; ok {
					d.links[i] = append(d.links[i], j)
				}
			}
		}
	}
	if d.cfg.payload {
		for i := range d.payloadMesh {
			d.payloadMeshPeers[i] = d.tracers[i].meshOf(segmentTopic())
			d.payloadMesh[i] = len(d.payloadMeshPeers[i])
		}
	}
	if d.trace != nil {
		d.trace.mu.Lock()
		d.trace.start = start
		d.trace.mu.Unlock()
	}
	for _, pt := range d.pull {
		if pt != nil {
			pt.reset() // the block's events start at its publish
		}
	}
}

// heldRows is what node i's mempool gives it of column c: every row, every row but the last, or none.
func (d *dasState) heldRows(i int) int {
	switch d.preseed[i] {
	case 1:
		return d.cfg.rows
	case 2:
		return d.cfg.rows - 1
	}
	return 0
}

// publish sends the block: the source's cells of every published column in one batch, column by
// column, and each pre-seeded node's cells of its own columns at the pre-seed delay.
func (d *dasState) publish(ctx context.Context, nw *simNetwork) error {
	d.mu.Lock()
	b := d.block
	d.mu.Unlock()
	for i := 1; i < d.n; i++ {
		rows := d.heldRows(i)
		// A sidecar needs every blob: engine_getBlobsV2 returns all of them or none.
		if rows == 0 || (d.cfg.sidecars && rows < d.cfg.rows) {
			continue
		}
		d.wg.Add(1)
		go func(i, rows int) {
			defer d.wg.Done()
			time.Sleep(d.cfg.preseedDelay)
			var batch pubsub.MessageBatch
			k := 0
			for _, c := range d.custody[i] {
				if d.cfg.sidecars {
					if err := d.topics[i][c].AddToBatch(ctx, &batch, b.side[c]); err == nil {
						k += rows
					}
					continue
				}
				for r := range rows {
					if err := d.topics[i][c].AddToBatch(ctx, &batch, b.wire[c][r]); err == nil {
						k++
					}
				}
			}
			if err := nw.Pubsubs[i].PublishBatch(&batch); err == nil {
				d.preseedCells.Add(int64(k))
			}
		}(i, rows)
	}
	var batch pubsub.MessageBatch
	k := 0
	for c := range dasColumns - d.cfg.withhold {
		if d.cfg.sidecars {
			if err := d.topics[0][c].AddToBatch(ctx, &batch, b.side[c]); err != nil {
				return err
			}
			k++
			continue
		}
		for r := range d.cfg.rows {
			if err := d.topics[0][c].AddToBatch(ctx, &batch, b.wire[c][r]); err != nil {
				return err
			}
			k++
		}
	}
	if d.cfg.control {
		bad, err := dasTampered(b.wire[0][0])
		if err != nil {
			return err
		}
		if err := d.topics[0][0].AddToBatch(ctx, &batch, bad); err != nil {
			return err
		}
		k++
	}
	if k == 0 {
		return nil
	}
	return nw.Pubsubs[0].PublishBatch(&batch)
}

// publishPayload sends the payload beside the block (SEGMENT_DAS_PAYLOAD): the source's segmented
// payload on the segment topic in one batch, right after the block's batch, so the two leave the
// source's uplink from the same instant, the phase path carrying the one and SEACAST's the other.
func (d *dasState) publishPayload(ctx context.Context, topic *pubsub.Topic, ps *pubsub.PubSub) error {
	d.mu.Lock()
	arm := d.payloadArm
	d.mu.Unlock()
	var batch pubsub.MessageBatch
	for _, m := range arm.msgs {
		if err := topic.AddToBatch(ctx, &batch, m); err != nil {
			return err
		}
	}
	return ps.PublishBatch(&batch)
}

// watchPayload reads node idx's segment-topic subscription until the payload is complete and
// records when, apart from the node's column completion: the payload's own figures beside the
// columns', not a joint completion. A watcher of an earlier message that completes after the
// next block's publish records into that block's slot, as the column watchers do.
func (d *dasState) watchPayload(ctx context.Context, v *q6Variant, idx int, ps *pubsub.PubSub, sub *pubsub.Subscription, start time.Time) {
	d.mu.Lock()
	arm, held := d.payloadArm, d.payloadHeld
	d.mu.Unlock()
	seen := make(map[digest]bool, len(arm.msgs))
	lastMid := ""
	for len(seen) < arm.completeAt() {
		msg, err := sub.Next(ctx)
		if err != nil {
			return
		}
		if _, ok := arm.known[digestOf(msg.Data)]; ok {
			seen[digestOf(msg.Data)] = true
			lastMid = msg.ID
			if idx < len(held) {
				held[idx].Store(int64(len(seen)))
			}
		}
	}
	at := time.Since(start)
	if v.stopPull {
		// The gate closes per group beside the columns (watchNode): the payload's at its completion.
		if k, ok := segIDKey(lastMid); ok {
			v.gate(idx).completeGroup(string(k.group[:]))
		}
	}
	if v.haveComplete {
		// The completed node announces the whole group, as the payload's own cell does (D6 step 2).
		if root, _, ok := haveIndexOf(lastMid); ok {
			ps.HaveAll(sub.Topic(), root, uint32(len(arm.msgs))) // lint:ignore uintcast -- a segment count below 2^31.
		}
	}
	d.mu.Lock()
	if idx < len(d.payloadAt) {
		d.payloadAt[idx] = at
	}
	d.mu.Unlock()
}

// dasTampered is a cell with one data byte flipped and its stub proof left as it was: the same
// structural claim, another content id, and a proof that no longer verifies.
func dasTampered(wire []byte) ([]byte, error) {
	decoded, err := encoder.DecodeSnappy(wire, params.BeaconConfig().MaxPayloadSize)
	if err != nil {
		return nil, err
	}
	seg := append([]byte(nil), decoded[sszBytesFieldOffset:]...)
	seg[segIDPrefixLen] ^= 1
	var buf bytes.Buffer
	if _, err := (encoder.SszNetworkEncoder{}).EncodeGossip(&buf, &ethpb.ExecutionPayloadSegment{Segment: seg}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// watchNode reads node idx's column subscriptions until every column of its custody is complete. A
// completed column is filed with the stop-pull gate and announced whole, as the payload's group is;
// a supernode holding half the columns schedules its reconstruction.
func (d *dasState) watchNode(ctx context.Context, v *q6Variant, idx int, ps *pubsub.PubSub, self peer.ID) bool {
	d.mu.Lock()
	b, start := d.block, d.start
	d.colAt[idx] = map[int]time.Duration{}
	d.mu.Unlock()
	if d.sampler[idx] {
		return d.watchSampler(ctx, idx, ps, b, start)
	}
	rows := d.cfg.rows
	type got struct {
		msg *pubsub.Message
		col int
	}
	ch := make(chan got, 256)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for c, sub := range d.subs[idx] {
		go func(c int, sub *pubsub.Subscription) {
			for {
				msg, err := sub.Next(rctx)
				if err != nil {
					return
				}
				select {
				case ch <- got{msg, c}:
				case <-rctx.Done():
					return
				}
			}
		}(c, sub)
	}
	held := make(map[int][]bool, len(d.custody[idx]))
	count := make(map[int]int, len(d.custody[idx]))
	for _, c := range d.custody[idx] {
		held[c] = make([]bool, rows)
	}
	done, total := 0, 0
	// A supernode rebuilds a row once it holds half its cells (recover_cells_and_kzg_proofs needs
	// any 64 of 128), at the reconstruction delay or when the row reaches half if later: the toy's
	// second phase, per row, PeerDAS's reconstruction delayed.
	var recon <-chan time.Time
	reconArmed := false
	rowCols := make([]int, rows)
	rebuilt := make([]bool, rows)
	rebuildRows := func(rs []int) {
		var cells [][2]int
		for _, r := range rs {
			rebuilt[r] = true
			for c := range dasColumns {
				if !held[c][r] {
					cells = append(cells, [2]int{c, r})
				}
			}
		}
		if d.cfg.reconByColumn {
			sort.Slice(cells, func(a, b int) bool {
				return cells[a][0] < cells[b][0] || (cells[a][0] == cells[b][0] && cells[a][1] < cells[b][1])
			})
		}
		if len(cells) > 0 {
			d.reconstruct(ctx, idx, ps, b, cells, len(rs), start)
		}
	}
	if d.super[idx] && !d.cfg.machine { // under part 4's machine the fork rebuilds, not the proxy
		reconAt := start.Add(d.cfg.reconDelay)
		if d.cfg.reconJitter > 0 {
			reconAt = reconAt.Add(time.Duration(geoMix(d.seed^uint64(idx)^uint64(b.slot)) % uint64(d.cfg.reconJitter))) // lint:ignore uintcast -- a node index and a slot.
		}
		recon = time.After(max(0, time.Until(reconAt)))
	}
	// With the rows live the custody is also fed from the store's canonical cells (d9): a cell that
	// arrives as a row answer fills the column group in the ledger and the store, and the column
	// subscription never delivers it. The feed carries every new canonical cell; those the
	// subscription delivered too are held already.
	var feed chan dasFeedCell
	if idx < len(d.stores) {
		if st, ok := d.stores[idx].(*dasCellStore); ok {
			feed = make(chan dasFeedCell, 8192)
			st.setFeed(feed)
			defer st.setFeed(nil)
		}
	}
	for done < len(d.custody[idx]) {
		var g got
		var c int
		var rs []int
		fromFeed, fedOwn := false, false
		select {
		case g = <-ch:
		case fc := <-feed:
			if held[fc.c] == nil || held[fc.c][fc.r] {
				continue
			}
			c, rs, fromFeed, fedOwn = fc.c, []int{fc.r}, true, fc.own
		case <-recon:
			recon, reconArmed = nil, true
			var rs []int
			for r := range rows {
				if 2*rowCols[r] >= dasColumns && rowCols[r] < dasColumns {
					rs = append(rs, r)
				}
			}
			rebuildRows(rs)
			continue
		case <-ctx.Done():
			return false
		}
		// The rows this message brings: its cell's, or every row a sidecar's column still lacks.
		if !fromFeed {
			if d.cfg.sidecars {
				ci, ok := b.sideArm.known[digestOf(g.msg.Data)]
				if !ok {
					continue
				}
				c = ci
				if c == g.col {
					for r := range rows {
						if !held[c][r] {
							rs = append(rs, r)
						}
					}
				}
			} else {
				gi, ok := b.arm.known[digestOf(g.msg.Data)]
				if !ok {
					continue
				}
				c = gi / rows
				if c == g.col && !held[c][gi%rows] {
					rs = []int{gi % rows}
				}
			}
			if c != g.col {
				d.misroute.Add(1)
				continue
			}
		}
		if len(rs) == 0 {
			continue
		}
		var ready []int
		for _, r := range rs {
			held[c][r] = true
			count[c]++
			total++
			rowCols[r]++
			if reconArmed && !rebuilt[r] && 2*rowCols[r] >= dasColumns && rowCols[r] < dasColumns {
				ready = append(ready, r)
			}
		}
		if (fromFeed && fedOwn) || (!fromFeed && g.msg.ReceivedFrom == self) {
			d.fromLocal[idx].Add(int64(len(rs)))
		} else {
			d.fromGossip[idx].Add(int64(len(rs)))
		}
		if d.super[idx] {
			d.mu.Lock()
			if d.superRows == nil {
				d.superRows = map[int][]int{}
			}
			d.superRows[idx] = append(d.superRows[idx][:0], rowCols...)
			d.mu.Unlock()
		}
		if len(ready) > 0 {
			rebuildRows(ready)
		}
		if v.stopPull && !fromFeed {
			v.gate(idx).delivered(g.msg.ID, total)
		}
		if count[c] < rows {
			continue
		}
		done++
		at := time.Since(start)
		d.mu.Lock()
		d.colAt[idx][c] = at
		d.mu.Unlock()
		root := string(b.roots[c][:])
		if v.stopPull {
			v.gate(idx).completeGroup(root)
		}
		if v.haveComplete {
			ps.HaveAll(dasTopic(c), root, uint32(rows)) // lint:ignore uintcast -- a row count below 2^31.
		}
	}
	if v.stopPull && !d.cfg.rowsLive() && !d.cfg.payload {
		// The stop-pull gate closes node-wide at the custody's completion. With the rows live the
		// node's interest goes on (its subnet's rows, pulled after START_DELAY, when the custody is
		// long complete), so the gate closes per group instead: each completed column above
		// (completeGroup), each completed row from the store (dasCellStore's rowDone). So with the
		// payload beside the columns, a second interest the custody's completion does not end:
		// each column above, the payload's group at its own completion (watchPayload). Before
		// this, a node whose custody completed first declined every later payload ask (part 5's
		// G1 finding).
		v.gate(idx).done.Store(true)
	}
	if d.cfg.payload {
		_, pb := d.tracers[idx].payloadCounts()
		d.mu.Lock()
		if idx < len(d.payloadRxAtComp) {
			d.payloadRxAtComp[idx] = pb
		}
		d.mu.Unlock()
	}
	return true
}

// reconstruct publishes, from supernode idx, the cells of rows it rebuilt (column, row pairs it did
// not hold). Published in a goroutine of its own, since its own subscriptions deliver what it
// publishes and the watcher must drain them.
func (d *dasState) reconstruct(ctx context.Context, idx int, ps *pubsub.PubSub, b *dasBlock, missing [][2]int, rows int, start time.Time) {
	at := time.Since(start)
	d.mu.Lock()
	if d.reconFirst == 0 || at < d.reconFirst {
		d.reconFirst = at
	}
	d.reconLast = max(d.reconLast, at)
	if d.reconBy == nil {
		d.reconBy = map[int]bool{}
	}
	d.reconBy[idx] = true
	d.mu.Unlock()
	if d.trace != nil {
		d.trace.mu.Lock()
		d.trace.recon = append(d.trace.recon, dasTraceRecon{node: idx, at: at, rows: rows, cells: len(missing)})
		d.trace.mu.Unlock()
	}
	d.reconRows.Add(int64(rows))
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		var batch pubsub.MessageBatch
		k := 0
		// A sidecar node rebuilds whole columns: the sidecars of the columns it lacked.
		sent := map[int]bool{}
		for _, cr := range missing {
			if d.cfg.sidecars {
				if !sent[cr[0]] {
					sent[cr[0]] = true
					if err := d.topics[idx][cr[0]].AddToBatch(ctx, &batch, b.side[cr[0]], pubsub.WithRebuiltPublication()); err == nil {
						k += d.cfg.rows
					}
				}
				continue
			}
			// Rebuilt, not held before any peer: the writer's own-chunks rule leaves it out (§4.12).
			if err := d.topics[idx][cr[0]].AddToBatch(ctx, &batch, b.wire[cr[0]][cr[1]], pubsub.WithRebuiltPublication()); err == nil {
				k++
			}
		}
		if err := ps.PublishBatch(&batch); err == nil {
			d.reconCells.Add(int64(k))
		}
	}()
}

// watchSampler is a sampler's watcher: it declares the block's draw at the measured publish
// (after the ledger reset, the slot advance and start, never under d.mu) and completes when every
// sample has arrived, polling the router's report; at the deadline it returns incomplete. A
// sampler's completion is its last sample's arrival; its custody statistics are none.
func (d *dasState) watchSampler(ctx context.Context, idx int, ps *pubsub.PubSub, b *dasBlock, start time.Time) bool {
	d.mu.Lock()
	draw := d.sampleDraw[idx]
	slot := d.rootSlot[string(b.roots[0][:])]
	d.mu.Unlock()
	if len(draw) == 0 {
		// The samplers chosen with nothing to draw (SEGMENT_DAS_SAMPLES=0, the gate's control for
		// the custody change alone): complete at once, with nothing to report.
		d.mu.Lock()
		d.sampleDoneAt[idx] = time.Since(start)
		d.mu.Unlock()
		return true
	}
	ps.SeacastSample(slot, draw)
	snapshot := func(reports []pubsub.SampleReport, done bool) {
		d.mu.Lock()
		d.sampleReports[idx] = reports
		if done {
			d.sampleDoneAt[idx] = time.Since(start)
		}
		d.mu.Unlock()
	}
	for {
		reports := ps.SeacastSampleStatus(slot)
		// Done by count (from part 2's reading): every drawn sample reported and
		// arrived; an empty or short status list is not done.
		all := len(draw) > 0 && len(reports) == len(draw)
		for _, r := range reports {
			if r.Status != pubsub.SampleArrived {
				all = false
				break
			}
		}
		if all {
			snapshot(reports, true)
			return true
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			snapshot(ps.SeacastSampleStatus(slot), false) // the status at the deadline, still inside the bubble
			return false
		}
	}
}

// samplesLine is the samplers' report for the block (known answer 9): the
// samplers and their samples by status at the report, the samplers whose every sample arrived
// and when their last did, the asks by phase and the links each sampler asked, the one-sample-
// per-peer invariant, the samples in withheld columns (the draw's prediction for the unrepaired
// case), and, per sample not arrived, the reach diagnostic of §3c step 6 on this execution: a
// link of the sampler serves the column, a forwarding link of the sampler has a link that does,
// or neither. Called under d.mu.
func (d *dasState) samplesLine(s diffusionStats, nw *simNetwork) []string {
	serves := func(j, col int) bool { return j == 0 || d.super[j] || slices.Contains(d.custody[j], col) }
	links := func(i int) []int {
		if i < len(d.links) {
			return d.links[i]
		}
		return nil
	}
	var samplers, confirmed, samples, arrived, waiting, held, missing, expired, withheld, withheldMissing int
	var firstAsks, secondAsks, routedAsks, invariantBroken, reachLink, reachTwoHop, reachNone int
	var lastAt, linksAsked []float64
	for i := 1; i < d.n; i++ {
		if !d.sampler[i] {
			continue
		}
		samplers++
		reports := d.sampleReports[i] // the watcher's snapshot, taken inside the bubble
		all := len(reports) > 0
		asked := map[peer.ID]int{}
		for _, r := range reports {
			samples++
			col := d.rootCol[r.Root]
			inWithheld := d.cfg.withhold > 0 && col >= dasColumns-d.cfg.withhold
			if inWithheld {
				withheld++
			}
			for _, a := range r.Asks {
				asked[a.Peer]++
				if a.Routed {
					routedAsks++
				}
				if a.Phase == 2 {
					secondAsks++
				} else {
					firstAsks++
				}
			}
			switch r.Status {
			case pubsub.SampleArrived:
				arrived++
			case pubsub.SampleWaiting:
				waiting++
			case pubsub.SampleHeld:
				held++
			case pubsub.SampleMissing:
				missing++
			case pubsub.SampleExpired:
				expired++
			}
			if r.Status != pubsub.SampleArrived {
				all = false
				if inWithheld {
					withheldMissing++
				}
				direct, twoHop := false, false
				for _, j := range links(i) {
					if serves(j, col) {
						direct = true
						break
					}
					if !d.sampler[j] {
						for _, k := range links(j) {
							if k != i && serves(k, col) {
								twoHop = true
								break
							}
						}
					}
				}
				switch {
				case direct:
					reachLink++
				case twoHop:
					reachTwoHop++
				default:
					reachNone++
				}
			}
		}
		for _, n := range asked {
			if n > 1 {
				invariantBroken++
				break
			}
		}
		linksAsked = append(linksAsked, float64(len(asked)))
		if all {
			confirmed++
			if d.sampleDoneAt[i] > 0 {
				lastAt = append(lastAt, float64(d.sampleDoneAt[i].Milliseconds()))
			}
		}
	}
	sort.Float64s(lastAt)
	sort.Float64s(linksAsked)
	qf := func(xs []float64, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		return fmt.Sprintf("%.0f", xs[int(float64(len(xs)-1)*p)])
	}
	invariant := "held"
	if invariantBroken > 0 {
		invariant = fmt.Sprintf("BROKEN at %d samplers", invariantBroken)
	}
	out := []string{fmt.Sprintf("das samples: %d samplers (%d %% of the nodes, %d cells each), %d samples: %d arrived, %d waiting, %d held, %d missing, %d expired at the report; %d samplers confirmed (every sample arrived), last sample p50 %s ms p99 %s ms; asks %d first-phase, %d second-phase (%d routed); links asked per sampler p50 %s max %s; one sample per peer and block %s; %d samples in withheld columns, %d of them not arrived; not arrived by reach: %d served by a link, %d by a two-hop path, %d by neither",
		samplers, d.cfg.samplersPct, d.cfg.samples, samples, arrived, waiting, held, missing, expired, confirmed, qf(lastAt, 0.5), qf(lastAt, 0.99),
		firstAsks, secondAsks, routedAsks, qf(linksAsked, 0.5), qf(linksAsked, 1), invariant, withheld, withheldMissing, reachLink, reachTwoHop, reachNone)}
	out = append(out, d.samplesAtDeadlineLine(), d.sampleArrivalsLine(), d.samplerBytesLine(s, nw))
	return out
}

// samplerBytesLine is the samplers' own bytes at the report (the gate's rule reports them, with no
// bound): per sampler, the bytes its tracer received on every topic, the control bytes among them,
// and the bytes it wrote (the fork's UploadStats, the write side), as medians and tails, beside the
// draw's own cells. Called under d.mu.
func (d *dasState) samplerBytesLine(s diffusionStats, nw *simNetwork) string {
	var rx, ctrl, up []float64
	for i := 1; i < d.n && i < len(s.tracers) && i < len(nw.Pubsubs); i++ {
		if !d.sampler[i] {
			continue
		}
		_, _, r, _ := s.tracers[i].Counts()
		rx = append(rx, float64(r))
		ctrl = append(ctrl, float64(s.tracers[i].ControlSeen().BytesRecv))
		up = append(up, float64(nw.Pubsubs[i].UploadStats().AllBytes))
	}
	sort.Float64s(rx)
	sort.Float64s(ctrl)
	sort.Float64s(up)
	return fmt.Sprintf("das samplers' bytes (%d): received per sampler median %s B p99 %s B max %s B, control among them median %s B p99 %s B; uploaded median %s B max %s B; the draw's own cells %d B a sampler",
		len(rx), qf0(rx, 0.5), qf0(rx, 0.99), qf0(rx, 1), qf0(ctrl, 0.5), qf0(ctrl, 0.99), qf0(up, 0.5), qf0(up, 1), d.cfg.samples*(d.cfg.cellBytes+dasProofBytes))
}

// sampleArrivalsLine is the samples' arrival instants from the report's snapshot (an arrived
// sample carries its ArrivedAt, set by the fill), after the measured publish, split by withheld and
// available columns, with the count arrived by the deadline in each; and those instants against the
// deadline's statuses, sample by sample: a sample arrived at the deadline has an instant at or
// before it, and one not arrived there has none or a later one. Called under d.mu.
func (d *dasState) sampleArrivalsLine() string {
	type key struct {
		sampler int
		root    string
		index   uint32
	}
	statusAt := map[key]pubsub.SampleStatus{}
	for i := 1; i < d.n && i < len(d.sampleAtHorizon); i++ {
		if !d.sampler[i] {
			continue
		}
		for _, r := range d.sampleAtHorizon[i] {
			statusAt[key{i, r.Root, r.Index}] = r.Status
		}
	}
	type class struct {
		samples, arrived, byDeadline int
		at                           []float64
	}
	var avail, withheld class
	disagree, noInstant := 0, 0
	for i := 1; i < d.n && i < len(d.sampleReports); i++ {
		if !d.sampler[i] {
			continue
		}
		for _, r := range d.sampleReports[i] {
			col := d.rootCol[r.Root]
			c := &avail
			if d.cfg.withhold > 0 && col >= dasColumns-d.cfg.withhold {
				c = &withheld
			}
			c.samples++
			by := false
			if r.Status == pubsub.SampleArrived {
				c.arrived++
				if r.ArrivedAt.IsZero() {
					noInstant++
				} else {
					at := r.ArrivedAt.Sub(d.start)
					c.at = append(c.at, float64(at.Milliseconds()))
					by = d.horizonAt > 0 && at <= d.horizonAt
					if by {
						c.byDeadline++
					}
				}
			}
			if s, ok := statusAt[key{i, r.Root, r.Index}]; ok && (s == pubsub.SampleArrived) != by {
				disagree++
			}
		}
	}
	sort.Float64s(avail.at)
	sort.Float64s(withheld.at)
	cl := func(name string, c class) string {
		return fmt.Sprintf("%s columns %d samples, %d arrived at p50 %s p90 %s p99 %s max %s ms, %d of them by %dms",
			name, c.samples, c.arrived, qf0(c.at, 0.5), qf0(c.at, 0.9), qf0(c.at, 0.99), qf0(c.at, 1), c.byDeadline, d.horizonAt.Milliseconds())
	}
	return fmt.Sprintf("das sample arrivals: %s; %s; the instants against the deadline's statuses: %d samples disagree, %d arrived without an instant",
		cl("available", avail), cl("withheld", withheld), disagree, noInstant)
}

// sampleTally counts one snapshot of the samplers' reports: the samples by status, the samplers
// whose every sample is arrived, the asks by phase, the links asked per sampler, and the samples
// in withheld and in available columns with those not arrived in each. Called under d.mu.
type sampleTally struct {
	samples, arrived, waiting, held, missing, expired, confirmed int
	firstAsks, secondAsks, routedAsks                            int
	withheld, withheldMissing, available, availableMissing       int
	linksAsked                                                   []float64
}

func (d *dasState) tally(reports [][]pubsub.SampleReport) sampleTally {
	var t sampleTally
	for i := 1; i < d.n && i < len(reports); i++ {
		if !d.sampler[i] {
			continue
		}
		all := len(reports[i]) > 0
		asked := map[peer.ID]bool{}
		for _, r := range reports[i] {
			t.samples++
			col := d.rootCol[r.Root]
			inWithheld := d.cfg.withhold > 0 && col >= dasColumns-d.cfg.withhold
			if inWithheld {
				t.withheld++
			} else {
				t.available++
			}
			for _, a := range r.Asks {
				asked[a.Peer] = true
				if a.Routed {
					t.routedAsks++
				}
				if a.Phase == 2 {
					t.secondAsks++
				} else {
					t.firstAsks++
				}
			}
			switch r.Status {
			case pubsub.SampleArrived:
				t.arrived++
			case pubsub.SampleWaiting:
				t.waiting++
			case pubsub.SampleHeld:
				t.held++
			case pubsub.SampleMissing:
				t.missing++
			case pubsub.SampleExpired:
				t.expired++
			}
			if r.Status != pubsub.SampleArrived {
				all = false
				if inWithheld {
					t.withheldMissing++
				} else {
					t.availableMissing++
				}
			}
		}
		t.linksAsked = append(t.linksAsked, float64(len(asked)))
		if all {
			t.confirmed++
		}
	}
	sort.Float64s(t.linksAsked)
	return t
}

// qf0 is a quantile of sorted figures as an integer string, "-" of none.
func qf0(xs []float64, p float64) string {
	if len(xs) == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", xs[int(float64(len(xs)-1)*p)])
}

// samplesAtDeadlineLine is the samplers' statuses at the horizon (the deadline), from the snapshot
// takeHorizon read on the driver goroutine: the instant the gate's rule names, apart from the
// samples line, whose snapshot is the watcher's at completion or at the run's timeout.
func (d *dasState) samplesAtDeadlineLine() string {
	if d.sampleAtHorizon == nil {
		return "das samples at the deadline: no snapshot (the horizon was not taken before this report)"
	}
	t := d.tally(d.sampleAtHorizon)
	return fmt.Sprintf("das samples@%dms: %d samples: %d arrived, %d waiting, %d held, %d missing, %d expired at the deadline; %d samplers confirmed (every sample arrived by the deadline); asks %d first-phase, %d second-phase (%d routed); links asked per sampler p50 %s max %s; %d samples in withheld columns, %d of them not arrived; %d in available columns, %d of them not arrived",
		d.horizonAt.Milliseconds(), t.samples, t.arrived, t.waiting, t.held, t.missing, t.expired, t.confirmed, t.firstAsks, t.secondAsks, t.routedAsks,
		qf0(t.linksAsked, 0.5), qf0(t.linksAsked, 1), t.withheld, t.withheldMissing, t.available, t.availableMissing)
}

// memoryWatch samples the live heap after the last collection and the goroutine stacks every 200 ms
// of real time, outside the bubble, keeping their maxima; no profile and no forced collection (the
// profile hook's own collections inflated the memory peaks). Started once per process.
var memoryWatch struct {
	once        sync.Once
	mu          sync.Mutex
	live, stack uint64
}

func startMemoryWatch() {
	memoryWatch.once.Do(func() {
		go func() {
			s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
			for range time.Tick(200 * time.Millisecond) {
				metrics.Read(s)
				memoryWatch.mu.Lock()
				memoryWatch.live = max(memoryWatch.live, s[0].Value.Uint64())
				memoryWatch.stack = max(memoryWatch.stack, s[1].Value.Uint64())
				memoryWatch.mu.Unlock()
			}
		}()
	})
}

// memoryLine is the block's memory line: the maxima so far, their 1.5 × sum (the limit's basis,
// a rule of the memory runs) and the limit in force, for the gate's check of each cell against the table.
func memoryLine() string {
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(s)
	memoryWatch.mu.Lock()
	memoryWatch.live = max(memoryWatch.live, s[0].Value.Uint64())
	memoryWatch.stack = max(memoryWatch.stack, s[1].Value.Uint64())
	live, stack := memoryWatch.live, memoryWatch.stack
	memoryWatch.mu.Unlock()
	limit := "none"
	if l := debug.SetMemoryLimit(-1); l < math.MaxInt64 {
		limit = fmt.Sprintf("%d MiB", l>>20)
	}
	return fmt.Sprintf("memory: live heap max %d MiB, stacks max %d MiB, (live + stacks) × 1.5 = %d MiB; GOMEMLIMIT %s", live>>20, stack>>20, (live+stack)*3/2>>20, limit)
}

// line is one block's report.
func (d *dasState) line(s diffusionStats, nw *simNetwork) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Exact encoded bytes per column, as the arm carries it (cells or a sidecar); a node's custody
	// and the block are sums of them.
	label := dasLabel
	if d.cfg.sidecars {
		label = dasSidecarLabel
	}
	colBytes := make([]float64, dasColumns)
	block := 0.0
	for c := range dasColumns {
		if d.cfg.sidecars {
			colBytes[c] = float64(len(d.block.side[c]))
		} else {
			for _, w := range d.block.wire[c] {
				colBytes[c] += float64(len(w))
			}
		}
		block += colBytes[c]
	}
	// Per column, the last custodian's completion; columns some custodian never completed; columns
	// nobody custodies (possible at small n) apart.
	lastPerCol := make([]time.Duration, 0, dasColumns)
	short, unassigned := 0, 0
	for c := range dasColumns {
		if len(d.custodians[c]) == 0 {
			unassigned++
			continue
		}
		var last time.Duration
		ok := true
		for _, i := range d.custodians[c] {
			at, done := d.colAt[i][c]
			if !done {
				ok = false
				break
			}
			last = max(last, at)
		}
		if ok {
			lastPerCol = append(lastPerCol, last)
		} else {
			short++
		}
	}
	slices.Sort(lastPerCol)
	q := func(xs []time.Duration, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		return xs[int(float64(len(xs)-1)*p)].Round(time.Millisecond).String()
	}
	// Copies of own custody, per node other than the source, supernodes apart: payload bytes received
	// to completion (the driver's rxAtComp) and by this report (after the horizon), control bytes
	// received, and bytes written to the wire since publish (the fork's UploadStats, write side, so a
	// push cancelled in the queue does not count), each over the node's own custody's encoded bytes.
	type copies struct{ toComp, rxAll, ctrl, up []float64 }
	var regular, supers copies
	outside, received := int64(0), int64(0)
	exact, withheldNodes := 0, 0
	for i := 1; i < d.n; i++ {
		if d.sampler[i] {
			continue // a sampler custodies nothing: its line is apart (das samples, below)
		}
		own := 0.0
		for _, c := range d.custody[i] {
			own += colBytes[c]
		}
		_, _, rx, _ := s.tracers[i].Counts()
		cp := &regular
		if d.super[i] {
			cp = &supers
		}
		// With the payload beside the columns, its bytes are received on the segment topic and
		// counted by the same tracer: the columns' copies leave them out (the upload cannot).
		rxAtComp, payNow, payAtComp := int64(s.rxAtComp[i]), int64(0), int64(0)
		if d.cfg.payload {
			_, payNow = d.tracers[i].payloadCounts()
			if i < len(d.payloadRxAtComp) {
				payAtComp = d.payloadRxAtComp[i]
			}
		}
		cp.rxAll = append(cp.rxAll, float64(int64(rx)-payNow)/own)
		cp.ctrl = append(cp.ctrl, float64(s.tracers[i].ControlSeen().BytesRecv)/own)
		cp.up = append(cp.up, float64(nw.Pubsubs[i].UploadStats().AllBytes)/own)
		if s.compAt[i] > 0 {
			cp.toComp = append(cp.toComp, float64(rxAtComp-payAtComp)/own)
		}
		o, r := d.tracers[i].counts()
		outside += o
		received += r
		// The withholding known answer, per node: the columns it never completed are exactly its
		// withheld ones.
		if d.cfg.withhold > 0 && !d.super[i] {
			withheldNodes++
			ok := true
			for _, c := range d.custody[i] {
				_, done := d.colAt[i][c]
				if done == (c >= dasColumns-d.cfg.withhold) {
					ok = false
				}
			}
			if ok {
				exact++
			}
		}
	}
	qf := func(xs []float64, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		ys := append([]float64(nil), xs...)
		sort.Float64s(ys)
		return fmt.Sprintf("%.2f", ys[int(float64(len(ys)-1)*p)])
	}
	// qd is q for sorted short durations, to a tenth of a millisecond.
	qd := func(xs []time.Duration, p float64) string {
		if len(xs) == 0 {
			return "-"
		}
		return xs[int(float64(len(xs)-1)*p)].Round(100 * time.Microsecond).String()
	}
	cline := func(name string, c copies) string {
		return fmt.Sprintf("%s (%d): copies of own custody to completion median %s p99 %s, at the report median %s p99 %s, control median %s; upload in own custodies median %s max %s",
			name, len(c.rxAll), qf(c.toComp, 0.5), qf(c.toComp, 0.99), qf(c.rxAll, 0.5), qf(c.rxAll, 0.99), qf(c.ctrl, 0.5), qf(c.up, 0.5), qf(c.up, 1))
	}
	src := nw.Pubsubs[0].UploadStats()
	// The custodians' own completion times (supernodes and samplers apart): the timing the gate reads
	// by role, since a sampler's completion (its last sample, or at once with nothing to draw) would
	// move the summary line's percentile by construction.
	var custComp []time.Duration
	for i := 1; i < d.n; i++ {
		if !d.super[i] && !d.sampler[i] && len(d.custody[i]) > 0 && i < len(s.compAt) && s.compAt[i] > 0 {
			custComp = append(custComp, s.compAt[i])
		}
	}
	slices.Sort(custComp)
	out := []string{
		fmt.Sprintf("%s: columns complete at every custodian %d of %d (%d with no custodian left out), last custodian per column median %s max %s; source upload %.2f blocks written (%.2f of it data), a block %.3f MB on the wire; %s; custodians' completion p50 %s p99 %s over %d",
			label, len(lastPerCol), dasColumns-unassigned, unassigned, q(lastPerCol, 0.5), q(lastPerCol, 1), float64(src.AllBytes)/block, float64(src.PushBytes+src.AnswerBytes)/block, block/1e6, cline("custodians", regular),
			q(custComp, 0.5), q(custComp, 0.99), len(custComp)),
		fmt.Sprintf("das checks: stub verifier %d accepted, %d rejected; %d messages on another column's topic; %d data messages received on topics outside the node's columns (of %d); %d columns short at some custodian",
			d.accepts.Load(), d.rejects.Load(), d.misroute.Load(), outside, received, short),
	}
	if d.verifiers != nil {
		// Verification per node other than the source (supernodes included): CPU time spent,
		// calls and cells per call, and each message's wait from the validator to the verdict.
		var busy []float64
		calls, cells, largest := 0, 0, 0
		var waits []time.Duration
		for i := 1; i < d.n; i++ {
			v := d.verifiers[i]
			v.mu.Lock()
			busy = append(busy, float64(v.busy)/float64(time.Millisecond))
			calls += v.calls
			cells += v.cells
			largest = max(largest, v.largest)
			waits = append(waits, v.waits...)
			v.mu.Unlock()
		}
		slices.Sort(waits)
		out = append(out, fmt.Sprintf("das verification: %v + %v a cell per call, %d workers, batch %d cells (0: one message a call), batching wait %v; CPU per node ms median %s p99 %s max %s; %d calls, %.2f cells a call, largest %d; wait to verdict p50 %s p99 %s max %s over %d messages",
			d.cfg.verifyFixed, d.cfg.verifyPerCell, d.cfg.verifyWorkers, d.cfg.verifyBatch, d.cfg.verifyWait, qf(busy, 0.5), qf(busy, 0.99), qf(busy, 1),
			calls, float64(cells)/float64(max(1, calls)), largest, qd(waits, 0.5), qd(waits, 0.99), qd(waits, 1), len(waits)))
	}
	// Losses by class: RPCs dropped at a full outbound queue and messages a full subscription could
	// not take, as the node's tracer counted them.
	var drops, undeliv [3]int
	for i := range d.n {
		k := 2
		switch {
		case i == 0:
			k = 0
		case d.super[i]:
			k = 1
		}
		dr, un := s.tracers[i].Losses()
		drops[k] += dr
		undeliv[k] += un
	}
	var vqFull, vThrottled int64
	for _, tr := range d.tracers {
		q, th := tr.validationDrops()
		vqFull += q
		vThrottled += th
	}
	out = append(out, fmt.Sprintf("das losses: dropped RPCs source %d supernodes %d others %d; undeliverable source %d supernodes %d others %d; dropped before validation: queue full %d, throttled %d",
		drops[0], drops[1], drops[2], undeliv[0], undeliv[1], undeliv[2], vqFull, vThrottled))
	if len(d.superRows) > 0 {
		var parts []string
		for i := 1; i < d.n && len(parts) < 8; i++ {
			rc, ok := d.superRows[i]
			if !ok {
				continue
			}
			lo, sum := dasColumns, 0
			for _, x := range rc {
				lo, sum = min(lo, x), sum+x
			}
			parts = append(parts, fmt.Sprintf("node %d held %d cells, thinnest row %d", i, sum, lo))
		}
		out = append(out, "das supernode holdings at the report: "+strings.Join(parts, "; "))
	}
	if len(supers.rxAll) > 0 {
		out = append(out, "das "+cline("supernodes", supers))
	}
	if d.cfg.control {
		out = append(out, fmt.Sprintf("das control: one tampered cell of column 0 published by the source; rejects expected between 1 and its column-0 topic peers, %d",
			d.sourceLinks[0]))
	}
	if d.cfg.preseedFull+d.cfg.preseedMiss > 0 {
		// Completion per pre-seed class: a node holding every blob completes at the delay by
		// construction, so the driver's percentiles over all nodes mix three populations.
		var by [3][]time.Duration
		var short [3]int
		for i := 1; i < d.n; i++ {
			if d.super[i] {
				continue
			}
			if s.compAt[i] > 0 {
				by[d.preseed[i]] = append(by[d.preseed[i]], s.compAt[i])
			} else {
				short[d.preseed[i]]++
			}
		}
		for k := range by {
			slices.Sort(by[k])
		}
		// The share of each node's cells that came from a peer rather than its own mempool, per class.
		var share [3][]float64
		for i := 1; i < d.n; i++ {
			if d.super[i] {
				continue
			}
			l, g := d.fromLocal[i].Load(), d.fromGossip[i].Load()
			if l+g > 0 {
				share[d.preseed[i]] = append(share[d.preseed[i]], float64(g)/float64(l+g))
			}
		}
		out = append(out, fmt.Sprintf("das pre-seeding: %d cells submitted by pre-seeded nodes at +%v (before pubsub drops those already delivered); completion by class: every blob %d nodes p50 %s p99 %s (%d short), all but the last %d p50 %s p99 %s (%d short), none %d p50 %s p99 %s (%d short); cells first from a peer, median share by class: every blob %s, all but the last %s, none %s",
			d.preseedCells.Load(), d.cfg.preseedDelay,
			len(by[1]), q(by[1], 0.5), q(by[1], 0.99), short[1], len(by[2]), q(by[2], 0.5), q(by[2], 0.99), short[2], len(by[0]), q(by[0], 0.5), q(by[0], 0.99), short[0],
			qf(share[1], 0.5), qf(share[2], 0.5), qf(share[0], 0.5)))
	}
	if d.cfg.seacast {
		c := d.seacastTotal()
		out = append(out, fmt.Sprintf("seacast: the column topics on SEACAST's path (proxy-compat, the phase machinery under the type's budget): %d messages dispatched, %d peers pushed, %d offered, %d joins refused; the wire: %d v4 holdings absorbed, %d v4 WANTs, %d malformed or unknown entries ignored, %d v4 entries refused off the path; the accepted-chunk path: %d arrived from peers, %d own publications, %d accepted, %d rejected, %d ignored, %d pending (%d dup, %d refused, %d released, %d expired), %d expired-group chunks dropped at admission, %d fills with a holding attempted, %d duplicates unacknowledged, %d acknowledged at the send; the store: %d cells filed, %d asks answered from it; %d WANTs sent, %d chunks admitted by WANT; %d B of RPCs Publish dispatched on the path's topics (answers and holdings sent apart not in it); v4 WANTs by kind: %d standing, %d routed; the live window %d slots: %d future-slot chunks ignored, %d groups expired by the window, %d tombstones dropped, %d slot regressions; ties: %d tied, %d offers passed over for a tied sender, %d forgeries dropped at the header, %d ties turned into offers, %d pending copies gone with their sender; the second-ask rule: %d offers passed over for an open ask, %d retries deferred; an ask with its offer: %d promises closed, %d queued asks dropped at the writer; the IHAVE limits: %d asks held back, %d retried at the heartbeat",
			c.Forwarded.Load(), c.Pushed.Load(), c.Offered.Load(), c.Refused.Load(),
			c.HoldingsV4.Load(), c.WantsV4.Load(), c.Malformed.Load(), c.OffPath.Load(),
			c.Arrived.Load(), c.Own.Load(), c.Accepted.Load(), c.Rejected.Load(), c.Ignored.Load(), c.Pending.Load(), c.PendingDup.Load(), c.PendingRefused.Load(), c.Released.Load(), c.Expired.Load(), c.ExpiredDropped.Load(), c.HoldingsSent.Load(), c.DupUnacked.Load(), c.DupAcked.Load(), c.Stored.Load(), c.ServedFromStore.Load(), c.WantsSent.Load(), c.AdmittedByWant.Load(), c.WriteBytes.Load(), c.WantsStanding.Load(), c.WantsRouted.Load(),
			d.cfg.seacastWindow, c.Future.Load(), c.WindowExpired.Load(), c.TombstonesDropped.Load(), c.SlotRegress.Load(),
			c.Tied.Load(), c.TiedPassedOver.Load(), c.Forged.Load(), c.TiesToOffers.Load(), c.PendingGone.Load(),
			c.AskOutstanding.Load(), c.RetryDeferred.Load(), c.F13Closed.Load(), c.F13AskDropped.Load(), c.HeldBack.Load(), c.HeldBackRetried.Load()))
		out = append(out, fmt.Sprintf("seacast part 2: the standing table: %d requests kept, %d served, %d refused by a full queue, %d skipped at the limit, %d expired, %d asks refused at SERVE_LIMIT; the routed WANT: %d passed on, %d refused at FORWARD_LIMIT, %d without a link, %d stepped beyond one; %d asks outside may_be_asked; the sampler: %d samples, %d asks (%d first-phase, %d second-phase, %d routed), %d held, %d deferred to the second phase, %d arrived, %d missing, %d expired; typed gossip: %d jobs, %d ids offered, %d heartbeats with nothing to queue, %d forwards announced to every joined peer; expiry: %d queued v4 entries discarded",
			c.StandingKept.Load(), c.StandingServed.Load(), c.StandingRefused.Load(), c.StandingLimited.Load(), c.StandingExpired.Load(), c.ServeLimited.Load(),
			c.Routed.Load(), c.RouteRefused.Load(), c.RouteNoLink.Load(), c.RouteStepped.Load(), c.AskOutside.Load(),
			c.Samples.Load(), c.SamplesAsked.Load(), c.SamplesFirst.Load(), c.SamplesSecond.Load(), c.SamplesRouted.Load(), c.SamplesHeld.Load(), c.SamplesDeferred.Load(), c.SamplesArrived.Load(), c.SamplesMissing.Load(), c.SamplesExpired.Load(),
			c.GossipJobs.Load(), c.GossipIdsOffered.Load(), c.GossipAllJoined.Load(), c.AnnouncedAllJoined.Load(), c.ExpiredV4Discards.Load()))
		jp := "off"
		if d.cfg.joinPush {
			jp = "on"
		}
		out = append(out, fmt.Sprintf("seacast part 6: join_push %s: %d GRAFTs accepted and %d own GRAFTs into a column topic's mesh, %d groups and %d ids offered at them; the source's offers to a peer it pushed the chunk: %d (v0.7's single offer, want 0)",
			jp, c.JoinPushAccepted.Load(), c.JoinPushOwn.Load(), c.JoinPushGroups.Load(), c.JoinPushIDs.Load(), c.SourceOfferOverlap.Load()))
	}
	if d.cfg.samplersPct > 0 {
		out = append(out, d.samplesLine(s, nw)...)
	}
	if d.cfg.rowSubnets > 0 {
		out = append(out, d.rowsLine()) // the rows live or the floors alone (das_rows_test.go)
		if d.cfg.rowsLive() && d.cfg.withhold > 0 {
			out = append(out, d.ka7bLine()) // both arms, one instrument
		}
		if d.cfg.machine {
			out = append(out, d.machineLine())
			if d.cfg.rowsLive() {
				out = append(out, d.rowsByCaseLine()) // known answer 12 (das_order_test.go)
				out = append(out, d.verdictsLine())   // the probe's verdicts by claimant (das_order_test.go)
			}
		}
	}
	if d.cfg.seacast {
		out = append(out, d.orderingLine()) // the ordering checks (das_order_test.go), every SEACAST cell
	}
	if d.cfg.withhold > 0 {
		out = append(out, d.knownAnswer7Line()) // the short set at the deadline (das_rows_test.go)
	}
	out = append(out, memoryLine())
	if d.cfg.withhold > 0 {
		out = append(out, fmt.Sprintf("das withholding: the source published %d of %d columns; known answer without repair: %d nodes can complete, %d completed; %d of %d custodians short of exactly their withheld columns",
			dasColumns-d.cfg.withhold, dasColumns, d.predictedComplete(), s.completed, exact, withheldNodes))
	}
	if d.cfg.superPct > 0 {
		out = append(out, fmt.Sprintf("das reconstruction: %d supernodes rebuilt %d rows, first scheduled at %v, last at %v, submitting %d cells",
			len(d.reconBy), d.reconRows.Load(), d.reconFirst.Round(time.Millisecond), d.reconLast.Round(time.Millisecond), d.reconCells.Load()))
	}
	if d.trace != nil {
		d.trace.mu.Lock()
		recs, recon := len(d.trace.recs), len(d.trace.recon)
		d.trace.mu.Unlock()
		if err := d.dumpTrace(s.msg); err != nil {
			out = append(out, fmt.Sprintf("das trace: block %d not written: %v", s.msg, err))
		} else {
			out = append(out, fmt.Sprintf("das trace: block %d, %d first copies and %d reconstructions written to %s.m%d.tsv.gz", s.msg, recs, recon, d.cfg.trace, s.msg))
		}
	}
	if d.pull != nil {
		if written, other, err := d.dumpPull(s.msg); err != nil {
			out = append(out, fmt.Sprintf("das pull trace: block %d not written: %v", s.msg, err))
		} else {
			out = append(out, fmt.Sprintf("das pull trace: block %d, %d events written to %s.pull.m%d.tsv.gz (%d on other roots left out)", s.msg, written, d.cfg.trace, s.msg, other))
		}
	}
	if d.cfg.payload {
		// The payload beside the columns: its completion per node other than the source, and its
		// copies per node as the segment topic's data messages received over the segments.
		var at []time.Duration
		var rx []float64
		for i := 1; i < d.n; i++ {
			if i < len(d.payloadAt) && d.payloadAt[i] > 0 {
				at = append(at, d.payloadAt[i])
			}
			pm, _ := d.tracers[i].payloadCounts()
			rx = append(rx, float64(pm)/float64(max(1, len(d.payloadArm.msgs))))
		}
		sort.Slice(at, func(a, b int) bool { return at[a] < at[b] })
		// The incomplete nodes, each with its segments held, its segment-topic mesh at the publish,
		// its hops from the source over that mesh (the union of the nodes' views, undirected), its
		// short mesh peers, and its uplink; the complete nodes' medians beside them. The mesh is
		// the publish-time snapshot: this report runs after the unsubscribe has pruned every mesh.
		isShort := make([]bool, d.n)
		for i := 1; i < d.n; i++ {
			isShort[i] = !(i < len(d.payloadAt) && d.payloadAt[i] > 0)
		}
		adj := make([][]int, d.n)
		for i := range d.payloadMeshPeers {
			for _, p := range d.payloadMeshPeers[i] {
				if j, ok := d.peerIdx[p]; ok {
					adj[i] = append(adj[i], j)
					adj[j] = append(adj[j], i)
				}
			}
		}
		hops := make([]int, d.n)
		for i := range hops {
			hops[i] = -1
		}
		hops[0] = 0
		for q := []int{0}; len(q) > 0; {
			i := q[0]
			q = q[1:]
			for _, j := range adj[i] {
				if hops[j] < 0 {
					hops[j] = hops[i] + 1
					q = append(q, j)
				}
			}
		}
		var short []string
		var meshDone, meshShort, hopsDone, hopsShort, nbrDone, nbrShort, loadDone, loadShort, owdDone, owdShort []float64
		// A node's mean one-way delay to its segment-topic mesh peers, from the cell's latency model.
		owdTo := func(i int) float64 {
			if d.geo.oneWay == nil || i >= len(d.payloadMeshPeers) || len(d.payloadMeshPeers[i]) == 0 {
				return 0
			}
			sum, n := 0.0, 0
			for _, p := range d.payloadMeshPeers[i] {
				if j, ok := d.peerIdx[p]; ok {
					sum += float64(d.geo.oneWay(i, j).Milliseconds())
					n++
				}
			}
			if n == 0 {
				return 0
			}
			return sum / float64(n)
		}
		// A node's column load: its custodian links summed over its custody (linksPerNodeCol is
		// indexed node-major over the custody list, node 0 excluded).
		load := make([]int, d.n)
		pos := 0
		for i := 1; i < d.n && pos < len(d.linksPerNodeCol); i++ {
			for range d.custody[i] {
				if pos < len(d.linksPerNodeCol) {
					load[i] += d.linksPerNodeCol[pos]
					pos++
				}
			}
		}
		for i := 1; i < d.n; i++ {
			m := float64(0)
			if i < len(d.payloadMesh) {
				m = float64(d.payloadMesh[i])
			}
			shortNbrs := 0
			seenNbr := map[int]bool{}
			for _, j := range adj[i] {
				if !seenNbr[j] && isShort[j] {
					shortNbrs++
				}
				seenNbr[j] = true
			}
			nbr := float64(0)
			if len(seenNbr) > 0 {
				nbr = float64(shortNbrs) / float64(len(seenNbr))
			}
			if !isShort[i] {
				meshDone = append(meshDone, m)
				hopsDone = append(hopsDone, float64(hops[i]))
				nbrDone = append(nbrDone, nbr)
				loadDone = append(loadDone, float64(load[i]))
				owdDone = append(owdDone, owdTo(i))
				continue
			}
			meshShort = append(meshShort, m)
			hopsShort = append(hopsShort, float64(hops[i]))
			nbrShort = append(nbrShort, nbr)
			loadShort = append(loadShort, float64(load[i]))
			owdShort = append(owdShort, owdTo(i))
			heldN := int64(0)
			if i < len(d.payloadHeld) {
				heldN = d.payloadHeld[i].Load()
			}
			up := 0
			if i < len(d.uplinks) {
				up = d.uplinks[i] / 1e6
			}
			short = append(short, fmt.Sprintf("%d(%d/%d m%d h%d s%d/%d l%d owd%.0f %dM)", i, heldN, len(d.payloadArm.msgs), int(m), hops[i], shortNbrs, len(seenNbr), load[i], owdTo(i), up))
		}
		out = append(out, fmt.Sprintf("payload short nodes at publish (held/segments, mesh on the segment topic, hops from the source over it, short mesh peers/mesh peers, custodian links over its columns, mean one-way ms to its mesh peers, uplink): %s; medians complete/short: mesh %s/%s, hops %s/%s, short-peer share %s/%s, custodian links %s/%s, one-way ms %s/%s",
			strings.Join(short, " "), qf(meshDone, 0.5), qf(meshShort, 0.5), qf(hopsDone, 0.5), qf(hopsShort, 0.5), qf(nbrDone, 0.5), qf(nbrShort, 0.5), qf(loadDone, 0.5), qf(loadShort, 0.5), qf(owdDone, 0.5), qf(owdShort, 0.5)))
		// The count at the horizon (the deadline): a watcher completing after it, which the driver's
		// wait for the columns can let in, is in the count above and not in this one.
		byDL := "no horizon snapshot"
		if d.horizonAt > 0 {
			n := 0
			for _, a := range at {
				if a <= d.horizonAt {
					n++
				}
			}
			byDL = fmt.Sprintf("%d of %d by the horizon at %dms", n, d.n-1, d.horizonAt.Milliseconds())
		}
		out = append(out, fmt.Sprintf("payload beside the columns (SEGMENT_DAS_PAYLOAD, the phase path on the segment topic: %d segments, %d B): complete %d of %d, p50 %s p90 %s p99 %s last %s (%s); copies per node median %s p99 %s; the columns' copies above leave the payload's bytes out, their upload does not",
			len(d.payloadArm.msgs), d.payloadArm.total, len(at), d.n-1, q(at, 0.5), q(at, 0.9), q(at, 0.99), q(at, 1), byDL, qf(rx, 0.5), qf(rx, 0.99)))
	}
	return out
}

// dasTracer counts, per node, the data messages received and those on a topic the node did not
// join: nothing may be pushed outside a node's interest (I3), which the topics make structural and
// this checks.
type dasTracer struct {
	mu                sync.Mutex
	joined            map[string]bool
	mesh              map[string]map[peer.ID]int // per topic, the peers grafted (the dump's mesh records)
	outside, received int64
	// payloadRx and payloadBytes are the payload's data messages received on the segment topic and
	// their bytes (SEGMENT_DAS_PAYLOAD), kept out of the columns' copies.
	payloadRx, payloadBytes int64
	// queueFull and throttled are the messages pubsub dropped before validation: its validation
	// queue full, or its concurrency limits reached (a priced check runs asynchronously).
	queueFull, throttled int64
}

func (d *dasTracer) RejectMessage(_ *pubsub.Message, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch reason {
	case pubsub.RejectValidationQueueFull:
		d.queueFull++
	case pubsub.RejectValidationThrottled:
		d.throttled++
	}
}

func (d *dasTracer) validationDrops() (queueFull, throttled int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.queueFull, d.throttled
}

func (d *dasTracer) join(topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.joined == nil {
		d.joined = map[string]bool{}
	}
	d.joined[topic] = true
}

func (d *dasTracer) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.outside, d.received, d.payloadRx, d.payloadBytes, d.queueFull, d.throttled = 0, 0, 0, 0, 0, 0
}

func (d *dasTracer) counts() (outside, received int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.outside, d.received
}

// payloadCounts is the payload's data messages received on the segment topic and their bytes
// (SEGMENT_DAS_PAYLOAD).
func (d *dasTracer) payloadCounts() (msgs, bytes int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.payloadRx, d.payloadBytes
}

func (d *dasTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc == nil || len(rpc.GetPublish()) == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, m := range rpc.GetPublish() {
		if m.GetTopic() == segmentTopic() {
			d.payloadRx++
			d.payloadBytes += int64(len(m.GetData()))
			continue
		}
		if !strings.HasPrefix(m.GetTopic(), segmentTopic()+"/col/") {
			continue
		}
		d.received++
		if !d.joined[m.GetTopic()] {
			d.outside++
		}
	}
}

func (*dasTracer) SendRPC(*pubsub.RPC, peer.ID)             {}
func (*dasTracer) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*dasTracer) OnClosedOutboundStream(peer.ID)           {}
func (*dasTracer) Join(string)                              {}
func (*dasTracer) Leave(string)                             {}

// Graft and Prune keep the mesh per topic, read at a block's publish for the dump.
func (d *dasTracer) Graft(p peer.ID, topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mesh == nil {
		d.mesh = map[string]map[peer.ID]int{}
	}
	if d.mesh[topic] == nil {
		d.mesh[topic] = map[peer.ID]int{}
	}
	d.mesh[topic][p]++
}

func (d *dasTracer) Prune(p peer.ID, topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.mesh != nil && d.mesh[topic] != nil {
		d.mesh[topic][p]--
	}
}

// meshOf is the topic's mesh peers as the tracer saw them.
func (d *dasTracer) meshOf(topic string) []peer.ID {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []peer.ID
	for p, k := range d.mesh[topic] {
		if k > 0 {
			out = append(out, p)
		}
	}
	return out
}
func (*dasTracer) ValidateMessage(*pubsub.Message)      {}
func (*dasTracer) DeliverMessage(*pubsub.Message)       {}
func (*dasTracer) DuplicateMessage(*pubsub.Message)     {}
func (*dasTracer) ThrottlePeer(peer.ID)                 {}
func (*dasTracer) DropRPC(*pubsub.RPC, peer.ID)         {}
func (*dasTracer) UndeliverableMessage(*pubsub.Message) {}
func (*dasTracer) AddPeer(peer.ID, protocol.ID)         {}
func (*dasTracer) RemovePeer(peer.ID)                   {}

// dasRowSubnet is EIP-8371's get_row_subnet over a node id: bytes 8 to 16 of its hash, little
// endian, modulo the subnet count (the toy's row_subnet).
func dasRowSubnet(id enode.ID, count int) int {
	h := sha256.Sum256(id[:])
	return int(binary.LittleEndian.Uint64(h[8:16]) % uint64(count)) // lint:ignore uintcast -- a subnet index.
}

// xcShape is the dump's shape record: the links shape() added, each with its pass and the
// latency model's one-way delay, and the floors.
func (d *dasState) xcShape(geo cellGeo) xcShapeRecord {
	rec := xcShapeRecord{Kind: "shape", Edges: make([]xcShapeEdge, len(d.shaped)), Floor: d.cfg.floor, SourceFloor: d.cfg.sourceFloor, RepairFloor: d.cfg.repairFloor}
	for i, e := range d.shaped {
		e.OWD = float64(geo.oneWay(e.A, e.B).Microseconds()) / 1000
		rec.Edges[i] = e
	}
	return rec
}

// xcDas is the dump's assignment record.
func (d *dasState) xcDas() xcDasRecord {
	rec := xcDasRecord{Kind: "das", Columns: dasColumns, Rows: d.cfg.rows, CellBytes: d.cfg.cellBytes, ProofBytes: dasProofBytes, Cgc: d.cfg.cgc,
		Custody: make([][]int, d.n), Supernodes: []int{}, Reconstructors: []int{}, RowSubnet: make([]*int, d.n), Samplers: []int{}, RowSubnets: d.cfg.rowSubnets}
	for i := range d.n {
		rec.Custody[i] = append([]int{}, d.custody[i]...)
		if len(d.custody[i]) == dasColumns {
			rec.Supernodes = append(rec.Supernodes, i)
		}
		if d.recon[i] {
			rec.Reconstructors = append(rec.Reconstructors, i)
		}
		if d.sampler[i] {
			rec.Samplers = append(rec.Samplers, i)
		}
		if d.rowSubnet[i] >= 0 {
			s := d.rowSubnet[i]
			rec.RowSubnet[i] = &s
		}
	}
	if d.cfg.verifies() {
		rec.VerifyUS = &struct {
			Fixed   int64 `json:"fixed"`
			PerCell int64 `json:"per_cell"`
		}{d.cfg.verifyFixed.Microseconds(), d.cfg.verifyPerCell.Microseconds()}
	}
	return rec
}

// xcBlock is the dump's block record: node pub proposes block m, the source withholds the last
// columns, the pre-seeded nodes hold every blob or every blob but the last.
func (d *dasState) xcBlock(m, pub int) xcBlockRecord {
	rec := xcBlockRecord{Kind: "block", Msg: m, Proposer: pub, Withheld: []int{}}
	for c := dasColumns - d.cfg.withhold; c < dasColumns; c++ {
		rec.Withheld = append(rec.Withheld, c)
	}
	rec.Preseeded.Full, rec.Preseeded.Miss = []int{}, []int{}
	for i := range d.n {
		switch d.preseed[i] {
		case 1:
			rec.Preseeded.Full = append(rec.Preseeded.Full, i)
		case 2:
			rec.Preseeded.Miss = append(rec.Preseeded.Miss, i)
		}
	}
	return rec
}

// xcTopicMeshes is one mesh record per column topic at block m's publish: every node's mesh
// peers in it, empty for a node not in the topic.
func (d *dasState) xcTopicMeshes(m, pub int) []xcTopicMeshRecord {
	out := make([]xcTopicMeshRecord, 0, dasColumns)
	for c := range dasColumns {
		rec := xcTopicMeshRecord{Kind: "mesh", Msg: m, Topic: fmt.Sprintf("col/%d", c), Pub: pub, Mesh: make([][]int, d.n)}
		for i, tr := range d.tracers {
			ps := []int{}
			for _, p := range tr.meshOf(dasTopic(c)) {
				if j, ok := d.peerIdx[p]; ok {
					ps = append(ps, j)
				}
			}
			sort.Ints(ps)
			rec.Mesh[i] = ps
		}
		out = append(out, rec)
	}
	return out
}

// TestDasRowSubnetKnownAnswer pins the row-subnet draw to the toy's row_subnet (the spec's toy/scenario.py)
// on fixed ids: EIP-8371's get_row_subnet over dasNodeID at seed 7, computed with the toy's rule
// on 2026-11-01 (sha256 of the id, bytes 8 to 16 little endian, modulo the count).
func TestDasRowSubnetKnownAnswer(t *testing.T) {
	want32 := map[int]int{1: 7, 2: 22, 3: 25, 4: 22}
	want128 := map[int]int{1: 7, 2: 118, 3: 57, 4: 118}
	for i := 1; i <= 4; i++ {
		id := dasNodeID(7, i)
		require.Equal(t, want32[i], dasRowSubnet(id, 32), fmt.Sprintf("node %d, 32 subnets", i))
		require.Equal(t, want128[i], dasRowSubnet(id, 128), fmt.Sprintf("node %d, 128 subnets", i))
	}
}

// TestDasShapePasses checks the shape record against graphLine's counts, and the rows network's
// repair floor: every row member has the floor's custodian links, or all there are, for every
// column it does not custody. With row subnets and the repair floor but no reconstructors, the
// first two passes' links are the plain cell's exactly; reconstructors change the custodians and
// so the floors' draws.
func TestDasShapePasses(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_DEGREE", "70")
	t.Setenv("SEGMENT_SEED", "7")
	base := meshGraph(t, 500)
	plain := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2}
	d0 := newDasState(t, plain, 500, 7)
	e0 := d0.shape(append([]edge(nil), base...))
	require.Equal(t, len(e0)-len(base), len(d0.shaped))
	require.Equal(t, d0.addedCustody+d0.addedSource, len(d0.shaped))
	// Row subnets and the repair floor alone: the floors' passes are the plain cell's, link for link.
	norecon := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1}
	dn := newDasState(t, norecon, 500, 7)
	dn.shape(append([]edge(nil), base...))
	require.Equal(t, d0.addedCustody, dn.addedCustody)
	require.Equal(t, d0.addedSource, dn.addedSource)
	for i := range d0.shaped {
		require.Equal(t, d0.shaped[i], dn.shaped[i], fmt.Sprintf("added link %d", i))
	}
	require.Equal(t, true, dn.addedSubnet > 0, "the subnet floor added links")
	require.Equal(t, true, dn.addedRepair > 0, "the repair floor added links without reconstructors")
	rows := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, reconPct: 10, repairFloor: 1}
	d1 := newDasState(t, rows, 500, 7)
	e1 := d1.shape(append([]edge(nil), base...))
	require.Equal(t, len(e1)-len(base), len(d1.shaped))
	require.Equal(t, d1.addedCustody+d1.addedSource+d1.addedSubnet+d1.addedRepair, len(d1.shaped))
	require.Equal(t, true, d1.addedRepair > 0, "the repair floor added links")
	recon := 0
	for i := range 500 {
		if d1.recon[i] {
			recon++
			require.Equal(t, 64, len(d1.custody[i]), fmt.Sprintf("reconstructor %d", i))
		}
		if i > 0 {
			require.Equal(t, true, d1.rowSubnet[i] >= 0 && d1.rowSubnet[i] < 32, fmt.Sprintf("node %d's subnet", i))
		}
	}
	require.Equal(t, 50, recon, "10 % of 499, rounded")
	// The floors hold: each member, each column it lacks, at least one custodian link or none
	// exist; and each member has min(6, members - 1) fellow members of its subnet as links.
	conns := make([]map[int]bool, 500)
	for i := range conns {
		conns[i] = map[int]bool{}
	}
	for _, e := range e1 {
		conns[e.A][e.B], conns[e.B][e.A] = true, true
	}
	members := make([]int, 32)
	for v := 1; v < 500; v++ {
		members[d1.rowSubnet[v]]++
	}
	for v := 1; v < 500; v++ {
		fellows := 0
		for u := range conns[v] {
			if u != 0 && d1.rowSubnet[u] == d1.rowSubnet[v] {
				fellows++
			}
		}
		require.Equal(t, true, fellows >= min(6, members[d1.rowSubnet[v]]-1), fmt.Sprintf("node %d has %d fellow members of subnet %d (of %d)", v, fellows, d1.rowSubnet[v], members[d1.rowSubnet[v]]))
	}
	for v := 1; v < 500; v++ {
		for c := range dasColumns {
			if _, ok := slices.BinarySearch(d1.custody[v], c); ok || len(d1.custodians[c]) == 0 {
				continue
			}
			have := 0
			for _, u := range d1.custodians[c] {
				if u != v && conns[v][u] {
					have++
				}
			}
			require.Equal(t, true, have >= 1, fmt.Sprintf("node %d has no custodian link for column %d", v, c))
		}
	}
	t.Logf("%s", d1.graphLine())
}

// TestDasCustodyKnownAnswer pins the custody draw to the toy's custody_columns
// (the spec's toy/scenario.py) on fixed ids: the same function, das-core's get_custody_groups.
func TestDasCustodyKnownAnswer(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	// The toy's values: scenario.custody_columns over sha256("dasnode1" ‖ LE64(7) ‖ LE64(i)), dasNodeID at
	// seed 7, computed with the spec's toy on 2026-10-21.
	want := map[int][]int{
		1: {45, 58, 65, 75, 90, 100, 115, 126},
		2: {8, 15, 18, 37, 79, 108, 115, 125},
		3: {6, 17, 66, 77, 106, 109, 121, 124},
		4: {2, 10, 54, 65, 79, 95, 99, 108},
	}
	for i, cols := range want {
		got := dasCustody(t, dasNodeID(7, i), 8)
		require.DeepEqual(t, cols, got, fmt.Sprintf("node %d", i))
	}
	all := dasCustody(t, dasNodeID(7, 1), 128)
	require.Equal(t, 128, len(all))
}

// TestDasCellsAndStubVerifier checks the block's layout and the stub verifier's verdicts.
func TestDasCellsAndStubVerifier(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	forceStructuredIDs = true
	defer func() { forceStructuredIDs = false }()
	cfg := &dasConfig{rows: 32, cellBytes: 2048}
	b1, b2 := dasBuild(t, cfg, 1), dasBuild(t, cfg, 2)
	require.Equal(t, dasColumns*32, len(b1.arm.known))
	roots := map[[32]byte]bool{}
	for _, b := range []*dasBlock{b1, b2} {
		for _, r := range b.roots {
			roots[r] = true
		}
	}
	require.Equal(t, 2*dasColumns, len(roots))
	id := structuredMsgID(make([]byte, 32))
	topic := dasTopic(5)
	k, ok := segIDKey(id(&pubsubpb.Message{Data: b1.wire[5][7], Topic: &topic}))
	require.Equal(t, true, ok)
	require.Equal(t, uint32(7), k.index)
	require.Equal(t, b1.roots[5], k.group)
	require.Equal(t, true, dasVerify(b1.wire[5][7], 5, 32, 2048))
	require.Equal(t, false, dasVerify(b1.wire[5][7], 6, 32, 2048), "a cell on another column's topic")
	// A flipped data byte and a flipped proof byte, re-encoded.
	for _, at := range []int{segIDPrefixLen + 100, segIDPrefixLen + 2048 + 3} {
		decoded, err := encoder.DecodeSnappy(b1.wire[5][7], params.BeaconConfig().MaxPayloadSize)
		require.NoError(t, err)
		seg := append([]byte(nil), decoded[sszBytesFieldOffset:]...)
		seg[at] ^= 1
		var buf bytes.Buffer
		_, err = encoder.SszNetworkEncoder{}.EncodeGossip(&buf, &ethpb.ExecutionPayloadSegment{Segment: seg})
		require.NoError(t, err)
		require.Equal(t, false, dasVerify(buf.Bytes(), 5, 32, 2048), fmt.Sprintf("byte %d flipped", at))
	}
}

// TestDasSidecarsAndStubVerifier checks the whole arm's sidecars: one per column, of a sidecar's
// size, accepted on their own column, rejected on another column's topic and with a flipped cell
// byte.
func TestDasSidecarsAndStubVerifier(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	cfg := &dasConfig{rows: 32, cellBytes: 2048, sidecars: true}
	b := dasBuild(t, cfg, 2)
	require.Equal(t, dasColumns, len(b.sideArm.known))
	// Fulu's DataColumnSidecar of 32 blobs: 8 + 32 x 2048 + 2 x 32 x 48 + 208 + 4 x 32 + 3 offsets x 4
	// = 68 964 bytes of SSZ; snappy shrinks only the zero bytes of the small integers.
	require.Equal(t, true, len(b.side[5]) > 68900 && len(b.side[5]) < 69400, fmt.Sprintf("sidecar %d B", len(b.side[5])))
	require.Equal(t, true, dasVerifySidecar(b.side[5], 5, 32, 2048))
	require.Equal(t, false, dasVerifySidecar(b.side[5], 6, 32, 2048), "a sidecar on another column's topic")
	sc := &ethpb.DataColumnSidecar{}
	require.NoError(t, (encoder.SszNetworkEncoder{}).DecodeGossip(b.side[5], sc))
	sc.Column[7][100] ^= 1
	var buf bytes.Buffer
	_, err := encoder.SszNetworkEncoder{}.EncodeGossip(&buf, sc)
	require.NoError(t, err)
	require.Equal(t, false, dasVerifySidecar(buf.Bytes(), 5, 32, 2048), "a flipped cell byte")
	t.Logf("sidecar %d B on the wire, block %d B as sidecars and %d B as cells", len(b.side[5]), b.sideArm.total, b.arm.total)
}

// TestDasVerifierBatches checks the verification CPU's virtual time: 64 single cells at once on two
// workers cost 64 calls of fixed + per cell without a batch, the last verdict after 32 calls on each
// worker; with a batch of 32, the cells that wait share calls of at most 32 cells, fewer and sooner.
func TestDasVerifierBatches(t *testing.T) {
	for _, batch := range []int{0, 32} {
		synctest.Test(t, func(t *testing.T) {
			v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 2, verifyBatch: batch})
			start := time.Now()
			var wg sync.WaitGroup
			for range 64 {
				wg.Go(func() { v.verify(1) })
			}
			wg.Wait()
			took := time.Since(start)
			require.Equal(t, 64, v.cells)
			require.Equal(t, 64, len(v.waits))
			if batch == 0 {
				require.Equal(t, 64, v.calls)
				require.Equal(t, 1, v.largest)
				require.Equal(t, 32*2500*time.Microsecond, took)
				return
			}
			require.Equal(t, true, v.calls >= 3 && v.calls <= 6, fmt.Sprintf("%d calls", v.calls))
			require.Equal(t, true, v.largest <= 32, fmt.Sprintf("largest call %d cells", v.largest))
			require.Equal(t, true, took < 20*time.Millisecond, fmt.Sprintf("took %v", took))
		})
	}
	// A full batch cuts the wait short: 64 cells at once on one worker with a 5 ms wait start their
	// call at once and get their verdict after 2.3 + 64 x 0.2 ms.
	synctest.Test(t, func(t *testing.T) {
		v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 1, verifyBatch: 64, verifyWait: 5 * time.Millisecond})
		start := time.Now()
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() { v.verify(1) })
		}
		wg.Wait()
		require.Equal(t, 1, v.calls)
		require.Equal(t, 2300*time.Microsecond+64*200*time.Microsecond, time.Since(start))
	})
	// Two full batches wake two waiting workers: 128 cells at once on two workers with a 5 ms wait
	// start both calls at once (a single wake-up token woke only one).
	synctest.Test(t, func(t *testing.T) {
		v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 2, verifyBatch: 64, verifyWait: 5 * time.Millisecond})
		start := time.Now()
		var wg sync.WaitGroup
		for range 128 {
			wg.Go(func() { v.verify(1) })
		}
		wg.Wait()
		require.Equal(t, 2, v.calls)
		require.Equal(t, 2300*time.Microsecond+64*200*time.Microsecond, time.Since(start))
	})
	// The batching wait: ten cells a millisecond apart on one worker with a 5 ms wait go in two
	// calls (the first after 5 ms holds the six arrived by then), not ten.
	synctest.Test(t, func(t *testing.T) {
		v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 1, verifyBatch: 64, verifyWait: 5 * time.Millisecond})
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() { v.verify(1) })
			time.Sleep(time.Millisecond)
		}
		wg.Wait()
		require.Equal(t, 10, v.cells)
		require.Equal(t, true, v.calls == 2, fmt.Sprintf("%d calls", v.calls))
	})
	// The adaptive wait: a cell at an idle verifier starts at once (2.5 ms, not 7.5); ten cells a
	// millisecond apart on two workers batch behind the call that runs, in fewer calls than cells.
	for _, ten := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			v := newDasVerifier(&dasConfig{verifyFixed: 2300 * time.Microsecond, verifyPerCell: 200 * time.Microsecond, verifyWorkers: 2, verifyBatch: 64,
				verifyWait: 5 * time.Millisecond, verifyAdapt: true})
			if !ten {
				start := time.Now()
				v.verify(1)
				require.Equal(t, 2500*time.Microsecond, time.Since(start))
				return
			}
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() { v.verify(1) })
				time.Sleep(time.Millisecond)
			}
			wg.Wait()
			require.Equal(t, 10, v.cells)
			require.Equal(t, 2500*time.Microsecond, v.waits[0])
			require.Equal(t, true, v.calls >= 3 && v.calls <= 6, fmt.Sprintf("%d calls", v.calls))
		})
	}
}

// TestDasTracerOutsideCustody is the I3 counter's positive control: a cell on a topic the node did
// not join is counted, one on a joined topic is not.
func TestDasTracerOutsideCustody(t *testing.T) {
	tr := &dasTracer{}
	tr.join(dasTopic(3))
	in, out := dasTopic(3), dasTopic(4)
	tr.RecvRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: []*pubsubpb.Message{{Topic: &in}, {Topic: &out}, {Topic: &out}}}})
	o, r := tr.counts()
	require.Equal(t, int64(2), o)
	require.Equal(t, int64(3), r)
}

// TestDasGraphFloor checks the custodian-link floor on a 500-node draw at degree 70: every node has
// cfg.floor custodian links for each of its columns, or every other custodian, and the source
// cfg.sourceFloor for every column.
func TestDasGraphFloor(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2}
	const n = 500
	d := newDasState(t, cfg, n, 7)
	base, err := randomRegular(n, 70, 7)
	require.NoError(t, err)
	edges := d.shape(base)
	adj := make([]map[int]bool, n)
	for i := range adj {
		adj[i] = map[int]bool{}
	}
	for _, e := range edges {
		adj[e.A][e.B], adj[e.B][e.A] = true, true
	}
	for v := 1; v < n; v++ {
		for _, c := range d.custody[v] {
			k := 0
			for u := range adj[v] {
				if u != 0 && slices.Contains(d.custody[u], c) {
					k++
				}
			}
			require.Equal(t, true, k >= min(cfg.floor, len(d.custodians[c])-1), fmt.Sprintf("node %d column %d: %d custodian links", v, c, k))
		}
	}
	for c := range dasColumns {
		require.Equal(t, true, d.sourceLinks[c] >= min(cfg.sourceFloor, len(d.custodians[c])), fmt.Sprintf("source column %d", c))
	}
	t.Logf("%s", d.graphLine())
}

// TestDasCoverageFloor is D12's floor (protocol-v2 §1.3, §4.1's keep_coverage) at
// n = 500 with 20 % samplers, on random regular graphs of 16 and 70 links, with and without 5 %
// supernodes. The recount is independent of the pass: per sampler and column, the links to
// custodians of ordinary custody, and the high-custody links' share, each serving at most
// COVER_HIGH columns, must close what those leave short. Without the floor (the control) some
// sampler is short at 16 links and nothing is added; with it, no pair is left short, and no link is
// added twice.
func TestDasCoverageFloor(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	const n = 500
	for _, c := range []struct {
		degree, super, cover int
	}{{16, 0, 0}, {16, 0, 2}, {70, 0, 2}, {16, 5, 2}} {
		cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, seacast: true, samplersPct: 20, samples: 8,
			superPct: c.super, sampleCover: c.cover, coverHigh: 1}
		d := newDasState(t, cfg, n, 7)
		base, err := randomRegular(n, c.degree, 7)
		require.NoError(t, err)
		edges := d.shape(base)
		samplers, shortPairs := coverRecount(t, d, edges)
		require.Equal(t, 100, samplers)
		if c.cover == 0 {
			require.Equal(t, 0, d.addedCover)
			require.Equal(t, true, shortPairs > 0, "the control: some sampler short at 16 links without the floor")
		} else {
			require.Equal(t, 0, d.coverShort)
			require.Equal(t, true, d.addedCover > 0)
		}
		t.Logf("degree %d, supernodes %d %%, SAMPLE_COVER %d: %s; short (sampler, column) pairs by ordinary custodians %d", c.degree, c.super, c.cover, d.graphLine(), shortPairs)
	}
}

// coverRecount is the coverage floor's recount, independent of the pass: no link twice and, per
// sampler, the covers its columns lack among its ordinary custodian links (two each, D12's
// SAMPLE_COVER), which its high-custody links must make up at COVER_HIGH a link when the floor is on.
// It returns the samplers and the (sampler, column) pairs short of two ordinary custodians.
func coverRecount(t *testing.T, d *dasState, edges []edge) (samplers, shortPairs int) {
	t.Helper()
	n, cfg := d.n, d.cfg
	adj := make([]map[int]bool, n)
	for i := range adj {
		adj[i] = map[int]bool{}
	}
	seen := map[[2]int]bool{}
	for _, e := range edges {
		k := [2]int{min(e.A, e.B), max(e.A, e.B)}
		require.Equal(t, false, seen[k], fmt.Sprintf("link %v added twice", k))
		seen[k] = true
		adj[e.A][e.B], adj[e.B][e.A] = true, true
	}
	high := func(u int) bool { return u == 0 || d.super[u] || d.recon[u] || len(d.custody[u]) > cfg.cgc }
	for v := 1; v < n; v++ {
		if !d.sampler[v] {
			continue
		}
		samplers++
		lack, highLinks := 0, 0
		for u := range adj[v] {
			if high(u) && len(d.custody[u]) > 0 {
				highLinks++
			}
		}
		for col := range dasColumns {
			k := 0
			for u := range adj[v] {
				if u != 0 && !high(u) && slices.Contains(d.custody[u], col) {
					k++
				}
			}
			if k < 2 {
				shortPairs++
				lack += 2 - k
			}
		}
		if cfg.sampleCover > 0 {
			require.Equal(t, true, lack <= highLinks*cfg.coverHigh, fmt.Sprintf("sampler %d: %d covers lacking, %d high-custody links", v, lack, highLinks))
		}
	}
	return samplers, shortPairs
}

// TestDasCoverageFloorCells is the known answer of D12's re-run: part 2's (d)
// and (c′) cells at SAMPLE_COVER 2, D1 and D3 (5 % supernodes, 64 columns withheld), seeds 7 to 9,
// each graph built by the cell's own path: dasFromEnv from the cell's knobs, newDasState at
// meshGraphSeed, meshGraph at the lane's SEGMENT_DEGREE 70, then shape, as shapedGraph does. A cell's
// setup line must carry the coverage floor's text logged and pinned here. (c′) draws nothing and has
// (d)'s graph: the floor is drawn at graph build, for the samplers whether or not they sample.
func TestDasCoverageFloorCells(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	const n = 500
	// Pinned from the first run (2026-11-08); D1 seed 7 equals TestDasCoverageFloor's case at 70 links.
	want := map[string]string{
		"D1/7": "coverage floor (D12, SAMPLE_COVER 2, COVER_HIGH 1): 100 samplers added 798 sampling-only links (per sampler min 3 median 8 max 12), 0 sampler-column pairs left short",
		"D1/8": "coverage floor (D12, SAMPLE_COVER 2, COVER_HIGH 1): 100 samplers added 805 sampling-only links (per sampler min 5 median 8 max 12), 0 sampler-column pairs left short",
		"D1/9": "coverage floor (D12, SAMPLE_COVER 2, COVER_HIGH 1): 100 samplers added 812 sampling-only links (per sampler min 5 median 8 max 13), 0 sampler-column pairs left short",
		"D3/7": "coverage floor (D12, SAMPLE_COVER 2, COVER_HIGH 1): 100 samplers added 901 sampling-only links (per sampler min 4 median 9 max 13), 0 sampler-column pairs left short",
		"D3/8": "coverage floor (D12, SAMPLE_COVER 2, COVER_HIGH 1): 100 samplers added 874 sampling-only links (per sampler min 5 median 9 max 13), 0 sampler-column pairs left short",
		"D3/9": "coverage floor (D12, SAMPLE_COVER 2, COVER_HIGH 1): 100 samplers added 907 sampling-only links (per sampler min 5 median 9 max 14), 0 sampler-column pairs left short",
	}
	for _, c := range []struct{ name, super, withhold string }{{"D1", "", ""}, {"D3", "5", "64"}} {
		for _, seed := range []string{"7", "8", "9"} {
			var first []edge
			for _, samples := range []string{"", "0"} { // (d) draws the default 8; (c′) none
				for k, v := range map[string]string{
					"SEGMENT_DAS": "columns", "SEGMENT_STRUCTURED_IDS": "1", "SEGMENT_SEACAST": "1",
					"SEGMENT_DAS_SAMPLERS": "20", "SEGMENT_DAS_SAMPLE_COVER": "2", "SEGMENT_DAS_SAMPLES": samples,
					"SEGMENT_DAS_SUPERNODES": c.super, "SEGMENT_DAS_WITHHOLD": c.withhold,
					"SEGMENT_DEGREE": "70", "SEGMENT_SEED": seed,
				} {
					t.Setenv(k, v)
				}
				cfg := dasFromEnv(t, []string{"phase"})
				d := newDasState(t, cfg, n, meshGraphSeed(t))
				edges := d.shape(append([]edge(nil), meshGraph(t, n)...))
				samplers, shortPairs := coverRecount(t, d, edges)
				require.Equal(t, 100, samplers)
				require.Equal(t, 0, d.coverShort)
				line := d.graphLine()
				i := strings.Index(line, "coverage floor (D12")
				require.Equal(t, true, i >= 0, "the setup line's coverage floor")
				cover := line[i:]
				if first == nil {
					first = edges
					t.Logf("%s seed %s: %s; recount: %d samplers, %d (sampler, column) pairs short of two ordinary custodians", c.name, seed, cover, samplers, shortPairs)
				} else {
					require.DeepEqual(t, first, edges)
				}
				require.Equal(t, want[c.name+"/"+seed], cover)
			}
		}
	}
}
