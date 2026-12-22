package segmentintegrationtest

// Segment-study bindings for the shared gossipsub harness in testing/gossipsim.
//
// The harness itself -- topology generators, link and latency models, the production pubsub
// configuration, the network builder and the recording tracer -- was written here and promoted
// to testing/gossipsim so the RowDAS study could use the same substrate. Behaviour is unchanged.
//
// What stays here is everything specific to *this* study: the SEGMENT_* environment variables
// that select an arm, the segment size, the phase-forwarding options, and the failure-injection
// node sets. The builder no longer reads the environment, so those decisions are made in
// newSimNetwork below and handed over as pubsub options -- which also means an arm's
// configuration is visible at one call site instead of scattered through the harness.
//
// The aliases and one-line wrappers keep the fourteen experiment files that call these names
// compiling unchanged.

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/testing/gossipsim"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// Harness types and constants, under the names this package has always used.
type (
	edge       = gossipsim.Edge
	simNetwork = gossipsim.Network
)

const (
	defaultLatency      = gossipsim.DefaultLatency
	defaultRate         = gossipsim.DefaultRate
	meshFormation       = gossipsim.MeshFormation
	subscriptionBuffer  = gossipsim.SubscriptionBuffer
	networkOpTimeout    = gossipsim.NetworkOpTimeout
	productionQueueSize = gossipsim.ProductionQueueSize
)

func newEdge(i, j int) edge { return gossipsim.NewEdge(i, j) }
func line(n int) []edge     { return gossipsim.Line(n) }
func star(n int) []edge     { return gossipsim.Star(n) }
func grid(w, h int) []edge  { return gossipsim.Grid(w, h) }

func circulant(n, d int) []edge { return gossipsim.Circulant(n, d) }

func randomRegular(n, d int, seed uint64) ([]edge, error) { return gossipsim.RandomRegular(n, d, seed) }

func sortedEdges(present map[edge]bool) []edge { return gossipsim.SortedEdges(present) }
func degrees(n int, es []edge) []int           { return gossipsim.Degrees(n, es) }
func connected(n int, es []edge) bool          { return gossipsim.Connected(n, es) }
func isEqualEdges(a, b []edge) bool            { return gossipsim.EqualEdges(a, b) }
func mix64(x uint64) uint64                    { return gossipsim.Mix64(x) }
func geoMix(x uint64) uint64                   { return gossipsim.GeoMix(x) }

var gossipDhi = meshParams().Dhi

func uniformLinks(n, bitsPerSecond int) []simlibp2p.NodeLinkSettingsAndCount {
	return gossipsim.UniformLinks(n, bitsPerSecond)
}

func asymmetricLinks(n, upBitsPerSecond, downBitsPerSecond int) []simlibp2p.NodeLinkSettingsAndCount {
	return gossipsim.AsymmetricLinks(n, upBitsPerSecond, downBitsPerSecond)
}

func latencyMatrix(n int, oneWay func(from, to int) time.Duration) simlibp2p.LatencyFunc {
	return gossipsim.LatencyMatrix(n, oneWay)
}

func geoLatency(t *testing.T, seed uint64, n int) (simlibp2p.LatencyFunc, string) {
	return gossipsim.GeoLatency(t, seed, n)
}

func geoLatencyPair(t *testing.T, seed uint64, n int) (simlibp2p.LatencyFunc, string, func(i, j int) time.Duration) {
	return gossipsim.GeoLatencyPair(t, seed, n)
}

func settle(wallClock bool) { gossipsim.Settle(wallClock) }

func awaitMesh(t *testing.T, tracers []*recordingTracer, wallClock bool) []int {
	return gossipsim.AwaitMesh(t, tracers, wallClock, meshParams())
}

// awaitMeshOn is awaitMesh on nw, which may be a partition's view (gossipsim.AwaitMeshOn).
func awaitMeshOn(t *testing.T, nw *simNetwork, tracers []*recordingTracer, wallClock bool) []int {
	return gossipsim.AwaitMeshOn(t, nw, tracers, wallClock, meshParams())
}

func summariseMesh(sizes []int) string { return gossipsim.SummariseMesh(sizes) }

func joinAndSubscribeTopic(t *testing.T, nw *simNetwork, topicStr string, wallClock bool) ([]*pubsub.Topic, []*pubsub.Subscription, func()) {
	return gossipsim.JoinAndSubscribe(t, nw, topicStr, wallClock)
}

func joinAndSubscribeAll(t *testing.T, nw *simNetwork, wallClock bool) ([]*pubsub.Topic, []*pubsub.Subscription, func()) {
	return gossipsim.JoinAndSubscribe(t, nw, segmentTopic(), wallClock)
}

// startBackgroundTraffic reads this study's cadence and size, then defers to the harness.
// SEGMENT_BG_MSG_BYTES and SEGMENT_BG_INTERVAL_MS set each node's own publish size and cadence;
// the aggregate seen by any node is that times its mesh in-degree, as with real gossip. No-op
// when SEGMENT_BG_INTERVAL_MS is unset.
func startBackgroundTraffic(t *testing.T, nw *simNetwork, ctx context.Context, wg *sync.WaitGroup) (sent *atomic.Int64, stop func()) {
	t.Helper()
	msgBytes := 8 << 10
	if v := os.Getenv("SEGMENT_BG_MSG_BYTES"); v != "" {
		if k, err := strconv.Atoi(v); err == nil && k > 0 {
			msgBytes = k
		}
	}
	return gossipsim.StartBackgroundTraffic(t, nw, ctx, wg, "segmenttest/background",
		envDuration("SEGMENT_BG_INTERVAL_MS", 0), msgBytes)
}

// meshParams is the harness mesh configuration with this study's overrides applied.
// SEGMENT_MESH_D sets the mesh degree; **Dlazy is left at its default on purpose**: it sets the
// IHAVE fan-out, so holding it fixed isolates a change in push width from a change in announce
// width -- and the announce plane is what the pull arms feed on. SEGMENT_IDONTWANT_THRESHOLD
// moves the message size above which IDONTWANT is emitted.
//
// SEGMENT_ANNOUNCE_EXTRA, the announce width beyond the mesh (SEACAST protocol-v2.md's [D5]
// ANNOUNCE_EXTRA), is the one exception, since it is about the announce width itself. sample (the
// default) is the mesh plus heartbeat gossip, as before. none and all set Dlazy and GossipFactor to
// zero, so no heartbeat gossip leaves at all: under none a node offers what it holds only along its
// mesh; under all it also offers each message it forwards to every joined peer outside the mesh at
// forward time (WithPhaseAnnounceAllJoined, in phasePubsubOptsMatch), which is why the spec's
// send_gossip offers nothing under ALL_JOINED. Under a link filter both also remove the filter's
// lazy channel, the inactive-link ids gossiped to mesh peers.
func meshParams() pubsub.GossipSubParams {
	o := meshOverrides()
	pp := gossipsim.MeshParams(o.MeshDegree, o.IDontWantThreshold)
	switch v := announceExtra(); v {
	case "sample":
	case "none", "all":
		pp.Dlazy, pp.GossipFactor = 0, 0
	}
	return pp
}

// announceExtra is SEGMENT_ANNOUNCE_EXTRA: none, sample (the default) or all.
func announceExtra() string {
	switch v := os.Getenv("SEGMENT_ANNOUNCE_EXTRA"); v {
	case "", "sample":
		return "sample"
	case "none", "all":
		return v
	default:
		panic(fmt.Sprintf("bad SEGMENT_ANNOUNCE_EXTRA %q (want none, sample or all)", v))
	}
}

func meshOverrides() gossipsim.Overrides {
	o := gossipsim.NewOverrides()
	if v := os.Getenv("SEGMENT_IDONTWANT_THRESHOLD"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 {
			panic(fmt.Sprintf("bad SEGMENT_IDONTWANT_THRESHOLD %q", v))
		}
		o.IDontWantThreshold = k
	}
	if d, err := strconv.Atoi(os.Getenv("SEGMENT_MESH_D")); err == nil && d >= 1 {
		o.MeshDegree = d
	}
	// SEGMENT_FAIL_QUEUE_SIZE lowers the outbound queue depth so F2b's slowed writers can
	// drive genuine admission overflow (doDropRPC), not just backpressure latency: the 600
	// production default is hard to overflow via a slow drain alone.
	if v := os.Getenv("SEGMENT_FAIL_QUEUE_SIZE"); v != "" {
		if k, err := strconv.Atoi(v); err == nil && k > 0 {
			o.PeerOutboundQueueSize = k
		}
	}
	return o
}

func productionPubsubOpts() []pubsub.Option {
	opts := gossipsim.ProductionPubsubOptsWith(meshOverrides())
	if procCost() > 0 {
		opts = append(opts, pubsub.WithValidateWorkers(procWorkers()))
	}
	return opts
}

// procCost is SEGMENT_PROC_US: the virtual time a node spends on each received data message
// before it acts on it -- hashing, proof check, decompression, router work. Spent inside a topic
// validator, so a segment is forwarded only after it has been "processed", with procWorkers
// validators running at once per node. Zero, the default and the harness's historical
// assumption, is free processing; the knob exists to price configurations that trade bytes for
// message count (16 KiB segments, 64 topics, 128 coded shards).
func procCost() time.Duration {
	v := os.Getenv("SEGMENT_PROC_US")
	if v == "" {
		return 0
	}
	us, err := strconv.Atoi(v)
	if err != nil || us < 0 {
		panic(fmt.Sprintf("bad SEGMENT_PROC_US %q", v))
	}
	return time.Duration(us) * time.Microsecond
}

// procWorkers is SEGMENT_PROC_WORKERS, the validators a node runs concurrently under procCost;
// default 4. Set explicitly because gossipsub's own default is the host's CPU count, which
// would make the result depend on the machine.
func procWorkers() int {
	if n, err := strconv.Atoi(os.Getenv("SEGMENT_PROC_WORKERS")); err == nil && n > 0 {
		return n
	}
	return 4
}

// registerProcValidator installs the processing-cost validator on one topic when the knob is set.
func registerProcValidator(t *testing.T, ps *pubsub.PubSub, topic string) {
	t.Helper()
	d := procCost()
	if d == 0 {
		return
	}
	require.NoError(t, ps.RegisterTopicValidator(topic, func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
		time.Sleep(d)
		return pubsub.ValidationAccept
	}))
}

// networkConfig is the harness config plus nothing: the study's own knobs are read from the
// environment by newSimNetwork and translated into harness options there.
type networkConfig struct {
	links           []simlibp2p.NodeLinkSettingsAndCount
	edges           []edge
	latency         simlibp2p.LatencyFunc
	pubsubOpts      []pubsub.Option
	perNodeOpts     func(idx int) []pubsub.Option
	onHost          func(idx int, h host.Host)
	pubsubHost      func(idx int, h host.Host) host.Host
	libraryDefaults bool
	wallClock       bool
}

// newSimNetwork translates this study's environment into harness options and brings the network
// up. Every knob below used to be read inside the builder; the behaviour is identical, but the
// decisions are now visible in one place.
func newSimNetwork(t *testing.T, cfg networkConfig) (*simNetwork, func()) {
	t.Helper()
	return gossipsim.New(t, simNetworkConfig(t, cfg))
}

// simNetworkConfig is newSimNetwork's translation of the environment, without bringing the network
// up: a partitioned cell (SMSG_PARTS) makes it once, outside the bubbles, and each partition builds
// its own nodes from it.
func simNetworkConfig(t *testing.T, cfg networkConfig) gossipsim.NetworkConfig {
	t.Helper()
	n := 0
	for _, l := range cfg.links {
		n += l.Count
	}

	latency := cfg.latency
	// SEGMENT_LATENCY_MODEL=geo replaces whatever latency the experiment configured with the
	// synthetic-geography model, for every harness at once. Uniform latency is known to
	// distort push/pull races (the PPPT writeup moved to RIPE-Atlas latencies for exactly
	// this reason), and those races are what the phase policies manipulate.
	switch os.Getenv("SEGMENT_LATENCY_MODEL") {
	case "", "uniform":
	case "geo":
		var summary string
		latency, summary = geoLatency(t, meshGraphSeed(t), n)
		t.Logf("latency model geo: %s", summary)
	default:
		t.Fatalf("bad SEGMENT_LATENCY_MODEL %q", os.Getenv("SEGMENT_LATENCY_MODEL"))
	}
	// SEGMENT_TIER_DELAY adds each tier's egress delay on top (tiers_test.go), as a devnet's tc
	// netem does; partitioned cells take this function too, so their window check stays a lower bound.
	if delayed, summary := tierDelayFromEnv(t, latency, n, meshGraphSeed(t)); summary != "" {
		latency = delayed
		t.Logf("%s", summary)
	}

	opts, perNode := substrateOpts(t, n, cfg.links, cfg.pubsubOpts, cfg.perNodeOpts)
	if cfg.libraryDefaults && os.Getenv("SEGMENT_NO_SIGN") != "" {
		t.Fatal("SEGMENT_NO_SIGN needs Prysm's message id: the library's default is From and Seqno, which an authorless message lacks")
	}

	return gossipsim.NetworkConfig{
		Links:           cfg.links,
		Edges:           cfg.edges,
		Latency:         latency,
		PubsubOpts:      opts,
		PerNodeOpts:     perNode,
		OnHost:          cfg.onHost,
		PubsubHost:      cfg.pubsubHost,
		Overrides:       meshOverrides(),
		LibraryDefaults: cfg.libraryDefaults,
		WallClock:       cfg.wallClock,
	}
}

// substrateOpts translates this study's environment into the network-wide pubsub options and the
// per-node ones, in the order the baseline used: the caller's options first, then the
// environment's, so an environment setting still wins a conflict with a caller setting. links
// feed the regime rule; perNodeBase is the caller's per-node options (tracer, ids, the variant's).
// Shared by the in-process constructor below and the Shadow node, which builds one node of the
// same network in its own process.
func substrateOpts(t *testing.T, n int, links []simlibp2p.NodeLinkSettingsAndCount, base []pubsub.Option, perNodeBase func(int) []pubsub.Option) ([]pubsub.Option, func(int) []pubsub.Option) {
	t.Helper()
	opts := append([]pubsub.Option{}, base...)
	// SEGMENT_NO_SIGN=1: Prysm's message policy (beacon-chain/p2p/pubsub.go), unsigned and authorless, so no relay can skip the source.
	if os.Getenv("SEGMENT_NO_SIGN") != "" {
		opts = append(opts, pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithNoAuthor())
	}
	if os.Getenv("SEGMENT_ORIGIN_HAVE") != "" && (!structuredIDsEnabled() || os.Getenv("SEGMENT_HAVE_BITMAP") == "" || os.Getenv("SEGMENT_HAVE_BITMAP") == "ihave") {
		t.Fatal("SEGMENT_ORIGIN_HAVE needs structured ids and the IDONTWANT-side HAVE bitmap (SEGMENT_HAVE_BITMAP=1, idontwant or both)")
	}
	if os.Getenv("SEGMENT_SRC_HAVE") != "" && (!structuredIDsEnabled() || os.Getenv("SEGMENT_HAVE_BITMAP") == "" || os.Getenv("SEGMENT_HAVE_BITMAP") == "ihave" || os.Getenv("SEGMENT_ORIGIN_HAVE") != "") {
		t.Fatal("SEGMENT_SRC_HAVE needs structured ids and the IDONTWANT-side HAVE bitmap (SEGMENT_HAVE_BITMAP=1, idontwant or both), and excludes SEGMENT_ORIGIN_HAVE")
	}
	// SEGMENT_PROMISE_COUNT=1: the stock gossip tracer without scoring, so broken IWANT promises are counted per message.
	if promiseCountOn() {
		opts = append(opts, pubsub.WithPromiseTracking())
	}
	if os.Getenv("SEGMENT_DECODE_CLEARS_PROMISES") != "" && (!structuredIDsEnabled() || os.Getenv("SEGMENT_HAVE_BITMAP") == "" || os.Getenv("SEGMENT_HAVE_COMPLETE") == "") {
		t.Fatal("SEGMENT_DECODE_CLEARS_PROMISES hangs on the decode claim: it needs structured ids, SEGMENT_HAVE_BITMAP and SEGMENT_HAVE_COMPLETE")
	}

	t.Cleanup(func() { t.Logf("        %s", announceStats.Line()) })
	// SEGMENT_CONTROL_COALESCE=1 folds a control-only RPC into the control-only RPC already
	// queued for that peer (fork controlcoalesce.go), which is the measured answer to the
	// announce-rate finding: it covers IHAVE, IWANT and IDONTWANT alike and costs nothing on an
	// idle link. Off by default; the arms that do not set it are unchanged.
	var coalesced atomic.Int64
	coalesceControl := os.Getenv("SEGMENT_CONTROL_COALESCE") != ""
	if coalesceControl {
		t.Cleanup(func() {
			t.Logf("        control coalescing: %d control RPCs folded into one already queued", coalesced.Load())
		})
	}

	var adaptMinE, adaptMaxOcc atomic.Int64
	if os.Getenv("SEGMENT_ADAPTIVE_HEDGE") != "" {
		t.Cleanup(func() {
			t.Logf("adaptive hedge: min e %.3f, max queue occupancy %.3f (Job 2 engaged iff min e < 1.000)",
				float64(adaptMinE.Load())/1000, float64(adaptMaxOcc.Load())/1000)
		})
	}

	// The IWANT discipline/budget knobs apply to every arm -- whole-message and plain
	// segmented included -- because they are substrate fixes, not phase-arm features.
	parkBreaks.Store(0)
	parks.Store(0)
	if os.Getenv("SEGMENT_IHAVE_PARK") != "" {
		t.Cleanup(func() {
			t.Logf("commitment enforcement: %d broken promises, %d peers parked (node-events)",
				parkBreaks.Load(), parks.Load())
		})
	}
	var pullRedrives atomic.Int64
	if os.Getenv("SEGMENT_PULL_MEMORY") != "" {
		t.Cleanup(func() {
			t.Logf("pull memory: %d re-driven asks", pullRedrives.Load())
		})
	}
	offerRetries.Store(0)
	if os.Getenv("SEGMENT_OFFER_TABLE") != "" {
		t.Cleanup(func() {
			t.Logf("offer table: %d timer-driven retries", offerRetries.Load())
		})
	}
	// SEGMENT_OFFER_REFUSALS counts what the offer table does with the announcements it is given:
	// an instrument, it changes nothing a node does, and without it the cell logs what it logged
	// before the knob existed.
	offerOutcomes.reset()
	if os.Getenv("SEGMENT_OFFER_REFUSALS") != "" {
		if os.Getenv("SEGMENT_OFFER_TABLE") == "" {
			t.Fatal("SEGMENT_OFFER_REFUSALS needs SEGMENT_OFFER_TABLE: without the table nothing is recorded or refused")
		}
		t.Cleanup(func() {
			for _, line := range offerOutcomes.lines() {
				t.Log(line)
			}
		})
	}
	// The discipline family (discipline, park, pull memory, offer table) is the request policy a
	// regime rule chooses per node (regimeRuleFor): collected here and applied to every node
	// unless the rule is on, in which case perNode gives it to the large-R nodes only.
	var reqOpts []pubsub.Option
	rr := regimeRuleFor(t, links, n)
	if v := os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms <= 0 {
			t.Fatalf("bad SEGMENT_IWANT_DISCIPLINE_MS %q", v)
		}
		reqOpts = append(reqOpts, pubsub.WithIWantDiscipline(time.Duration(ms)*time.Millisecond))
		// IHAVE-commitment enforcement (adversarial-cell-design tier-B #8): a request
		// expiring undelivered is a broken promise by its announcer; k breaks park the
		// peer's announcements for the TTL. Requires the discipline, hence nested here.
		if os.Getenv("SEGMENT_IHAVE_PARK") != "" {
			k := 2 // forgive one break: honest-late serves exist (v1 smoke over-parked at k=1)
			if kv := os.Getenv("SEGMENT_IHAVE_PARK_K"); kv != "" {
				kk, err := strconv.Atoi(kv)
				if err != nil || kk < 1 {
					t.Fatalf("bad SEGMENT_IHAVE_PARK_K %q", kv)
				}
				k = kk
			}
			window := time.Duration(ms) * time.Millisecond
			promise := envDuration("SEGMENT_IHAVE_PARK_PROMISE_MS", window*3/4)
			ttl := envDuration("SEGMENT_IHAVE_PARK_TTL_MS", 30*time.Second)
			reqOpts = append(reqOpts, pubsub.WithIHaveCommitmentPark(k, promise, ttl, &parkBreaks, &parks))
			// SEGMENT_IHAVE_PARK_RECHECK=1: a promise whose index we hold by its deadline (received,
			// or decoded) is absolved rather than charged to the peer that obeyed our decode HAVE.
			if os.Getenv("SEGMENT_IHAVE_PARK_RECHECK") != "" {
				reqOpts = append(reqOpts, pubsub.WithPromiseRecheck())
			}
			// SEGMENT_IHAVE_PARK_SCOPE=group: breaks and parks count per (peer, group), so a relay
			// slow on one message is not parked for the next (Q131).
			switch sc := os.Getenv("SEGMENT_IHAVE_PARK_SCOPE"); sc {
			case "", "peer":
			case "group":
				// The group is the structured id's; without structured ids or HAVE bitmaps the router
				// cannot tell one message's frames from another's, and the park would stay per peer.
				if !structuredIDsEnabled() && os.Getenv("SEGMENT_HAVE_BITMAP") == "" {
					t.Fatal("SEGMENT_IHAVE_PARK_SCOPE=group needs structured ids or HAVE bitmaps (use SEGMENT_IHAVE_PARK_TTL_MS otherwise)")
				}
				reqOpts = append(reqOpts, pubsub.WithIHaveParkPerGroup(func(mid string) (string, bool) {
					if k, ok := segIDKey(mid); ok {
						return string(k.group[:]), true
					}
					return "", false
				}))
			default:
				t.Fatalf("bad SEGMENT_IHAVE_PARK_SCOPE %q (want peer or group)", sc)
			}
		}
	}
	if os.Getenv("SEGMENT_OFFER_PER_PEER") != "" && os.Getenv("SEGMENT_OFFER_TABLE") == "" {
		t.Fatal("SEGMENT_OFFER_PER_PEER needs SEGMENT_OFFER_TABLE: without the table there is no bound to set")
	}
	if os.Getenv("SEGMENT_PULL_MEMORY") != "" {
		reqOpts = append(reqOpts, pubsub.WithPullMemory(&pullRedrives))
	}
	if os.Getenv("SEGMENT_OFFER_TABLE") != "" {
		reqOpts = append(reqOpts, pubsub.WithOfferTable(&offerRetries))
		if opt, line := offerPeerBoundFromEnv(t); opt != nil {
			reqOpts = append(reqOpts, opt)
			t.Log(line)
		}
		if os.Getenv("SEGMENT_OFFER_REFUSALS") != "" {
			reqOpts = append(reqOpts, pubsub.WithOfferOutcomes(offerOutcomes.note))
		}
	}
	if !rr.active {
		opts = append(opts, reqOpts...)
	} else {
		large := 0
		for i := 0; i < n; i++ {
			if rr.large(i) {
				large++
			}
		}
		t.Logf("regime rule: %d/%d nodes in the large regime (discipline, offer table, park, tail hedge); R = 8 x %d B / uplink / %v; node 1 R %.2f", large, n, rr.bytes, rr.rtt, rr.R(1))
	}
	if v := os.Getenv("SEGMENT_IWANT_BUDGET_N"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 {
			t.Fatalf("bad SEGMENT_IWANT_BUDGET_N %q", v)
		}
		opts = append(opts, pubsub.WithIWantBudget(k))
	}
	if v := os.Getenv("SEGMENT_IWANT_HEDGE_MS"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms <= 0 {
			t.Fatalf("bad SEGMENT_IWANT_HEDGE_MS %q", v)
		}
		opts = append(opts, pubsub.WithIWantHedge(time.Duration(ms)*time.Millisecond))
	}
	if v := os.Getenv("SEGMENT_REQUEST_NQG"); v != "" {
		// (N,q,g) request kernel: v is N. q/floor/ceil/init tunable by env.
		nn, err := strconv.Atoi(v)
		if err != nil || nn < 1 {
			t.Fatalf("bad SEGMENT_REQUEST_NQG %q (N>=1)", v)
		}
		q := envFloat("SEGMENT_NQG_Q", 0.9)
		floor := envDuration("SEGMENT_NQG_FLOOR_MS", 40*time.Millisecond)
		ceil := envDuration("SEGMENT_NQG_CEIL_MS", 2000*time.Millisecond)
		dInit := envDuration("SEGMENT_NQG_INIT_MS", 150*time.Millisecond)
		opts = append(opts, pubsub.WithRequestNQG(nn, q, floor, ceil, dInit))
	}
	if os.Getenv("SEGMENT_ADAPTIVE_HEDGE") != "" {
		// Two-controller adaptive hedge: delay tracks a latency quantile, AIMD rate throttles
		// under queue pressure. Defaults tunable by env; target hedge-launch rate 0.05 (p95).
		target := envFloat("SEGMENT_ADAPTIVE_HEDGE_TARGET", 0.05)
		qHigh := envFloat("SEGMENT_ADAPTIVE_HEDGE_QHIGH", 0.5)
		dInit := envDuration("SEGMENT_ADAPTIVE_HEDGE_INIT_MS", 120*time.Millisecond)
		dMin := envDuration("SEGMENT_ADAPTIVE_HEDGE_MIN_MS", 40*time.Millisecond)
		dMax := envDuration("SEGMENT_ADAPTIVE_HEDGE_MAX_MS", 800*time.Millisecond)
		// minE/maxOcc (x1000) let us see whether Job 2 ever engaged and how deep the queue
		// got -- the difference between "brake didn't help" and "brake never fired".
		opts = append(opts, pubsub.WithAdaptiveHedge(dInit, dMin, dMax, target, qHigh, &adaptMinE, &adaptMaxOcc))
	}
	// F2b real queue pressure: a hash-selected fraction of
	// nodes run a slowed outbound writer, so their rpcQueue overflows naturally. The
	// overflow drops surface through the tracer's droppedRPCs, already summed as `drops`.
	sendDelaySet := failSendDelaySet(t, n)
	sendDelay := envDuration("SEGMENT_FAIL_SEND_DELAY_MS", 0)
	if len(sendDelaySet) > 0 && sendDelay > 0 {
		t.Cleanup(func() {
			t.Logf("failure exposure: %d nodes with %v per-RPC send delay", len(sendDelaySet), sendDelay)
		})
	}

	// SEGMENT_DET_RAND pins the gossipsub mesh draw to the topology seed (common random
	// numbers): per-node seeded shuffle sources plus sort-before-shuffle in the fork.
	detRand := os.Getenv("SEGMENT_DET_RAND") != ""
	detSeed := int64(meshGraphSeed(t))

	// F1 withholding: a fixed-size node set, selected by
	// ranking hash(fail seed, index) so the schedule is identical across arms, answers
	// IWANTs never (silent) or whole after a delay (slow). Publisher excluded -- that is
	// F5's job. Exposure is counted in the fork and logged, not assumed.
	var withheld atomic.Int64
	withholdSet := failWithholdSet(t, n)
	withholdDelay := time.Duration(0)
	if os.Getenv("SEGMENT_FAIL_WITHHOLD_MODE") == "slow" {
		withholdDelay = envDuration("SEGMENT_FAIL_WITHHOLD_SLOW_MS", 800*time.Millisecond)
	}
	// E7 extensions of the withholder (hedge-and-adaptivity plan): a structural-index floor that
	// restricts the injection to the ids at or above it (the last-piece screen), a count-ordered
	// prefix (fast then slow, or slow then fast: the median-poisoning screen's timed strategies),
	// and hearsay announcing (the capture screen). All ride the withholder set.
	withholdFrom := -1
	if v := os.Getenv("SEGMENT_FAIL_WITHHOLD_INDEX_FROM"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 || !structuredIDsEnabled() {
			t.Fatalf("bad SEGMENT_FAIL_WITHHOLD_INDEX_FROM %q (want >= 0, with SEGMENT_STRUCTURED_IDS)", v)
		}
		withholdFrom = k
	}
	withholdPrefix, withholdPrefixFast := 0, true
	if v := os.Getenv("SEGMENT_FAIL_WITHHOLD_PREFIX"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 {
			t.Fatalf("bad SEGMENT_FAIL_WITHHOLD_PREFIX %q", v)
		}
		withholdPrefix = k
		switch os.Getenv("SEGMENT_FAIL_WITHHOLD_PREFIX_MODE") {
		case "", "fast":
		case "slow":
			withholdPrefixFast = false
		default:
			t.Fatalf("bad SEGMENT_FAIL_WITHHOLD_PREFIX_MODE %q (fast|slow)", os.Getenv("SEGMENT_FAIL_WITHHOLD_PREFIX_MODE"))
		}
	}
	// SEGMENT_FAIL_HEARSAY=1 announces to every peer of the topic; =<n> to at most n peers, mesh
	// first — the conformant liar, at an honest relay's fan-out rather than a flood.
	hearsay := os.Getenv("SEGMENT_FAIL_HEARSAY") != ""
	hearsayWidth := 0
	if v := os.Getenv("SEGMENT_FAIL_HEARSAY"); v != "" && v != "1" {
		w, err := strconv.Atoi(v)
		if err != nil || w < 1 {
			t.Fatalf("bad SEGMENT_FAIL_HEARSAY %q (1 = every peer, or a width)", v)
		}
		hearsayWidth = w
	}
	var hearsaid atomic.Int64
	if hearsay {
		if len(withholdSet) == 0 {
			t.Fatal("SEGMENT_FAIL_HEARSAY requires SEGMENT_FAIL_WITHHOLD_PCT")
		}
		t.Cleanup(func() {
			t.Logf("failure exposure: hearsay announcing on the withholder set (width %d, 0 = every peer), %d (id, peer) announcements", hearsayWidth, hearsaid.Load())
		})
	}
	// Slow readers (the queue-poisoning screen): their own hash-selected set reads every inbound
	// stream with a delay before each read, so their senders' writers block on flow control.
	readerSet := failSelect(t, n, "SEGMENT_FAIL_SLOW_READER_PCT", 0x5107510751075107)
	readDelay := envDuration("SEGMENT_FAIL_SLOW_READER_MS", 100*time.Millisecond)
	if len(readerSet) > 0 {
		t.Cleanup(func() {
			t.Logf("failure exposure: %d slow-reading nodes, %v before each read", len(readerSet), readDelay)
		})
	}
	if len(withholdSet) > 0 {
		t.Cleanup(func() {
			t.Logf("failure exposure: %d withholding nodes, %d IWANT ids withheld/delayed",
				len(withholdSet), withheld.Load())
		})
		// The set itself, by node index, so per-node records can be read for honest nodes only.
		ids := make([]int, 0, len(withholdSet))
		for i := range withholdSet {
			ids = append(ids, i)
		}
		sort.Ints(ids)
		t.Logf("failure exposure: withholding node indices %v", ids)
	}

	// Relay silence rides the SAME withholder set (identical CRN pairing with the F1 cells):
	// selected nodes additionally forward nothing they receive — the bait-and-blackhole
	// adversary of the adversary-cell catalogue (silent-relay withholding).
	relaySilence := os.Getenv("SEGMENT_FAIL_RELAY_SILENCE") != ""
	var relaySkipped atomic.Int64
	if relaySilence {
		if len(withholdSet) == 0 {
			t.Fatal("SEGMENT_FAIL_RELAY_SILENCE requires SEGMENT_FAIL_WITHHOLD_PCT")
		}
		t.Cleanup(func() {
			t.Logf("failure exposure: relay silence on the withholder set, %d messages unforwarded",
				relaySkipped.Load())
		})
	}
	// SEGMENT_FAIL_NO_REPAIR=1 rides the same withholder set: selected nodes push none of the
	// frames they rebuild under SEGMENT_REBUILT=push, the withholder that will not repair.
	noRepair := os.Getenv("SEGMENT_FAIL_NO_REPAIR") != ""
	var noRepaired atomic.Int64
	if noRepair {
		if len(withholdSet) == 0 {
			t.Fatal("SEGMENT_FAIL_NO_REPAIR requires SEGMENT_FAIL_WITHHOLD_PCT")
		}
		t.Cleanup(func() {
			t.Logf("failure exposure: no repair on the withholder set, %d rebuilt frames not pushed",
				noRepaired.Load())
		})
	}
	// SEGMENT_FAIL_MUTE=1 rides the same withholder set: selected nodes send no IDONTWANT — no
	// HAVE bitmap, no hose ack — to anyone, the mute peer sel=fewest ranks first; still receive.
	mute := os.Getenv("SEGMENT_FAIL_MUTE") != ""
	var muted atomic.Int64
	if mute {
		if len(withholdSet) == 0 {
			t.Fatal("SEGMENT_FAIL_MUTE requires SEGMENT_FAIL_WITHHOLD_PCT")
		}
		t.Cleanup(func() {
			t.Logf("failure exposure: mute on the withholder set, %d IDONTWANT/HAVE ids suppressed", muted.Load())
		})
	}
	// SEGMENT_FAIL_UNDERREPORT=1 rides the same withholder set: each peer's HAVE carries only the
	// frames that peer sent the node, and no claim goes out — the tailored under-reporter the proof
	// guard cannot catch.
	underReport := os.Getenv("SEGMENT_FAIL_UNDERREPORT") != ""
	var underWithheld, underClaims atomic.Int64
	if underReport {
		if len(withholdSet) == 0 || mute || !structuredIDsEnabled() || os.Getenv("SEGMENT_HAVE_BITMAP") == "" {
			t.Fatal("SEGMENT_FAIL_UNDERREPORT requires SEGMENT_FAIL_WITHHOLD_PCT, SEGMENT_HAVE_BITMAP and structured ids, and excludes SEGMENT_FAIL_MUTE")
		}
		t.Cleanup(func() {
			t.Logf("failure exposure: under-report on the withholder set, %d HAVE indices left out, %d claims dropped", underWithheld.Load(), underClaims.Load())
		})
	}

	// IDONTWANT spoofing: its own hash-selected set claims to hold every id it hears
	// announced, poisoning phase forwarding's holder-count budget decay.
	var idwSpoofed atomic.Int64
	spoofSet := failSpoofSet(t, n)
	if len(spoofSet) > 0 {
		t.Cleanup(func() {
			t.Logf("failure exposure: %d IDONTWANT-spoofing nodes, %d spoofed id claims sent",
				len(spoofSet), idwSpoofed.Load())
		})
	}

	// F2a per-class admission loss: every node sheds the
	// configured class at queue admission with the given probability, decisions stateless
	// per (node seed, class, message id, destination address). Systemic, unlike F1's node
	// subset -- queue pressure hits everyone.
	var classDropped atomic.Int64
	lossClass := os.Getenv("SEGMENT_FAIL_RPC_CLASS")
	lossPct := 0
	if v := os.Getenv("SEGMENT_FAIL_RPC_DROP_PCT"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 || k >= 100 || lossClass == "" {
			t.Fatalf("bad SEGMENT_FAIL_RPC_DROP_PCT %q (needs SEGMENT_FAIL_RPC_CLASS too)", v)
		}
		lossPct = k
		t.Cleanup(func() {
			t.Logf("failure exposure: rpc class %q dropped %d entries at %d%%",
				lossClass, classDropped.Load(), lossPct)
		})
	}

	// SEGMENT_V05: the v0.5 rules (specv05_test.go), last, after the options they build on.
	v05Rules, v05On := specV05FromEnv(t)
	v05Reset()
	if v05On {
		if rr.active {
			t.Fatal("SEGMENT_V05 needs the request policy on every node; the regime rule gives it to some")
		}
		t.Logf("spec v0.5 rules: %+v", v05Rules)
	}
	// SEGMENT_OFFERED_ROOTS=<n>: the most groups whose offers a node keeps per connection (B′'s
	// offered bitmaps; the fork's OfferedRootsPerPeer, 64, unless set). Many groups at once pass the
	// default (TestSmallMessages: a group a message); v0.5's line counts the offers it drops.
	offeredRoots := 0
	if v := os.Getenv("SEGMENT_OFFERED_ROOTS"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_OFFERED_ROOTS %q (want a number of groups, at least 1)", v)
		}
		if !v05Rules.LastResort {
			t.Fatal("SEGMENT_OFFERED_ROOTS needs the last resort (SEGMENT_V05 with b, or all): it bounds B′'s offered bitmaps")
		}
		offeredRoots = k
		t.Logf("offered groups kept per connection: %d (SEGMENT_OFFERED_ROOTS; the fork's default %d)", k, pubsub.OfferedRootsPerPeer)
	}

	// SEGMENT_ASK_UPLINK_MBPS=<m>: each node's ask window scaled by max(1, m / its uplink), the promise
	// unchanged (protocol-v2 §4.13, ASK_UPLINK; 50 in the draft). Needs the discipline.
	askUplink := envMbps("SEGMENT_ASK_UPLINK_MBPS", 0)
	uplinks := nodeUplinks(links)
	if askUplink > 0 {
		if os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS") == "" {
			t.Fatal("SEGMENT_ASK_UPLINK_MBPS needs SEGMENT_IWANT_DISCIPLINE_MS")
		}
		ms, _ := strconv.Atoi(os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS"))
		byUp := map[int]int{}
		for _, u := range uplinks {
			byUp[u]++
		}
		var cls []string
		for _, u := range slices.Sorted(maps.Keys(byUp)) {
			scale := math.Max(1, float64(askUplink)/float64(u))
			cls = append(cls, fmt.Sprintf("%d at %.0f Mbps: %.0f ms", byUp[u], float64(u)/1e6, float64(ms)*scale))
		}
		t.Logf("ask scaling (protocol-v2 §4.13, ASK_UPLINK %.0f Mbps): the ask window per uplink, the promise unchanged: %s",
			float64(askUplink)/1e6, strings.Join(cls, "; "))
	}
	perNode := func(i int) []pubsub.Option {
		out := []pubsub.Option{pubsub.WithIHaveRPCObservation(announceStats)}
		if coalesceControl {
			out = append(out, pubsub.WithControlCoalescing(&coalesced))
		}
		if rr.active && rr.large(i) {
			out = append(out, reqOpts...)
		}
		if askUplink > 0 && (!rr.active || rr.large(i)) && i < len(uplinks) {
			out = append(out, pubsub.WithAskUplink(int64(askUplink), int64(uplinks[i])))
		}
		if perNodeBase != nil {
			out = append(out, perNodeBase(i)...)
		}
		if detRand {
			out = append(out, pubsub.WithDeterministicRand(detSeed*1000003+int64(i)))
		}
		// SEGMENT_DAS_FAULT=hoard|hoardm (part 4's machine, das_test.go): the drawn nodes hoard instead;
		// a hoarder answers its probes, so it withholds nothing here (the toy's "faulty and not hoard").
		if f := os.Getenv("SEGMENT_DAS_FAULT"); withholdSet[i] && f != "hoard" && f != "hoardm" {
			out = append(out, pubsub.WithIWantWithholding(withholdDelay, &withheld))
			if withholdFrom >= 0 {
				from := uint32(withholdFrom)
				out = append(out, pubsub.WithIWantWithholdingSelect(func(mid string) bool {
					k, ok := segIDKey(mid)
					return ok && k.index >= from
				}))
			}
			if withholdPrefix > 0 {
				out = append(out, pubsub.WithIWantWithholdingPrefix(withholdPrefix, withholdPrefixFast))
			}
			if hearsay {
				out = append(out, pubsub.WithIHaveHearsay(hearsayWidth, &hearsaid))
			}
			if relaySilence {
				out = append(out, pubsub.WithRelaySilence(&relaySkipped))
			}
			if noRepair {
				out = append(out, pubsub.WithRebuiltRefusal(&noRepaired))
			}
			if mute {
				out = append(out, pubsub.WithControlMute(&muted))
			}
			if underReport {
				out = append(out, pubsub.WithHaveUnderReport(&underWithheld, &underClaims))
			}
		}
		if spoofSet[i] {
			out = append(out, pubsub.WithIDontWantSpoofing(&idwSpoofed))
		}
		if readerSet[i] {
			out = append(out, pubsub.WithReadDelay(readDelay))
		}
		if lossPct > 0 {
			out = append(out, pubsub.WithRPCClassLoss(lossClass, lossPct,
				mix64(mix64(meshGraphSeed(t)^0xF2AF2AF2AF2AF2A)^uint64(i)), &classDropped))
		}
		if sendDelaySet[i] && sendDelay > 0 {
			out = append(out, pubsub.WithSendDelay(sendDelay))
		}
		if v05On {
			out = append(out, pubsub.WithSpecV05(v05Rules, &v05Ctr))
			if offeredRoots > 0 {
				out = append(out, pubsub.WithOfferedRootsPerPeer(offeredRoots))
			}
		}
		return out
	}
	return opts, perNode
}

// Connectivity degree, mesh degree, and why they must differ.
//
// Every mesh experiment on this branch until now built the graph with `randomRegular(n, 8, 7)` --
// eight libp2p connections per node -- against Prysm's mesh target of `D = 8`. The graph degree
// therefore *equalled* the mesh degree, which quietly removed a whole half of gossipsub:
//
//   - Every peer was a mesh peer, so there were **zero non-mesh topic peers**.
//   - `emitGossip` targets only non-mesh peers, so **no IHAVE was ever emitted** and none of
//     `Dlazy = 6`'s per-heartbeat traffic existed.
//   - Mesh maintenance could not do anything: the mesh had to be the whole graph, so GRAFT and
//     PRUNE were decorative and a node could never drop a bad peer for a better one.
//   - Variant B's announce path runs through `EmitGossip`, which is handed exactly those non-mesh
//     peers, so **the announce half of announce-then-pull had never run at all**.
//
// Real Prysm holds up to 70 connections (`--p2p-max-peers`) and grafts `D = 8` of them per topic,
// leaving ~62 outside the mesh. What matters for the mechanisms above is only that the degree
// exceed `Dhi = 12`, so that some peers are guaranteed to sit outside the mesh however grafting
// lands.
const (
	// defaultConnectivityDegree is the graph degree these experiments build at.
	//
	// 20, not 70. It is comfortably above `Dhi = 12`, so every node keeps ~12 non-mesh peers --
	// twice `Dlazy`, which is all the gossip and announce paths need to be exercised. 70 is more
	// faithful and costs 3.5x the QUIC connections; at n=500 that is 17500 of them against a peak
	// RSS that was already over 3 GiB at degree 8. Use SEGMENT_DEGREE for a fidelity check at a
	// smaller n rather than paying it everywhere.
	defaultConnectivityDegree = 20
	// meshSettleTimeout bounds the wait for grafting to finish. It must exceed gossipsub's
	// PruneBackoff (one minute): a node that gets pruned while grafting collects backoffs and
	// sits below Dlo until they expire, which is a transient, not a failure. The previous
	// 30 s deadline was shorter than the backoff and produced a nondeterministic
	// one-node-below-Dlo fatal that read exactly like a diffusion stall -- six occurrences
	// across every arm, all passing identical re-runs, growing with n because more nodes
	// means more graft collisions. Virtual time in a bubble costs nothing when the mesh
	// settles sooner, so generous is free.
	meshSettleTimeout = gossipsim.MeshSettleTimeout
	// meshPollInterval is how often mesh sizes are re-read while waiting.
	meshPollInterval = gossipsim.MeshPollInterval
)

// envMbps reads a megabits-per-second env var and returns bits per second, or def if unset
// or unparseable.
func envMbps(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	k, err := strconv.Atoi(v)
	if err != nil || k <= 0 {
		return def
	}
	return k * simlibp2p.OneMbps
}

// meshLinks resolves the per-node access link from the standard bandwidth knobs. If either
// SEGMENT_UP_MBPS or SEGMENT_DOWN_MBPS is set the link is asymmetric (an unset side falls back
// to the symmetric rate for the uplink and a generous 10x for the downlink); otherwise the link
// is symmetric at SEGMENT_MESH_MBPS, defaulting to defaultRate. The asymmetric, upload-bound
// form is the base — see the note on asymmetricLinks.
//
// SEGMENT_BUILDER_UP_MBPS carves node 0 out as a well-provisioned builder with a symmetric
// datacenter link, leaving the rest on the validator link above. In Gloas the payload is
// published by the builder; the source is mobbed for direct IWANT pulls (not floodpublish),
// so throttling node 0 to the validator uplink manufactures a first-hop bottleneck. Unset, node
// 0 is a plain node — the local (home) builder. Node 0 must be the publisher.
//
// SEGMENT_DATACENTER_PCT makes that fraction of the remaining nodes datacenter-hosted (symmetric
// SEGMENT_DATACENTER_MBPS, default 1 Gbps), the rest on the validator link — mainnet's mix of
// hosted and home nodes. Placement is by index, which the random-regular graph scatters through
// the topology; datacenter relays speed the median but the deadline tail stays home-bound.
//
// SEGMENT_SLOW_PCT is the mirror: that fraction of the remaining nodes on a thin link
// (SEGMENT_SLOW_UP_MBPS, default 10; SEGMENT_SLOW_DOWN_MBPS, default 2x up) — stragglers whose
// segments a receiver may have to wait for, or route around.
func meshLinks(t *testing.T, n, defaultRate int) []simlibp2p.NodeLinkSettingsAndCount {
	t.Helper()
	// SEGMENT_TIERS sets every node's link (tiers_test.go) and refuses the knobs below.
	if tiers := tiersFromEnv(t, n); tiers != nil {
		return gossipsim.WithFlowBuckets(tierLinks(tiers))
	}
	var out []simlibp2p.NodeLinkSettingsAndCount
	for _, c := range linkClasses(t, n, defaultRate) {
		out = append(out, simlibp2p.NodeLinkSettingsAndCount{
			LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: c.Down},
				Uplink:   simnet.LinkSettings{BitsPerSecond: c.Up},
			},
			Count: c.Count,
		})
	}
	return gossipsim.WithFlowBuckets(out)
}

// linkClasses is meshLinks' population as named classes in node order, which the cross-check
// dump's resolved-network record carries (gossipsim.LinkClass): node 0 alone, "builder" under
// SEGMENT_BUILDER_UP_MBPS and "source" on the validator link otherwise; then the datacenter block,
// the slow block and the "home" rest; under the heterogeneity sweep one "sigma" class per node
// after node 0. meshLinks flattens it, so the record and the network cannot disagree.
func linkClasses(t *testing.T, n, defaultRate int) []gossipsim.LinkClass {
	t.Helper()
	if os.Getenv("SEGMENT_TIERS") != "" {
		t.Fatal("SEGMENT_TIERS: the links are the tiers', which the resolved-network record does not carry")
	}
	sym := func(bps int) (int, int) { return bps, bps }

	var up, down int
	if envMbps("SEGMENT_UP_MBPS", 0) > 0 || envMbps("SEGMENT_DOWN_MBPS", 0) > 0 {
		up = envMbps("SEGMENT_UP_MBPS", 0)
		down = envMbps("SEGMENT_DOWN_MBPS", 0)
		if up == 0 {
			up = envMbps("SEGMENT_MESH_MBPS", defaultRate)
		}
		if down == 0 {
			down = 10 * up
		}
	} else {
		up, down = sym(envMbps("SEGMENT_MESH_MBPS", defaultRate))
	}

	// node 0 is the publisher: a datacenter builder if configured, else a plain (home) node.
	node0 := gossipsim.LinkClass{Name: "source", Up: up, Down: down, Count: 1}
	if b := envMbps("SEGMENT_BUILDER_UP_MBPS", 0); b > 0 {
		node0.Name = "builder"
		node0.Up, node0.Down = sym(b)
	}

	// The heterogeneity sweep replaces the class blocks with a drawn population, one entry per
	// node. The builder keeps its own link: mixing the first hop into the population's spread
	// would confound it with the relay path, which Q33 already paid for once.
	if ups := sigmaUplinks(t, n, up); ups != nil {
		ratio := float64(down) / float64(up)
		out := []gossipsim.LinkClass{node0}
		for i := 1; i < n; i++ {
			out = append(out, gossipsim.LinkClass{Name: "sigma", Up: ups[i], Down: int(float64(ups[i]) * ratio), Count: 1})
		}
		t.Logf("      %s", sigmaLinkLine(ups))
		return out
	}

	rest := n - 1
	dcCount, slowCount := meshLinkCounts(t, n)

	out := []gossipsim.LinkClass{node0}
	if dcCount > 0 {
		dc, _ := sym(envMbps("SEGMENT_DATACENTER_MBPS", 1000*simlibp2p.OneMbps))
		out = append(out, gossipsim.LinkClass{Name: "datacenter", Up: dc, Down: dc, Count: dcCount})
	}
	if slowCount > 0 {
		slowUp := envMbps("SEGMENT_SLOW_UP_MBPS", 10*simlibp2p.OneMbps)
		out = append(out, gossipsim.LinkClass{Name: "slow", Up: slowUp, Down: envMbps("SEGMENT_SLOW_DOWN_MBPS", 2*slowUp), Count: slowCount})
	}
	// The home block is appended even when empty, as meshLinks always did.
	out = append(out, gossipsim.LinkClass{Name: "home", Up: up, Down: down, Count: rest - dcCount - slowCount})
	return out
}

// regimeRule is the oracle regime rule (hedge-and-adaptivity plan, E4/E5): SEGMENT_A_REGIME_RULE=1
// makes each node choose its A parameters from R, the payload's wire time on its own configured
// uplink over the propagation round trip (SEGMENT_A_REGIME_RTT_MS, default 50), instead of from
// the payload size alone: push degree r = 4 for R ≤ 0.85, 3 for R ≤ 1.3, 2 above; the request
// discipline, the offer table, the park and the tail hedge for R ≥ 1.5 only. On the 50 Mbps home
// uplink at the default round trip the thresholds fall at 256, 384 and 512 KiB of raw payload,
// which is aadapt2's size rule; a node on another link picks differently. An oracle: the uplink
// and the payload length are configuration a node does not learn from the wire, and the
// settings are fixed at construction.
type regimeRule struct {
	active bool
	rtt    time.Duration
	bytes  int
	uplink []int // bits per second, per node
}

func regimeRuleFor(t *testing.T, links []simlibp2p.NodeLinkSettingsAndCount, n int) regimeRule {
	t.Helper()
	if os.Getenv("SEGMENT_A_REGIME_RULE") == "" {
		return regimeRule{}
	}
	bytes, err := strconv.Atoi(os.Getenv("SEGMENT_PAYLOAD_BYTES"))
	if err != nil || bytes <= 0 {
		t.Fatalf("SEGMENT_A_REGIME_RULE needs SEGMENT_PAYLOAD_BYTES, got %q", os.Getenv("SEGMENT_PAYLOAD_BYTES"))
	}
	rr := regimeRule{active: true, rtt: envDuration("SEGMENT_A_REGIME_RTT_MS", 50*time.Millisecond), bytes: bytes}
	for _, l := range links {
		for c := 0; c < l.Count; c++ {
			rr.uplink = append(rr.uplink, l.LinkSettings.Uplink.BitsPerSecond)
		}
	}
	if len(rr.uplink) != n {
		t.Fatalf("regime rule: %d link settings for %d nodes", len(rr.uplink), n)
	}
	return rr
}

// R is the node's wire time for the payload over the round trip.
func (rr regimeRule) R(i int) float64 {
	if !rr.active || rr.uplink[i] <= 0 {
		return 0
	}
	return (8 * float64(rr.bytes) / float64(rr.uplink[i])) / rr.rtt.Seconds()
}

// degree is the push degree the rule picks for the node.
func (rr regimeRule) degree(i int) int {
	r := rr.R(i)
	switch {
	case r <= 0.85:
		return 4
	case r <= 1.3:
		return 3
	}
	return 2
}

// large reports whether the node is in the large-payload regime: the request discipline on.
func (rr regimeRule) large(i int) bool { return rr.active && rr.R(i) >= 1.5 }

// meshLinkCounts is the link-class arithmetic of meshLinks on its own: how many non-publisher
// nodes are datacenter-hosted and how many are on thin links. Placement is by index, the
// datacenter block first from node 1, the slow block after it; the horizon report reads the
// classes back through the same function.
func meshLinkCounts(t *testing.T, n int) (dcCount, slowCount int) {
	t.Helper()
	if os.Getenv("SEGMENT_TIERS") != "" {
		t.Fatal("SEGMENT_TIERS: the links are the tiers', and this caller reads the datacenter and slow classes")
	}
	rest := n - 1
	if v := os.Getenv("SEGMENT_DATACENTER_PCT"); v != "" {
		pct, err := strconv.Atoi(v)
		if err != nil || pct < 0 || pct > 100 {
			t.Fatalf("bad SEGMENT_DATACENTER_PCT %q (want 0-100)", v)
		}
		dcCount = pct * rest / 100
	}
	if v := os.Getenv("SEGMENT_SLOW_PCT"); v != "" {
		pct, err := strconv.Atoi(v)
		if err != nil || pct < 0 || pct > 100 {
			t.Fatalf("bad SEGMENT_SLOW_PCT %q (want 0-100)", v)
		}
		slowCount = pct * rest / 100
	}
	if dcCount+slowCount > rest {
		t.Fatalf("SEGMENT_DATACENTER_PCT and SEGMENT_SLOW_PCT together exceed the %d non-publisher nodes", rest)
	}
	return dcCount, slowCount
}

// segmentSizeBytes returns the segment size for the run: DefaultSegmentSize (32 KiB) unless
// SEGMENT_SIZE_BYTES overrides it. Dimension 8's knob: for a 1 MiB payload, 32 KiB is K=32,
// 16 KiB is K=64, 8 KiB is K=128. Proof overhead per segment grows with depth as K rises.
func segmentSizeBytes(t *testing.T) int {
	t.Helper()
	v := os.Getenv("SEGMENT_SIZE_BYTES")
	if v == "" {
		if strictCells() {
			t.Fatal("SEGMENT_STRICT: SEGMENT_SIZE_BYTES (or SEGMENT_FIXED_COUNT) must be set; the unit is part of the arm, not a default")
		}
		return segments.DefaultSegmentSize
	}
	k, err := strconv.Atoi(v)
	if err != nil || k <= 0 {
		t.Fatalf("bad SEGMENT_SIZE_BYTES %q", v)
	}
	return k
}

// phasePubsubOpts builds the per-node options for a phase-forwarding arm: the forked
// gossipsub's phase transition at push degree r, the IHAVE budget raised to carry one
// announce per forwarded message, and the source-side staggering policy from the
// environment: SEGMENT_PHASE_SRC=immediate|delay|rotate|wide, with SEGMENT_PHASE_SRC_DELAY_MS
// (default 100) for delay and SEGMENT_PHASE_SRC_DEGREE (default 1 rotate / 8 wide) for the
// other two.
func phasePubsubOpts(t *testing.T, r int) []pubsub.Option {
	return phasePubsubOptsMatch(t, r, func(string) bool { return true })
}

// phasePubsubOptsMatch is phasePubsubOpts with an explicit topic matcher.
//
// The matcher matters as soon as a cell carries more than one kind of traffic. The two-publisher
// driver puts a block on its own topic, and the block must propagate the way a real block does --
// ordinary gossipsub, eager push to the whole mesh. Phase-forwarding it too would push it to only r
// peers and announce to the rest, making the block artificially slow and inflating exactly the
// inversion count the experiment exists to measure.
func phasePubsubOptsMatch(t *testing.T, r int, match func(string) bool) []pubsub.Option {
	t.Helper()
	// meshParams(), not p2p.GossipSubParams(): these per-node opts are applied *after* the base
	// opts, so building from the raw production params would silently override SEGMENT_MESH_D for
	// every phase arm -- which it did, leaving the mesh at D=8 while the settle band was computed
	// for the requested D.
	pp := meshParams()
	// Phase forwarding announces per message, immediately: gossipsub.go sends one IHAVE RPC per
	// (message, peer) carrying a single id, which is the point — the receiver pulls at once rather
	// than waiting for the heartbeat's gossip. But MaxIHaveMessages counts IHAVE *RPCs* received
	// from a peer within one heartbeat (700 ms here) and defaults to 10, a figure sized for stock
	// gossipsub, which announces only from the heartbeat: one RPC per peer per heartbeat carrying
	// up to MaxIHaveLength = 5000 ids. Under phase forwarding a relay sends one RPC per segment, so
	// a K = 32 group inside one heartbeat puts 32 RPCs on each link and the default drops 22 of
	// them silently. Hence the raise. The honest fix is to batch the immediate announcements per
	// peer, which the wire format already allows; SEGMENT_MAX_IHAVE_MESSAGES exists to measure what
	// the default costs, for honest relays and for a liar alike.
	pp.MaxIHaveMessages = 4096
	if v := os.Getenv("SEGMENT_MAX_IHAVE_MESSAGES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_MAX_IHAVE_MESSAGES %q", v)
		}
		pp.MaxIHaveMessages = k
	}
	// SEGMENT_MAX_IDONTWANT_MESSAGES moves the IDONTWANT frames a peer may send in a heartbeat (stock
	// 1,000). A frame past it is ignored whole, with the HAVE bitmaps and hose acknowledgements it
	// carries; at one chunk a message every group costs about two such frames a mesh link, so many
	// small messages pass the stock figure where one payload's chunks never did (TestSmallMessages).
	if v := os.Getenv("SEGMENT_MAX_IDONTWANT_MESSAGES"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k < 1 {
			t.Fatalf("bad SEGMENT_MAX_IDONTWANT_MESSAGES %q", v)
		}
		pp.MaxIDontWantMessages = k
	}
	opts := []pubsub.Option{
		pubsub.WithGossipSubParams(pp),
		pubsub.WithPhaseForwarding(match, r),
	}
	// SEGMENT_ANNOUNCE_EXTRA=all: offers to every joined peer at forward time, the push and its
	// decay on the mesh as before (meshParams turns heartbeat gossip off for it).
	if announceExtra() == "all" {
		if os.Getenv("SEGMENT_PHASE_MESHLESS") != "" {
			t.Fatal("SEGMENT_ANNOUNCE_EXTRA=all excludes SEGMENT_PHASE_MESHLESS")
		}
		opts = append(opts, pubsub.WithPhaseAnnounceAllJoined())
	}
	if os.Getenv("SEGMENT_PHASE_ANNOUNCE_HOLDERS") != "" {
		opts = append(opts, pubsub.WithPhaseAnnounceHolders())
	}
	// SEGMENT_PHASE_FIXED_BUDGET=1: the split without the phase (push r, announce the rest,
	// no IDONTWANT-driven decay of r).
	if os.Getenv("SEGMENT_PHASE_FIXED_BUDGET") != "" {
		opts = append(opts, pubsub.WithPhaseFixedBudget())
	}
	// Selection policy for the pushed subset: default sel=rank; "rr" is
	// sender-side round-robin; "fewest" is appended by the realistic mesh after the HAVE options.
	switch os.Getenv("SEGMENT_PHASE_SEL") {
	case "", "rank", "fewest":
	case "rr":
		opts = append(opts, pubsub.WithPhaseSelectRR())
	default:
		t.Fatalf("bad SEGMENT_PHASE_SEL %q", os.Getenv("SEGMENT_PHASE_SEL"))
	}
	if v := os.Getenv("SEGMENT_PHASE_MESHLESS"); v != "" {
		a, err := strconv.Atoi(v)
		if err != nil || a < 0 {
			t.Fatalf("bad SEGMENT_PHASE_MESHLESS %q (announce width, 0 = all)", v)
		}
		opts = append(opts, pubsub.WithPhaseMeshless(a))
	}
	mode := os.Getenv("SEGMENT_PHASE_SRC")
	if mode == "" || mode == "immediate" {
		return opts
	}
	delay := envDuration("SEGMENT_PHASE_SRC_DELAY_MS", 100*time.Millisecond)
	degree := 0
	if v := os.Getenv("SEGMENT_PHASE_SRC_DEGREE"); v != "" {
		k, err := strconv.Atoi(v)
		if err != nil || k <= 0 {
			t.Fatalf("bad SEGMENT_PHASE_SRC_DEGREE %q", v)
		}
		degree = k
	}
	var m pubsub.PhaseSourceMode
	switch mode {
	case "delay":
		m = pubsub.PhaseSourceDelay
	case "rotate":
		m = pubsub.PhaseSourceRotate
		if degree == 0 {
			degree = 1
		}
	case "wide":
		m = pubsub.PhaseSourceWidePush
		if degree == 0 {
			degree = 8
		}
	default:
		t.Fatalf("bad SEGMENT_PHASE_SRC %q", mode)
	}
	return append(opts, pubsub.WithPhaseSourcePolicy(m, delay, degree))
}

// TestTopologyGenerators checks the graphs before any of them carries an experiment. A wrong
// edge list produces a plausible-looking measurement of the wrong thing.
func TestTopologyGenerators(t *testing.T) {
	t.Run("line", func(t *testing.T) {
		es := line(5)
		require.Equal(t, 4, len(es))
		require.Equal(t, true, connected(5, es))
		d := degrees(5, es)
		require.DeepEqual(t, []int{1, 2, 2, 2, 1}, d)
		require.Equal(t, 0, len(line(1)), "a single node has no edges")
	})

	t.Run("star", func(t *testing.T) {
		es := star(5)
		require.Equal(t, 4, len(es))
		require.Equal(t, true, connected(5, es))
		d := degrees(5, es)
		require.DeepEqual(t, []int{4, 1, 1, 1, 1}, d)
	})

	t.Run("grid", func(t *testing.T) {
		es := grid(3, 3)
		// 2 horizontal per row x 3 rows, plus 2 vertical per column x 3 columns.
		require.Equal(t, 12, len(es))
		require.Equal(t, true, connected(9, es))
		d := degrees(9, es)
		require.Equal(t, 2, d[0], "corner has two neighbours")
		require.Equal(t, 4, d[4], "centre has four neighbours")
		require.Equal(t, 3, d[1], "edge has three neighbours")
	})

	t.Run("random regular is regular and connected", func(t *testing.T) {
		es, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		require.Equal(t, 20*8/2, len(es))
		require.Equal(t, true, connected(20, es))
		for i, d := range degrees(20, es) {
			require.Equal(t, 8, d, fmt.Sprintf("node %d degree", i))
		}
	})

	t.Run("random regular is deterministic in seed", func(t *testing.T) {
		a, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		b, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		require.DeepEqual(t, a, b)
		c, err := randomRegular(20, 8, 43)
		require.NoError(t, err)
		require.Equal(t, false, isEqualEdges(a, c), "a different seed should give a different graph")
	})

	t.Run("random regular rejects impossible parameters", func(t *testing.T) {
		_, err := randomRegular(5, 5, 1)
		require.NotNil(t, err, "degree must be below the node count")
		_, err = randomRegular(5, 3, 1)
		require.NotNil(t, err, "n*d must be even")
	})

	t.Run("mixing moves away from the ring it starts from", func(t *testing.T) {
		es, err := randomRegular(20, 8, 42)
		require.NoError(t, err)
		require.Equal(t, false, isEqualEdges(es, circulant(20, 8)), "swaps should have changed the graph")
	})

	t.Run("link settings", func(t *testing.T) {
		u := uniformLinks(6, 20*simlibp2p.OneMbps)
		require.Equal(t, 6, u[0].Count)
		require.Equal(t, u[0].LinkSettings.Downlink.BitsPerSecond, u[0].LinkSettings.Uplink.BitsPerSecond)

		// E3 and E5 need the sender's uplink to be the scarce resource rather than the
		// receiver's downlink -- see the note on asymmetricLinks.
		a := asymmetricLinks(6, 5*simlibp2p.OneMbps, 100*simlibp2p.OneMbps)
		require.Equal(t, true,
			a[0].LinkSettings.Uplink.BitsPerSecond < a[0].LinkSettings.Downlink.BitsPerSecond)
	})

	t.Run("connected detects a split graph", func(t *testing.T) {
		require.Equal(t, false, connected(4, []edge{newEdge(0, 1), newEdge(2, 3)}))
	})
}

// TestLatencyMatrix checks the per-pair lookup, which is the capability the harness offers and
// the experiments have not been using.
func TestLatencyMatrix(t *testing.T) {
	// Node 2 is "far": every packet touching it costs more.
	f := latencyMatrix(4, func(from, to int) time.Duration {
		if from == 2 || to == 2 {
			return 100 * time.Millisecond
		}
		return 10 * time.Millisecond
	})
	addr := func(i int) net.Addr {
		return &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 8000}
	}
	require.Equal(t, 10*time.Millisecond, f(&simnet.Packet{From: addr(0), To: addr(1)}))
	require.Equal(t, 100*time.Millisecond, f(&simnet.Packet{From: addr(0), To: addr(2)}))
	require.Equal(t, 100*time.Millisecond, f(&simnet.Packet{From: addr(2), To: addr(3)}))

	// An endpoint outside the matrix falls back rather than reporting no latency at all.
	unknown := &net.UDPAddr{IP: net.IPv4(203, 0, 113, 9), Port: 8000}
	require.Equal(t, defaultLatency, f(&simnet.Packet{From: addr(0), To: unknown}))
}

// TestTopologyScaleCost stands up a degree-8 topology and records the cost of *existing*.
//
// **This is not a capacity measurement, and it has been misread as one three times.** It pushes a
// five-byte message, so its ~89 goroutines and ~0.9 MiB per node cover standing the topology up and
// nothing else. Carrying a real payload costs about **6.6 MiB per node** -- measured at n=500 in
// TestQ6RealisticMesh, seven times higher -- because in-flight segments, reassembly buffers and
// per-peer queues all scale with the transfer, not with the graph.
//
// Use this to check the graph forms. For "how large a network can we drive", use Q6's figures.
// Do not read a latency number out of this test either: a five-byte message measures mesh state.
//
// The resource figures are logged rather than asserted -- they are process-wide, so other tests in
// this binary contribute -- but they are the right order of magnitude for what they do cover.
func TestTopologyScaleCost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nodes = 30
		edges, err := randomRegular(nodes, 8, 7)
		require.NoError(t, err)
		nw, stop := newSimNetwork(t, networkConfig{
			links: uniformLinks(nodes, 20*simlibp2p.OneMbps),
			edges: edges,
		})
		defer stop()

		topicStr := segmentTopic()
		topics := make([]*pubsub.Topic, nodes)
		subs := make([]*pubsub.Subscription, nodes)
		for i, ps := range nw.Pubsubs {
			topic, err := ps.Join(topicStr)
			require.NoError(t, err)
			registerProcValidator(t, ps, topicStr)
			topics[i] = topic
			sub, err := topic.Subscribe()
			require.NoError(t, err)
			defer sub.Cancel()
			subs[i] = sub
		}
		time.Sleep(meshFormation)
		synctest.Wait()

		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		t.Logf("%d nodes at degree 8: %d goroutines, %d MiB heap (process-wide)",
			nodes, runtime.NumGoroutine(), ms.HeapAlloc>>20)

		// Every node receives, which is the assertion that makes the cost figure meaningful:
		// a graph that came up but does not deliver would cost the same.
		payload := []byte("scale cost probe")
		require.NoError(t, topics[0].Publish(context.Background(), payload))
		for i := 1; i < nodes; i++ {
			msg, err := subs[i].Next(context.Background())
			require.NoError(t, err)
			require.DeepEqual(t, payload, msg.Data, fmt.Sprintf("node %d", i))
		}
	})
}

// TestMultiNodeTopologyForms is the smoke test for the helper itself: a topology larger than two
// nodes comes up, meshes, and carries a message to a node that is not adjacent to the publisher.
// It says nothing about timing.
func TestMultiNodeTopologyForms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nodes = 4
		nw, stop := newSimNetwork(t, networkConfig{
			links: uniformLinks(nodes, 20*simlibp2p.OneMbps),
			edges: line(nodes),
		})
		defer stop()
		require.Equal(t, nodes, nw.Len())

		topicStr := segmentTopic()
		topics := make([]*pubsub.Topic, nodes)
		subs := make([]*pubsub.Subscription, nodes)
		for i, ps := range nw.Pubsubs {
			topic, err := ps.Join(topicStr)
			require.NoError(t, err)
			registerProcValidator(t, ps, topicStr)
			topics[i] = topic
			sub, err := topic.Subscribe()
			require.NoError(t, err)
			defer sub.Cancel()
			subs[i] = sub
		}
		time.Sleep(meshFormation)
		synctest.Wait()

		// Publish at one end and read at the other: node 3 has no edge to node 0, so anything
		// it receives was forwarded, which is what makes this a topology test.
		payload := []byte("segment topology smoke test")
		require.NoError(t, topics[0].Publish(context.Background(), payload))

		msg, err := subs[nodes-1].Next(context.Background())
		require.NoError(t, err)
		require.DeepEqual(t, payload, msg.Data)
	})
}

// requireSlowTests skips a measurement that is too expensive for the package's Bazel budget.
//
// The package is size = "small" (60 s), and the wall-clock sweeps run for minutes: real time is
// the price of leaving the synctest bubble. They are measurements, not regression tests, so they
// are opt-in rather than trimmed until meaningless.
//
//	SEGMENT_SLOW_TESTS=1 go test ./beacon-chain/p2p/segmentintegrationtest/ -run <name> -v -timeout 30m
func requireSlowTests(t *testing.T) {
	t.Helper()
	if os.Getenv("SEGMENT_SLOW_TESTS") == "" {
		t.Skip("set SEGMENT_SLOW_TESTS=1 to run wall-clock measurements (minutes, not seconds)")
	}
}

// connectivityDegree returns the graph degree to build at, honouring SEGMENT_DEGREE.
//
// Clamped below n so randomRegular can satisfy it, and nudged to keep n*d even, which a regular
// graph requires.
func connectivityDegree(t *testing.T, n int) int {
	t.Helper()
	d := defaultConnectivityDegree
	if v := os.Getenv("SEGMENT_DEGREE"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("bad SEGMENT_DEGREE %q: %v", v, err)
		}
		d = parsed
	}
	if d >= n {
		d = n - 1
	}
	// A regular graph needs n*d even, and an odd degree additionally needs an even n.
	if n*d%2 != 0 {
		d--
	}
	if d < 2 {
		d = 2
	}
	return d
}

// meshGraph builds the connectivity graph for a mesh experiment.
//
// Use this rather than calling randomRegular with a literal degree: the whole point is that the
// number chosen here is *not* D, and a literal at the call site is how that invariant was lost in
// the first place.
func meshGraph(t *testing.T, n int) []edge {
	t.Helper()
	d := connectivityDegree(t, n)
	require.Equal(t, true, d > gossipDhi,
		fmt.Sprintf("connectivity degree %d must exceed Dhi=%d, or every peer can be a mesh peer "+
			"and there are no non-mesh peers to gossip or announce to", d, gossipDhi))
	edges, err := randomRegular(n, d, meshGraphSeed(t))
	require.NoError(t, err)
	return edges
}

// failWithholdSet selects the F1 withholding nodes: SEGMENT_FAIL_WITHHOLD_PCT percent of
// the non-publisher population, hash-ranked and stateless (see failSelect).
func failWithholdSet(t *testing.T, n int) map[int]bool {
	return failSelect(t, n, "SEGMENT_FAIL_WITHHOLD_PCT", 0xF1F1F1F1F1F1F1F1)
}

// failSpoofSet selects the IDONTWANT spoofers, SEGMENT_FAIL_IDW_SPOOF_PCT percent, on their
// own domain so the set is independent of the withholders' at equal percentages.
func failSpoofSet(t *testing.T, n int) map[int]bool {
	return failSelect(t, n, "SEGMENT_FAIL_IDW_SPOOF_PCT", 0xD07D07D07D07D07D)
}

// narrowHolders reads SEGMENT_FAIL_PUBLISH_NARROW=w:h, the last-piece screen's placement: the
// publisher does not send the last w ids; h placed honest holders publish them instead. The
// holders are the first h honest non-publisher nodes of the slow block when the cell has one
// (honest holders on thin uplinks, where a hedged burst hurts), else of the whole population.
func narrowHolders(t *testing.T, n int) (w int, holders []int) {
	t.Helper()
	v := os.Getenv("SEGMENT_FAIL_PUBLISH_NARROW")
	if v == "" {
		return 0, nil
	}
	var h int
	if _, err := fmt.Sscanf(v, "%d:%d", &w, &h); err != nil || w <= 0 || h <= 0 {
		t.Fatalf("bad SEGMENT_FAIL_PUBLISH_NARROW %q (want w:h)", v)
	}
	attacker, spoof := failWithholdSet(t, n), failSpoofSet(t, n)
	dcCount, slowCount := meshLinkCounts(t, n)
	lo, hi := 1, n
	if slowCount > 0 {
		lo, hi = 1+dcCount, 1+dcCount+slowCount
	}
	for i := lo; i < hi && len(holders) < h; i++ {
		if attacker[i] || spoof[i] {
			continue
		}
		holders = append(holders, i)
	}
	if len(holders) < h {
		t.Fatalf("SEGMENT_FAIL_PUBLISH_NARROW: only %d honest holders available for %d", len(holders), h)
	}
	return w, holders
}

// failPublishOmit selects w shard indices the publisher never sends (F5 source omission).
// Hash-ranked from a domain-separated fail seed so the set
// is deterministic and stable across arms at a given w. For a coded arm with margin R,
// w <= R is tolerated by construction; for an uncoded arm any w >= 1 leaves the omitted
// segments unreachable, so completion is right-censored — the positive control that the
// harness detects permanent omission as non-completion, not as a slow tail.
func failPublishOmit(t *testing.T, total int) map[int]bool {
	t.Helper()
	v := os.Getenv("SEGMENT_FAIL_PUBLISH_WITHHOLD")
	if v == "" {
		return nil
	}
	w, err := strconv.Atoi(v)
	if err != nil || w <= 0 || w >= total {
		t.Fatalf("bad SEGMENT_FAIL_PUBLISH_WITHHOLD %q (1..%d)", v, total-1)
	}
	seed := mix64(meshGraphSeed(t) ^ 0xF5F5F5F5F5F5F5F5)
	idxs := make([]int, total)
	for i := range idxs {
		idxs[i] = i
	}
	sort.Slice(idxs, func(a, b int) bool {
		return mix64(seed^uint64(idxs[a])) > mix64(seed^uint64(idxs[b]))
	})
	out := make(map[int]bool, w)
	for _, i := range idxs[:w] {
		out[i] = true
	}
	t.Cleanup(func() { t.Logf("failure exposure: publisher omitted %d of %d shards", w, total) })
	return out
}

// srcPerPeer is SEGMENT_SRC_PER_PEER=<v>: the publisher injects v frames per mesh peer of each
// message, v times its mesh size at publish, the rest omitted (privacy: with one copy per frame
// and no announces, SEGMENT_PHASE_SRC=wide with degree 1, each mesh peer gets exactly v). 0 unset.
func srcPerPeer(t *testing.T) int {
	t.Helper()
	v := os.Getenv("SEGMENT_SRC_PER_PEER")
	if v == "" {
		return 0
	}
	c, err := strconv.Atoi(v)
	if err != nil || c < 1 {
		t.Fatalf("bad SEGMENT_SRC_PER_PEER %q (want frames per mesh peer >= 1)", v)
	}
	return c
}

// srcPerPeerOmit omits all but keep of total frames, a hash-ranked subset as failPublishOmit's.
func srcPerPeerOmit(t *testing.T, total, keep int) map[int]bool {
	t.Helper()
	if keep >= total {
		return nil
	}
	seed := mix64(meshGraphSeed(t) ^ 0x5E5E5E5E5E5E5E5E)
	idxs := make([]int, total)
	for i := range idxs {
		idxs[i] = i
	}
	sort.Slice(idxs, func(a, b int) bool {
		return mix64(seed^uint64(idxs[a])) > mix64(seed^uint64(idxs[b]))
	})
	out := make(map[int]bool, total-keep)
	for _, i := range idxs[:total-keep] {
		out[i] = true
	}
	t.Logf("source per-peer cap: %d of %d frames injected", keep, total)
	return out
}

// failSelect returns the fixed-size non-publisher node set for a failure mode: pct percent
// of n-1, ranked by hash(domain seed, index), stateless and identical across arms.
// domain separates one mode's set from another's
// at the same seed. Returns nil when pctEnv is unset.
func failSelect(t *testing.T, n int, pctEnv string, domain uint64) map[int]bool {
	t.Helper()
	v := os.Getenv(pctEnv)
	if v == "" {
		return nil
	}
	pct, err := strconv.Atoi(v)
	if err != nil || pct <= 0 || pct >= 100 {
		t.Fatalf("bad %s %q", pctEnv, v)
	}
	seed := mix64(meshGraphSeed(t) ^ domain)
	count := (pct*(n-1) + 50) / 100
	if count < 1 {
		count = 1
	}
	idxs := make([]int, 0, n-1)
	for i := 1; i < n; i++ {
		idxs = append(idxs, i)
	}
	sort.Slice(idxs, func(a, b int) bool {
		return mix64(seed^uint64(idxs[a])) > mix64(seed^uint64(idxs[b]))
	})
	out := make(map[int]bool, count)
	for _, i := range idxs[:count] {
		out[i] = true
	}
	return out
}

// failSendDelaySet selects the F2b slowed-writer nodes.
func failSendDelaySet(t *testing.T, n int) map[int]bool {
	return failSelect(t, n, "SEGMENT_FAIL_SEND_PCT", 0xF2B0F2B0F2B0F2B0)
}

// failureDeadline is the slot-relevant completion deadline that rate@ reports against,
// 4 s unless SEGMENT_DEADLINE_MS overrides it. It
// does not stop the run — completion beyond it still lands in the CDF; censoring happens
// only at the harness timeout.
func failureDeadline(t *testing.T) time.Duration {
	t.Helper()
	v := os.Getenv("SEGMENT_DEADLINE_MS")
	if v == "" {
		return 4 * time.Second
	}
	ms, err := strconv.Atoi(v)
	if err != nil || ms <= 0 {
		t.Fatalf("bad SEGMENT_DEADLINE_MS %q", v)
	}
	return time.Duration(ms) * time.Millisecond
}

// announceStats is the cell's announce-rate histogram (measurement only): every node's router
// folds its per-(peer, heartbeat) control-RPC counts into it at each heartbeat, the driver resets
// it at publish so it describes the measured diffusion, and it is read after the run — no
// round-trip into any router, so it cannot perturb what it measures.
var announceStats = &pubsub.IHaveRPCStats{}

// parkBreaks and parks are the cell's commitment-enforcement counters, package-level so the
// driver can read them per message; zeroed when a network is built.
var parkBreaks, parks, offerRetries atomic.Int64

// offerOutcomes is the cell's count of what every node's offer table did with the announcements
// it was given (pubsub.WithOfferOutcomes), by the group the announced id belongs to. An id names
// its group either as a structured message id or, when the announcement came as a HAVE bitmap,
// as an ask by index (root and index); the runner's cells announce by bitmap. Groups are listed
// in the order their first outcome was seen, which is the cell's publish order.
var offerOutcomes offerOutcomeCounts

type offerOutcomeCounts struct {
	mu      sync.Mutex
	byGroup map[string]*[3]int64 // group root -> counts, indexed by pubsub.OfferOutcome
	order   []string             // group roots, first seen first
	other   [3]int64             // ids that name no group
}

// totals is every outcome counted so far, over every group and the ids outside any.
func (c *offerOutcomeCounts) totals() [3]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.other
	for _, n := range c.byGroup {
		for i := range t {
			t[i] += n[i]
		}
	}
	return t
}

func (c *offerOutcomeCounts) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byGroup, c.order, c.other = make(map[string]*[3]int64), nil, [3]int64{}
}

// note is the hook: it runs on a router's event loop, for every node of the cell.
func (c *offerOutcomeCounts) note(mid string, o pubsub.OfferOutcome) {
	if o < 0 || int(o) >= len(c.other) {
		return
	}
	var root string
	ok := false
	if k, isSeg := segIDKey(mid); isSeg {
		root, ok = string(k.group[:]), true
	} else if r, _, isWant := pubsub.DecodeHaveWant(mid); isWant {
		root, ok = r, true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !ok {
		c.other[o]++
		return
	}
	n := c.byGroup[root]
	if n == nil {
		n = new([3]int64)
		c.byGroup[root] = n
		c.order = append(c.order, root)
	}
	n[o]++
}

// offerPeerBoundFromEnv reads SEGMENT_OFFER_PER_PEER, the offer table's per-peer bound: how many
// undelivered ids one peer may be recorded for in the ordered lists. Unset: the fork's 256, one
// count over every id of the peer, and no line in the log. A number: that bound, counted the
// same way. "group": the bound by group (pubsub.WithOfferPeerBoundByGroup), under which a peer is
// recorded for the ids of a group of which the node holds a validated chunk, and the 256 covers
// only its other ids. The line returned names what the harness asked the routers for; a cell's
// reader can require it.
func offerPeerBoundFromEnv(t *testing.T) (pubsub.Option, string) {
	t.Helper()
	v := os.Getenv("SEGMENT_OFFER_PER_PEER")
	switch v {
	case "":
		return nil, ""
	case "group":
		// The fork's rule is meant to run with the expiry rule, which drops a group's offers with
		// its holdings; without it the group's ids would return to the bounded count.
		if rules, _ := specV05FromEnv(t); !rules.Expiry {
			t.Fatal("SEGMENT_OFFER_PER_PEER=group needs the expiry rule (SEGMENT_V05 with d, or all)")
		}
		return pubsub.WithOfferPeerBoundByGroup(), fmt.Sprintf(
			"offer table: per-peer bound by group (SEGMENT_OFFER_PER_PEER=group): up to %d ids of a group with a validated chunk held, %d across the peer's other ids",
			pubsub.OfferPerPeerGroup, pubsub.OfferPerPeer)
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		t.Fatalf("bad SEGMENT_OFFER_PER_PEER %q: want a number of at least 1, or group", v)
	}
	return pubsub.WithOfferPeerBound(n), fmt.Sprintf("offer table: per-peer bound %d ids (SEGMENT_OFFER_PER_PEER=%d)", n, n)
}

// offerOutcomeGroupLines is the most groups the report gives a line each; above it, one line
// sums them. Every cell before TestSmallMessages had at most a dozen groups.
const offerOutcomeGroupLines = 64

// lines is the cell's report: the totals, then a line a group. A pair is recorded again when it
// is announced after the table dropped it (its age, its peer or its group gone), so the first
// figure counts recordings; a refused pair is refused at each announcement of it.
func (c *offerOutcomeCounts) lines() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := c.other
	for _, n := range c.byGroup {
		for i := range total {
			total[i] += n[i]
		}
	}
	row := func(n [3]int64) string {
		return fmt.Sprintf("%d recordings, %d announcements refused at the per-peer bound and %d at the per-id bound",
			n[pubsub.OfferRecorded], n[pubsub.OfferRefusedPeerBound], n[pubsub.OfferRefusedIDBound])
	}
	out := []string{fmt.Sprintf("offer outcomes, every node of this process, %d groups: %s", len(c.order), row(total))}
	if len(c.order) > offerOutcomeGroupLines {
		// A cell of many groups (TestSmallMessages: a group a message) gets one line for them all:
		// how many groups saw a refusal of either kind, and the most refused in one group.
		refused, most := 0, int64(0)
		for _, root := range c.order {
			n := c.byGroup[root]
			if r := n[pubsub.OfferRefusedPeerBound] + n[pubsub.OfferRefusedIDBound]; r > 0 {
				refused++
				most = max(most, r)
			}
		}
		out = append(out, fmt.Sprintf("        offer outcomes by group: %d of %d groups had an announcement refused, at most %d in one group", refused, len(c.order), most))
		if c.other != [3]int64{} {
			out = append(out, fmt.Sprintf("        offer outcomes, ids outside any group: %s", row(c.other)))
		}
		return out
	}
	for i, root := range c.order {
		out = append(out, fmt.Sprintf("        offer outcomes, group %d (root %x): %s", i+1, root[:min(4, len(root))], row(*c.byGroup[root])))
	}
	if c.other != [3]int64{} {
		out = append(out, fmt.Sprintf("        offer outcomes, ids outside any group: %s", row(c.other)))
	}
	return out
}

// meshGraphSeed is the seed every mesh experiment uses, 7 unless SEGMENT_SEED overrides it.
// One seed per run is a known limitation; the override is what a
// multi-seed sweep varies, so cells with different seeds differ in topology but nothing else.
func meshGraphSeed(t *testing.T) uint64 {
	t.Helper()
	v := os.Getenv("SEGMENT_SEED")
	if v == "" {
		return 7
	}
	k, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("bad SEGMENT_SEED %q: %v", v, err)
	}
	return k
}

// oneWayBetween is the modelled one-way latency between two nodes under the configured latency
// model. Under the uniform model every pair is defaultLatency; under geo it is the pair's own
// value, which is what makes builder-proposer distance a controllable parameter rather than a
// per-seed accident.
func oneWayBetween(t *testing.T, n, i, j int) time.Duration {
	t.Helper()
	if os.Getenv("SEGMENT_LATENCY_MODEL") != "geo" {
		return defaultLatency
	}
	_, _, pair := geoLatencyPair(t, meshGraphSeed(t), n)
	return pair(i, j)
}

// nodeAtDistance picks the node whose modelled one-way latency from `from` is smallest or largest,
// skipping `from` itself. It turns builder-proposer placement into a swept parameter: the first
// sweep saw reveal times swing 59-169 ms within one arm purely because the graph happened to put
// the builder near or far from the proposer.
func nodeAtDistance(t *testing.T, n, from int, farthest bool) int {
	t.Helper()
	best, bestD := -1, time.Duration(0)
	for k := range n {
		if k == from {
			continue
		}
		d := oneWayBetween(t, n, from, k)
		if best < 0 || (farthest && d > bestD) || (!farthest && d < bestD) {
			best, bestD = k, d
		}
	}
	return best
}

// Heterogeneity as a dial: a log-normal uplink population at a fixed mean.
//
// Every bandwidth result in the study so far moves all nodes together -- the uplink sweep sets
// one rate for the whole network -- which cannot distinguish "the network is slow" from "the
// network is uneven", and only the second is something a local mechanism can act on. The three
// class knobs above do not fill the gap either: they give one rate per class, not a
// distribution, so the spread is two or three point masses placed by index.
//
// SEGMENT_UPLINK_SIGMA is the spread of a log-normal uplink about the validator rate, in
// natural-log units. Unset or zero it returns nil and meshLinks behaves exactly as before, so
// the sigma=0 control is the existing home scenario and not a re-implementation of it. The
// downlink scales with the uplink, so a node's asymmetry ratio is what the class knobs gave it
// and the sweep stays one-dimensional.
//
// WHICH MEAN IS HELD FIXED IS THE WHOLE EXPERIMENT, so it is a knob and both are reported.
// SEGMENT_UPLINK_MEAN=arithmetic (the default) holds the sum of capacity fixed. But completion
// time is closer to 1/rate than to rate, so as sigma grows at fixed arithmetic mean the
// harmonic mean falls, and some of the degradation is less effective capacity rather than
// unevenness -- the confound the sweep exists to avoid. SEGMENT_UPLINK_MEAN=harmonic holds the
// harmonic mean fixed instead, which is the sharper control: a protocol that assigns duty by
// capacity should be roughly flat in sigma, while one that assigns equal duty degrades. Read
// the realised means in the cell's link line before comparing anything across sigma.
//
// Deterministic in SEGMENT_SEED, drawn from a stream of its own so it does not perturb the
// graph: every arm at one seed sees the same population, without which a paired comparison
// across arms measures the draw. Across seeds the population varies, which is the point.
func sigmaUplinks(t *testing.T, n, base int) []int {
	t.Helper()
	v := os.Getenv("SEGMENT_UPLINK_SIGMA")
	if v == "" {
		return nil
	}
	sigma, err := strconv.ParseFloat(v, 64)
	if err != nil || sigma < 0 {
		t.Fatalf("bad SEGMENT_UPLINK_SIGMA %q (want a non-negative float)", v)
	}
	if sigma == 0 || n < 2 || base <= 0 {
		return nil
	}
	harmonic := false
	switch m := os.Getenv("SEGMENT_UPLINK_MEAN"); m {
	case "", "arithmetic":
	case "harmonic":
		harmonic = true
	default:
		t.Fatalf("bad SEGMENT_UPLINK_MEAN %q (want arithmetic or harmonic)", m)
	}
	// The clamp keeps the tails inside what a home link can be: an unclamped log-normal at
	// sigma 1.1 draws nodes that never finish, which censors the cell rather than slowing it,
	// and nodes faster than the datacenter class, which is a different experiment.
	spread := 20.0
	if s := os.Getenv("SEGMENT_UPLINK_CLAMP"); s != "" {
		spread, err = strconv.ParseFloat(s, 64)
		if err != nil || spread < 1 {
			t.Fatalf("bad SEGMENT_UPLINK_CLAMP %q (want a float >= 1)", s)
		}
	}
	target := float64(base)
	lo, hi := target/spread, target*spread

	// mu places the requested mean before clamping; the renormalisation below fixes up what the
	// clamp takes away. Clamping without it silently moves the mean, which is exactly the
	// confound this population exists to remove.
	mu := math.Log(target) - sigma*sigma/2
	if harmonic {
		mu = math.Log(target) + sigma*sigma/2
	}
	rng := rand.New(rand.NewSource(int64(meshGraphSeed(t)) ^ sigmaUplinkStream)) // #nosec G404 -- a reproducible population, not a secret.
	rest := n - 1
	up := make([]float64, rest)
	for i := range up {
		up[i] = math.Exp(mu + sigma*rng.NormFloat64())
	}
	mean := func() float64 {
		if harmonic {
			var s float64
			for _, x := range up {
				s += 1 / x
			}
			return float64(len(up)) / s
		}
		var s float64
		for _, x := range up {
			s += x
		}
		return s / float64(len(up))
	}
	clamp := func() {
		for i, x := range up {
			up[i] = math.Min(hi, math.Max(lo, x))
		}
	}
	clamp()
	// Alternating rescale and clamp converges quickly and is stopped either way; a population
	// that cannot reach the target within the clamp is reported rather than silently accepted.
	for pass := 0; pass < 16; pass++ {
		m := mean()
		if math.Abs(m-target)/target < 1e-3 {
			break
		}
		for i := range up {
			up[i] *= target / m
		}
		clamp()
	}

	out := make([]int, n)
	out[0] = base // node 0's own class is meshLinks' business, not the population's.
	for i, x := range up {
		out[i+1] = int(x)
	}
	return out
}

// sigmaUplinkStream separates the population draw from the graph draw, so turning the sweep on
// does not change the topology a seed produces.
const sigmaUplinkStream = 0x5347_4d41

// sigmaClasses splits a drawn population into the classes the horizon reports: slow below half
// the mean, dc above twice it, other between. Index blocks do not exist here -- every node is
// its own class -- so populations() and meshLinks must both read the classes off the same draw,
// which is why this takes the draw rather than re-deriving it.
func sigmaClasses(up []int) (slow, dc []int) {
	if len(up) < 2 {
		return nil, nil
	}
	var sum float64
	for _, x := range up[1:] {
		sum += float64(x)
	}
	mean := sum / float64(len(up)-1)
	for i := 1; i < len(up); i++ {
		switch {
		case float64(up[i]) < mean/2:
			slow = append(slow, i)
		case float64(up[i]) > 2*mean:
			dc = append(dc, i)
		}
	}
	return slow, dc
}

// sigmaNodeClasses is the class split without needing to know the cell's base rate.
//
// The draw is scale-invariant: every uplink is the target mean times a factor of (z, sigma,
// clamp) alone, and the classes are defined relative to the realised mean, so any positive base
// gives the same answer. That is what lets the horizon report read the classes back without
// being handed the link rate the driver passed to meshLinks -- the two would otherwise have to
// be kept in step by hand, and a per-class table that does not describe the cell looks exactly
// like a result.
func sigmaNodeClasses(t *testing.T, n int) (slow, dc []int) {
	t.Helper()
	return sigmaClasses(sigmaUplinks(t, n, classBase))
}

// classBase is the arbitrary positive rate sigmaNodeClasses draws at; high enough that the
// truncation to integer bits per second cannot move a node across a class boundary.
const classBase = 1000 * simlibp2p.OneMbps

// sigmaSweepOn reports whether this cell draws a heterogeneous uplink population. A small sigma
// can leave every node inside the class boundaries, so an empty class split does not mean the
// sweep is off -- which is why this asks the generator rather than the environment.
func sigmaSweepOn(t *testing.T, n int) bool {
	t.Helper()
	return sigmaUplinks(t, n, classBase) != nil
}

// sigmaLinkLine describes the realised population, which is what a cell must be read against:
// the requested sigma is a parameter, the drawn mean and spread are the facts.
func sigmaLinkLine(up []int) string {
	rest := append([]int(nil), up[1:]...)
	sort.Ints(rest)
	var sum, inv float64
	for _, x := range rest {
		sum += float64(x)
		inv += 1 / float64(x)
	}
	mbps := func(bps int) float64 { return float64(bps) / float64(simlibp2p.OneMbps) }
	am := sum / float64(len(rest))
	hm := float64(len(rest)) / inv
	slow, dc := sigmaClasses(up)
	// Nodes sitting on the clamp are a point mass, not a log-normal tail. Past about sigma 1.1
	// they are a tenth of the population and the distribution is no longer the one requested,
	// so the fraction is reported rather than left to be inferred from min == p10.
	pinned := 0
	for _, x := range rest {
		if x == rest[0] || x == rest[len(rest)-1] {
			pinned++
		}
	}
	return fmt.Sprintf("uplink population: %d nodes, arithmetic mean %.1f Mbps, harmonic mean %.1f Mbps; "+
		"min %.1f p10 %.1f p50 %.1f p90 %.1f max %.1f; slow(<mean/2) %d, dc(>2xmean) %d, at the clamp %d",
		len(rest), mbps(int(am)), mbps(int(hm)),
		mbps(rest[0]), mbps(rest[len(rest)/10]), mbps(rest[len(rest)/2]),
		mbps(rest[9*len(rest)/10]), mbps(rest[len(rest)-1]), len(slow), len(dc), pinned)
}

// gossipsimDialsBy is the instant a partitioned cell's dials are done by (gossipsim.DialsBy).
const gossipsimDialsBy = gossipsim.DialsBy
