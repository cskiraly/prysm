package segmentintegrationtest

// Many small messages from many sources at once: attestation-sized messages (a few KB each),
// hundreds to thousands a slot, each from a publisher drawn over the network, all inside a short
// spread, on one topic whose members are every node. It is the workload of post-quantum
// attestations on one subnet, and the cell measures how each arm carries it: the time from each
// message's release to its arrival at a set of aggregators and at every node, the share there by
// the slot's cutoff, the bytes per node (data and control apart, by node class), the copies, the
// losses, the verification CPU, and the limits that refused something.
//
// The arms are the Q6 cell's own (q6CellFromEnv, one arm a cell): "whole" is stock gossipsub
// carrying each message whole, "phase" is SEACAST with each message a group of chunks cut as the
// Q6 cell cuts its message (SEGMENT_FIXED_COUNT or SEGMENT_SIZE_BYTES, SEGMENT_PARITY,
// SEGMENT_RS_CODE, SEGMENT_COMPRESS_FIRST): one uncoded chunk for an attestation
// (SEGMENT_FIXED_COUNT=1), K and parity for an aggregate. Every message of a cell has the same
// frame count and completion count, the arm's (the router options that take a group's frame count
// read it there). A message arrives at a node when the node holds enough of its frames to rebuild
// it, the Q6 cell's completion rule. Every router knob is read from the environment exactly as the
// Q6 cell reads it, so an arm here runs the router options of the same arm there; only the driver
// differs. TestQ6RealisticMesh publishes one message at a time and waits for it; this driver
// releases a slot's messages on their own schedule and reads every arrival.
//
//	SMSG_COUNT=A             messages a slot (required: unset skips the test)
//	SMSG_BYTES=s             each message's payload in bytes, random so compression cannot shrink it
//	                         (2600)
//	SMSG_SLOTS=S             slots a cell (2); each is reported, and the reading takes the last
//	SMSG_SETUP_ONLY=1        stop once the subnets have settled, before the first slot: a measurement
//	                         of setup's memory and time only, with no slot read
//	SMSG_SUB_BATCHES=B       the subnets' subscriptions in B batches of about equal (node, topic) pairs,
//	                         topic by topic in the usual order, with SMSG_SUB_GAP_MS of virtual time
//	                         (1000) and a synctest.Wait after each batch but the last (1: all at once,
//	                         as before). Each subscription is announced to every peer in an RPC of its
//	                         own, so all at once they are millions of small writes in flight together:
//	                         setup's memory high. The meshes then form as before, with
//	                         gossipsim.MeshFormation after the last batch
//	SMSG_SLOT_MS             slot length (12000)
//	SMSG_SPREAD_MS           each message is released at a uniform moment in [0, spread) after its
//	                         slot's start, the attestation time (500)
//	SMSG_DEADLINE_MS         the cutoff, from the slot's start: the shares are read there (3000)
//	SMSG_AGGREGATORS=g|tier:<name>  the counting set: g nodes drawn by the seed (16), or every node
//	                         of one SEGMENT_TIERS tier
//	SMSG_VERIFY_US=c         verification CPU per message: every node runs a topic validator that
//	                         waits for one of its workers and holds it c of virtual time; a node's
//	                         own message is accepted at once, as Prysm's attestation validator does
//	                         (0: no validator, as the Q6 cell)
//	SMSG_VERIFY_WORKERS=w    a node's verification workers (4)
//	SMSG_VALIDATE_QUEUE=q    pubsub's validation queue (1000, Prysm's --pubsub-queue-size default; the
//	                         harness's own is 600). Its front end takes no virtual time, so in a cell
//	                         what bounds the pending validations is pubsub's per-topic throttle, 1,024
//	SMSG_PUBLISHERS=uniform|rotate|<node>|tier:<name>  each message's publisher: drawn uniformly
//	                         over the nodes; message k of T at node k·n/T (the Q6 cell's
//	                         SEGMENT_PUBLISHER=rotate); one fixed node for every message; or drawn
//	                         uniformly over one SEGMENT_TIERS tier
//	SMSG_PAYLOAD=random|q6   each message's payload: random bytes, or the Q6 cell's message k+1 of
//	                         the same length (mainnetLikePayload, seed 11 then 1000+m), so that a
//	                         cell of one message a slot replays a SEGMENT_MESSAGES cell (a known answer);
//	                         the phase arm's groups then carry the Q6 cell's slots as well
//	SMSG_SUBNETS=S           vote subnets, one topic each (1): every slot carries SMSG_COUNT messages
//	                         in each, interleaved (message j of a slot is in subnet j mod S); subnet 0
//	                         is the segment topic, subnet s > 0 its indexed topic. Every node joins
//	                         every subnet's topic and subscribes to those it is a member of; a
//	                         publisher outside a message's subnet publishes through gossipsub's fanout
//	SMSG_MEMBERS=<tier>:<rule>,...  the members of each subnet by SEGMENT_TIERS tier (unset: every
//	                         node in every subnet): all (every node of the tier in every subnet),
//	                         both<k> (the tier's first k nodes in every subnet), each<k> (k nodes of
//	                         the tier in each subnet, disjoint: subnet s takes nodes s*k to s*k+k-1
//	                         of the tier), <k> (each node of the tier in k distinct subnets, drawn
//	                         uniformly by the seed, as a node's column custody is), p<permille>
//	                         (each node of the tier in each subnet on its own, with probability
//	                         permille/1000, drawn by the seed: long-lived subnets). A tier not
//	                         named is in no subnet. Pairs are counted over
//	                         each message's subnet's members
//	SMSG_RELEASE_MS=r        the votes' release from the slot's start, before each one's spread draw
//	                         (0): a vote goes out at r plus its draw, and SMSG_DEADLINE_MS stays
//	                         its cutoff from the slot's start
//	SMSG_BG=<kind>;...       background kinds beside the votes (unset: none), each a name and
//	                         key=value fields: topics=T (1, one global topic; more, T subnets),
//	                         count=C (messages a topic a slot), bytes=B, at=<ms> and cutoff=<ms>
//	                         (from the slot's start), pubs=uniform|tier:<name>|proposer:<tier>
//	                         (each message's publisher drawn over the nodes or the tier; or one
//	                         node of the tier a slot, the same for every kind that names it),
//	                         members=all or SMSG_MEMBERS's rules over the kind's topics (all).
//	                         A kind's message is whole in every arm (one frame, the whole arm's
//	                         encoding) on topics of its own, joined by every node and subscribed
//	                         to by its members; it has no validator. Its pairs are counted over
//	                         its topic's members, by its own cutoff, on lines of its own; every
//	                         other line reads the votes alone
//	SMSG_PHASE_ALL=1         the phase arm forwards every topic by its phase and its pull rules, the
//	                         background kinds' too, as before 4b's piece 4 (unset: the vote topics
//	                         only; a background kind's ids are pushed and asked as stock gossipsub's).
//	                         0: no topic (a control): every topic's ids are pushed and asked
//	                         as stock gossipsub's, the votes' too, under the arm's node-level rules
//	                         (the hose, paced gossip, the heartbeat limits, the HAVE bitmaps and
//	                         their dispatch), so the arm differs from its SEACAST self only in
//	                         phase forwarding and its pull rules
//	SMSG_SEG_KINDS=<kind>,.. SEACAST on those background kinds only (the mirror of the
//	                         phase arm on the votes): with SEGMENT_ARMS=phase, each of their messages
//	                         is a group cut as the phase arm cuts (SEGMENT_FIXED_COUNT,
//	                         SEGMENT_PARITY, SEGMENT_RS_CODE, SEGMENT_COMPRESS_FIRST, with
//	                         SEGMENT_PAYLOAD_BYTES their size), arriving at a node that holds the
//	                         group's K frames, on topics under the vote topics' prefix (the
//	                         structured ids read it) that phase forwarding and its pull rules act
//	                         on; the votes and the other kinds are whole on stock gossipsub.
//	                         "votes" among them (with one background kind or more) puts the votes
//	                         under SEACAST too, each one uncoded chunk (the phase arm's shape at
//	                         SEGMENT_FIXED_COUNT=1), so that one cell has groups of two shapes: the
//	                         projection's need is 1 on the vote topics and the arm's on the others
//	                         (the sharing rules' step 3, arm sb)
//	SMSG_SEG_SHAPES=<kind>:<K>+<P>,..
//	                         a group shape of its own for each named kind of SMSG_SEG_KINDS (not
//	                         votes): K data chunks of ceil(wire bytes / K) and P Reed-Solomon parity
//	                         ones (SEGMENT_RS_CODE; P 0 uncoded), whatever the arm's cut, so that one
//	                         cell carries a 1 MiB payload at 64+64 beside 266,240 B aggregates at
//	                         17+17 (a group shape per kind). A kind it names arrives at
//	                         a node holding K frames, and the projection's need on its topics is K;
//	                         a seg kind it does not name keeps the arm's cut and need
//	SMSG_SEG_IGNORE=decode   the subset rule (ignore=subset) on a staggered kind of SMSG_SEG_KINDS,
//	                         at each node's decode: the node judges the aggregate there (level 3)
//	                         and drops an ignored one's group as seacast-lite.md's drop_group does,
//	                         through pubsub's ExpireMessages at that node (smallstagger_test.go).
//	                         Unset: the rule is not applied to a SEACAST kind
//	SMSG_SEG_IGNORE=hold     rule 3, pq-silver's hold (smallhold_test.go): of the groups of one slot and
//	                         committee each node forwards the first before its decode, displaced only
//	                         by a strict superset of its votes; the others wait for their own decode,
//	                         neither forwarded nor offered, and are then let go unless a group that
//	                         passed has all their votes (the fork's WithGroupHold). The claim is each
//	                         aggregate's vote set as kept at its release; its bytes are
//	                         SMSG_SEG_HEADER's (link)
//	SMSG_SEG_HEADER=<kind>:<link|mesh>
//	                         each message of a kind of SMSG_SEG_KINDS (the one background kind with
//	                         this kind's topics, count, release, cutoff, publishers and members;
//	                         not the votes) has a header, the m-th
//	                         message of this background kind in the same slot, a whole message of
//	                         its own (the aggregate header sent apart from its chunks).
//	                         The kind must match the seg kind's topics, count, release, cutoff,
//	                         publishers and members; its messages take the seg kind's publishers,
//	                         and each is published just before its group's chunks. The fork's
//	                         WithGroupHeaders sends a header on the urgent lane ahead of the first
//	                         chunk to a peer not known to hold it (link: only so; mesh: also
//	                         forwarded to the mesh of its topic at a node's first copy) and holds
//	                         a chunk in the router until its header arrives. Needs structured ids
//	SMSG_EXPIRE=<kind>:<ms>,...  a deadline per kind (unset: none): at ms from a slot's
//	                         start, every node drops that slot's messages of the kind (votes or an
//	                         SMSG_BG kind) through pubsub's ExpireMessages: it no longer accepts,
//	                         delivers, forwards, announces, asks for or answers them, and drops what
//	                         of them is still queued to its peers. Frames already written still
//	                         arrive and are refused. Each expiry logs what it dropped, and each
//	                         slot's end what was refused after it (known answer: no delivery at a
//	                         node after its expiry; the writer's backstop finds nothing)
//	SEGMENT_HOSE_SHARE=fifo|strict|fair|edf
//	                         a sharing rule between SMSG_T0_KINDS's kinds at the whole-message
//	                         window (fork share.go; needs SEGMENT_HOSE_MSG_SLOTS), or under the
//	                         phase arm between SMSG_SEG_KINDS's kinds, votes among them, at the frame
//	                         window (needs SEGMENT_HOSE_FRAME_SLOTS; the rule narrows the frames
//	                         that rarest-first picks among): the kinds in the knob's order (strict:
//	                         the first first), each message's deadline its slot's start plus its
//	                         kind's cutoff (the votes' SMSG_DEADLINE_MS, a background kind's
//	                         cutoff=), a frame's its message's, read by EDF and by every rule's count
//	                         of late pops. Each slot logs the rule's counters by node class. Known
//	                         answers in the driver: FIFO overtakes nothing at the pop or the grant;
//	                         with one kind nothing is contested and no two kinds wait at once
//
// The publisher of a message publishes into its mesh when it is a member of the message's subnet,
// as gossipsub does with flood publish off, and through gossipsub's fanout when it is not. The cell's network, links, latencies and seeds are the Q6 cell's
// (SEGMENT_MESH_SIZES with one size, SEGMENT_UP_MBPS, SEGMENT_DATACENTER_PCT, SEGMENT_SEED, ...),
// or SEGMENT_TIERS's tiers (tiers_test.go), each then reported on its own as the home and
// datacenter classes are without them.
// Node 0 is an ordinary node here: on a network with a 1 Gbps node 0 it is a fast relay like the
// other fast nodes (the Q6 cell keeps it at R as the source).

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/encoder"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/consensus-types/primitives"
	"github.com/OffchainLabs/prysm/v7/testing/gossipsim"
	"github.com/golang/snappy"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// smallConfig is a small-messages cell's workload.
type smallConfig struct {
	pubTier, aggTier                                         string // SMSG_PUBLISHERS=tier:, SMSG_AGGREGATORS=tier:
	members                                                  string // SMSG_MEMBERS
	count, bytes, slots, aggregators, workers, validateQueue int
	subnets                                                  int // SMSG_SUBNETS
	fixedPublisher                                           int // -1: uniform, -2: rotate, -3: a tier
	q6Payloads                                               bool
	spread, slot, deadline, verify, release                  time.Duration
	bg                                                       []smallKindSpec // SMSG_BG
	verifyKinds                                              map[string]bool // SMSG_VERIFY_KINDS: SMSG_BG kinds validated as the votes are
	setupOnly                                                bool            // SMSG_SETUP_ONLY
	subBatches                                               int             // SMSG_SUB_BATCHES
	subGap                                                   time.Duration   // SMSG_SUB_GAP_MS
	expire                                                   []time.Duration // SMSG_EXPIRE: each kind's deadline from its slot's start (0 the votes, c+1 SMSG_BG's kind c; 0 none), nil unset
	segKinds                                                 map[string]bool // SMSG_SEG_KINDS: background kinds cut as the phase arm's groups
	segVotes                                                 bool            // SMSG_SEG_KINDS names votes: each vote one uncoded chunk under SEACAST
	sgKinds                                                  map[string]bool // SMSG_SG_KINDS: background kinds on seacast-go's Waggle binding (smallsg_test.go)
	sgFanIn, sgSendQ                                         int             // SMSG_SG_FANIN, SMSG_SG_SENDQ: their writer's fan-in (1) and go-waggle's queue (0: the binding's)
	sgStripe                                                 int             // SMSG_SG_STRIPE_MBPS: the uplink at which a source stripes, in bits per second (-1: none does)
	order                                                    map[string]bool // SMSG_ORDER: the background kinds whose arrivals each node records (smallorder_test.go)
	orderDump                                                string          // SMSG_ORDER_DUMP: the file those arrivals are appended to each slot, "" none
	hdrKind                                                  string          // SMSG_SEG_HEADER's kind: the seg kind's headers, "" none
	hdrSeg                                                   string          // the seg kind those headers are of
	hdrMode                                                  pubsub.GroupHeaderMode
	// segShapes is SMSG_SEG_SHAPES: a seg kind's own group shape, nil unset.
	segShapes map[string]groupShape
	// segIgnore is SMSG_SEG_IGNORE: "decode" applies ignore=subset at a node's decode on a seg kind,
	// "hold" holds all but one group of a slot and committee until their decode (smallhold_test.go), "" not.
	segIgnore string
	// holdFetch is SMSG_SEG_HOLD_FETCH: the hold's fetch stop, "stop" or "park" ("" off).
	holdFetch string
	// share is SEGMENT_HOSE_SHARE's rule ("" none) over shareKinds, SMSG_T0_KINDS's kinds (or
	// SMSG_SEG_KINDS's under the phase arm) by SMSG_BG index (0 the votes) in their order; slotBase is each node's first slot's start in
	// its own bubble (virtual UnixNano, 0 before it), set by the partition that owns the node.
	share      string
	shareKinds []int
	slotBase   []atomic.Int64
}

// smallKindSpec is one background kind of SMSG_BG.
type smallKindSpec struct {
	name                 string
	topics, count, bytes int
	at, cutoff           time.Duration // from the slot's start
	pubs                 string        // uniform, tier:<name> or proposer:<tier>
	pubTier              string        // the tier pubs names, if any
	proposer             bool          // one node of pubTier a slot, shared by every kind that names it
	members              string        // SMSG_MEMBERS's rules; "" is every node in every topic
	stagger              smallStagger  // stagger=, skip=, ignore= (smallstagger_test.go); positions 0: none
	// slots=<n>[,<n>...]: the slots (from 1) whose messages of this kind are sent; nil is every slot. The
	// others are recorded as skipped, as a covered aggregate is: no pairs, no publisher. Missed slots, for
	// pq-orbit's recovery block.
	slots map[int]bool
}

// smallExpireFromEnv reads SMSG_EXPIRE=<kind>:<ms>[,<kind>:<ms>...], each kind's deadline from its
// slot's start, indexed as smallWorkload.kind (0 the votes, c+1 SMSG_BG's kind c). nil when unset.
func smallExpireFromEnv(t *testing.T, bg []smallKindSpec) []time.Duration {
	t.Helper()
	v := os.Getenv("SMSG_EXPIRE")
	if v == "" {
		return nil
	}
	out := make([]time.Duration, 1+len(bg))
	for _, part := range strings.Split(v, ",") {
		name, num, ok := strings.Cut(part, ":")
		x, err := strconv.Atoi(num)
		if !ok || err != nil || x <= 0 {
			t.Fatalf("bad SMSG_EXPIRE entry %q (want <kind>:<ms>, ms > 0)", part)
		}
		k := -1
		if name == "votes" {
			k = 0
		}
		for c, b := range bg {
			if b.name == name {
				k = c + 1
			}
		}
		if k < 0 {
			t.Fatalf("SMSG_EXPIRE: no kind %q (votes or one of SMSG_BG's)", name)
		}
		if out[k] != 0 {
			t.Fatalf("SMSG_EXPIRE: kind %s twice", name)
		}
		out[k] = time.Duration(x) * time.Millisecond
	}
	return out
}

// smallBGFromEnv reads SMSG_BG: kinds separated by ';', each a name then key=value fields.
func smallBGFromEnv(t *testing.T, slot time.Duration) []smallKindSpec {
	t.Helper()
	var out []smallKindSpec
	seen := map[string]bool{}
	for _, part := range strings.Split(os.Getenv("SMSG_BG"), ";") {
		f := strings.Fields(part)
		if len(f) == 0 {
			continue
		}
		name := f[0]
		ok := name != "votes" && !seen[name] && name[0] >= 'a' && name[0] <= 'z'
		for _, r := range name {
			ok = ok && (r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
		}
		if !ok {
			t.Fatalf("bad SMSG_BG kind name %q: want [a-z][a-z0-9]*, each once, not votes", name)
		}
		seen[name] = true
		kv := map[string]string{}
		for _, x := range f[1:] {
			k, v, ok := strings.Cut(x, "=")
			if _, dup := kv[k]; !ok || dup || v == "" {
				t.Fatalf("bad SMSG_BG field %q of kind %s: want key=value, each key once", x, name)
			}
			kv[k] = v
		}
		num := func(key string, lo int) int {
			v, ok := kv[key]
			if !ok {
				t.Fatalf("SMSG_BG kind %s: %s= is required", name, key)
			}
			delete(kv, key)
			k, err := strconv.Atoi(v)
			if err != nil || k < lo {
				t.Fatalf("SMSG_BG kind %s: bad %s=%q (want a whole number >= %d)", name, key, v, lo)
			}
			return k
		}
		k := smallKindSpec{name: name, topics: num("topics", 1), count: num("count", 1), bytes: num("bytes", 1),
			at: time.Duration(num("at", 0)) * time.Millisecond, cutoff: time.Duration(num("cutoff", 1)) * time.Millisecond}
		k.pubs = kv["pubs"]
		delete(kv, "pubs")
		switch {
		case k.pubs == "uniform":
		case strings.HasPrefix(k.pubs, "tier:") && len(k.pubs) > len("tier:"):
			k.pubTier = k.pubs[len("tier:"):]
		case strings.HasPrefix(k.pubs, "proposer:") && len(k.pubs) > len("proposer:"):
			k.pubTier, k.proposer = k.pubs[len("proposer:"):], true
		default:
			t.Fatalf("SMSG_BG kind %s: bad pubs=%q (want uniform, tier:<name> or proposer:<tier>)", name, k.pubs)
		}
		if m, ok := kv["members"]; ok && m != "all" {
			k.members = m
		}
		delete(kv, "members")
		if v, ok := kv["slots"]; ok {
			k.slots = map[int]bool{}
			for _, x := range strings.Split(v, ",") {
				n, err := strconv.Atoi(x)
				if err != nil || n < 1 || k.slots[n] {
					t.Fatalf("SMSG_BG kind %s: bad slots=%q (want slot numbers from 1, comma-separated, each once)", name, v)
				}
				k.slots[n] = true
			}
			delete(kv, "slots")
		}
		k.stagger = smallStaggerFromFields(t, name, kv)
		for key := range kv {
			t.Fatalf("SMSG_BG kind %s: unknown field %s", name, key)
		}
		if k.cutoff <= k.at || k.cutoff > slot {
			t.Fatalf("SMSG_BG kind %s: at %v and cutoff %v: the cutoff must come after the release, within a slot of %v", name, k.at, k.cutoff, slot)
		}
		k.stagger.check(t, k)
		out = append(out, k)
	}
	return out
}

func smallConfigFromEnv(t *testing.T) smallConfig {
	t.Helper()
	num := func(name string, def, lo int) int {
		v := os.Getenv(name)
		if v == "" {
			return def
		}
		k, err := strconv.Atoi(v)
		if err != nil || k < lo {
			t.Fatalf("bad %s %q (want a whole number >= %d)", name, v, lo)
		}
		return k
	}
	ms := func(name string, def, lo int) time.Duration {
		return time.Duration(num(name, def, lo)) * time.Millisecond
	}
	// CutPrefix gives the whole value back when the prefix is absent: aggTier is a tier's name only if
	// aggByTier.
	aggTier, aggByTier := strings.CutPrefix(os.Getenv("SMSG_AGGREGATORS"), "tier:")
	aggregators := 0 // the tier's size, set once the tiers are read
	if !aggByTier {
		aggTier = ""
		aggregators = num("SMSG_AGGREGATORS", 16, 1)
	} else if aggTier == "" {
		t.Fatal("SMSG_AGGREGATORS=tier: names no tier")
	}
	c := smallConfig{
		aggTier:        aggTier,
		count:          num("SMSG_COUNT", 0, 1),
		subnets:        num("SMSG_SUBNETS", 1, 1),
		members:        os.Getenv("SMSG_MEMBERS"),
		bytes:          num("SMSG_BYTES", 2600, 1),
		slots:          num("SMSG_SLOTS", 2, 1),
		aggregators:    aggregators,
		workers:        num("SMSG_VERIFY_WORKERS", 4, 1),
		validateQueue:  num("SMSG_VALIDATE_QUEUE", 1000, 1),
		slot:           ms("SMSG_SLOT_MS", 12000, 1),
		spread:         ms("SMSG_SPREAD_MS", 500, 0),
		deadline:       ms("SMSG_DEADLINE_MS", 3000, 1),
		verify:         time.Duration(num("SMSG_VERIFY_US", 0, 0)) * time.Microsecond,
		release:        ms("SMSG_RELEASE_MS", 0, 0),
		fixedPublisher: -1,
		subBatches:     num("SMSG_SUB_BATCHES", 1, 1),
		subGap:         ms("SMSG_SUB_GAP_MS", 1000, 1),
	}
	switch v := os.Getenv("SMSG_SETUP_ONLY"); v {
	case "":
	case "1":
		c.setupOnly = true
	default:
		t.Fatalf("bad SMSG_SETUP_ONLY %q (want 1 or unset)", v)
	}
	c.bg = smallBGFromEnv(t, c.slot)
	for _, k := range c.bg {
		for sl := range k.slots {
			if sl > c.slots {
				// A slot beyond the run would silence the kind with no error.
				t.Fatalf("SMSG_BG kind %s: slots= names slot %d of a run of SMSG_SLOTS=%d", k.name, sl, c.slots)
			}
		}
	}
	if v := os.Getenv("SMSG_VERIFY_KINDS"); v != "" {
		// SMSG_VERIFY_KINDS=<kind>[,<kind>...]: SMSG_BG kinds whose messages go through each node's validation,
		// SMSG_VERIFY_US on its SMSG_VERIFY_WORKERS as a vote's, before delivery and forwarding (pq-orbit's
		// payload-timeliness votes, each one XMSS signature).
		c.verifyKinds = map[string]bool{}
		for _, name := range strings.Split(v, ",") {
			ok := !c.verifyKinds[name]
			found := false
			for _, b := range c.bg {
				found = found || b.name == name
			}
			if !ok || !found {
				t.Fatalf("bad SMSG_VERIFY_KINDS %q: %q is not one of SMSG_BG's kinds, or named twice", v, name)
			}
			c.verifyKinds[name] = true
		}
		if num("SMSG_VERIFY_US", 0, 0) == 0 {
			t.Fatal("SMSG_VERIFY_KINDS needs SMSG_VERIFY_US")
		}
	}
	c.expire = smallExpireFromEnv(t, c.bg)
	switch v := os.Getenv("SMSG_PUBLISHERS"); v {
	case "", "uniform":
	case "rotate":
		c.fixedPublisher = -2
	default:
		if name, ok := strings.CutPrefix(v, "tier:"); ok && name != "" {
			c.fixedPublisher, c.pubTier = -3, name
			break
		}
		k, err := strconv.Atoi(v)
		if err != nil || k < 0 {
			t.Fatalf("bad SMSG_PUBLISHERS %q (want uniform, rotate, a node index or tier:<name>)", v)
		}
		c.fixedPublisher = k
	}
	switch v := os.Getenv("SMSG_PAYLOAD"); v {
	case "", "random":
	case "q6":
		c.q6Payloads = true
	default:
		t.Fatalf("bad SMSG_PAYLOAD %q (want random or q6)", v)
	}
	if c.release+c.spread >= c.deadline || c.deadline > c.slot {
		t.Fatalf("SMSG_RELEASE_MS %v plus SMSG_SPREAD_MS %v must be below SMSG_DEADLINE_MS %v, and the deadline within a slot of %v", c.release, c.spread, c.deadline, c.slot)
	}
	return c
}

func TestSmallMessages(t *testing.T) {
	if os.Getenv("SMSG_COUNT") == "" {
		t.Skip("SMSG_COUNT unset: the small-messages cells run only when asked (plans/small-messages.md)")
	}
	params.SetupTestConfigCleanup(t)
	startMemProf(t) // SEGMENT_MEMPROF (memprof_test.go): outside the bubble, before it starts
	memKnobs(t)     // SEGMENT_INTERN, SEGMENT_STREAMED_READ (memprof_test.go)
	cfg := smallConfigFromEnv(t)
	sizes := strings.Split(os.Getenv("SEGMENT_MESH_SIZES"), ",")
	n, err := strconv.Atoi(strings.TrimSpace(sizes[0]))
	if len(sizes) != 1 || err != nil || n < 2 {
		t.Fatalf("SEGMENT_MESH_SIZES must be one network size, got %q", os.Getenv("SEGMENT_MESH_SIZES"))
	}
	tiers := tiersFromEnv(t, n)
	named := []string{cfg.pubTier, cfg.aggTier}
	for _, k := range cfg.bg {
		named = append(named, k.pubTier)
	}
	for _, name := range named {
		if name == "" {
			continue
		}
		if _, _, ok := tierRange(tiers, name); !ok {
			t.Fatalf("tier %q of SMSG_PUBLISHERS, SMSG_AGGREGATORS or SMSG_BG's pubs is not in SEGMENT_TIERS %q", name, os.Getenv("SEGMENT_TIERS"))
		}
	}
	if cfg.aggTier != "" {
		lo, hi, _ := tierRange(tiers, cfg.aggTier)
		cfg.aggregators = hi - lo
	}
	if cfg.aggregators > n || cfg.fixedPublisher >= n {
		t.Fatalf("SMSG_AGGREGATORS %d or SMSG_PUBLISHERS %d does not fit %d nodes", cfg.aggregators, cfg.fixedPublisher, n)
	}
	if tiers != nil {
		t.Logf("%s", tiersLine(tiers))
	}
	if os.Getenv("SEGMENT_CONTROL_COALESCE") != "" {
		t.Logf("control coalescing (SEGMENT_CONTROL_COALESCE): on every node, a control-only RPC is folded into the RPC already queued for its peer")
	}
	rate := envMbps("SEGMENT_UP_MBPS", defaultRate)
	cell := q6CellFromEnv(t)
	if len(cell.arms) != 1 || (cell.arms[0] != "whole" && cell.arms[0] != "phase") {
		t.Fatalf("SEGMENT_ARMS must be one arm, whole or phase, got %v", cell.arms)
	}
	v := cell.variant(t, cell.arms[0], rate, defaultLatency, n)
	v.fastNode0 = true
	// SEACAST on the vote topics only (4b's piece 4): phase forwarding and its per-message pull rules
	// act on the vote topics, which share segmentTopic()'s prefix, and a background kind's topic is
	// stock gossipsub's. The node-level mechanisms (the hose, paced gossip, the heartbeat limits and
	// the HAVE dispatch's order) stay node-wide.
	switch os.Getenv("SMSG_PHASE_ALL") {
	case "":
		vote := segmentTopic()
		v.phaseMatch = func(topic string) bool { return strings.HasPrefix(topic, vote) }
	case "1":
	case "0":
		if cell.arms[0] != "phase" {
			t.Fatal("SMSG_PHASE_ALL=0 is the phase arm's knob")
		}
		v.phaseMatch = func(string) bool { return false }
	default:
		t.Fatalf("bad SMSG_PHASE_ALL %q (want 1, 0 or unset)", os.Getenv("SMSG_PHASE_ALL"))
	}
	// SMSG_T0_KINDS=<kind>[,<kind>...]: tier 0+ on those background kinds' topics only (4b's third
	// arm; t0push's tier 0+ was defined for the whole payload, a large message). The
	// whole arm's phase forwarding and its pull rules (WithPhaseScopedPull), the whole-message
	// window (HoseConfig.MessageTopics) and paced gossip (WithPacedGossipTopics) act on those
	// topics; the votes and the other kinds run stock gossipsub. The heartbeat limits stay
	// node-wide. "votes" among the kinds puts the vote topics under tier 0+ too (t0b: both kinds of
	// traffic, the sharing rules' arm).
	if names := os.Getenv("SMSG_T0_KINDS"); names != "" {
		if cell.arms[0] != "whole" || v.wholePhaseR < 0 || os.Getenv("SMSG_PHASE_ALL") != "" {
			t.Fatal("SMSG_T0_KINDS needs SEGMENT_ARMS=whole and SEGMENT_WHOLE_PHASE_R, without SMSG_PHASE_ALL")
		}
		v.phaseMatch = smallT0Match(t, cfg, names)
		v.wholeScoped = true
	}
	// SMSG_T0_R=<kind>:<r>,... and SMSG_T0_ASK=<kind>:<ms>,... (the new tier 0+ with values per
	// topic, arm t0p): a push degree and an ask wait for each named kind of SMSG_T0_KINDS, each kind
	// at most once. A topic of a kind left out keeps SEGMENT_WHOLE_PHASE_R and
	// SEGMENT_IWANT_DISCIPLINE_MS. SMSG_T0_ASK needs the discipline (SEGMENT_IWANT_DISCIPLINE_MS).
	if r, ask := os.Getenv("SMSG_T0_R"), os.Getenv("SMSG_T0_ASK"); r != "" || ask != "" {
		names := os.Getenv("SMSG_T0_KINDS")
		if names == "" {
			t.Fatal("SMSG_T0_R and SMSG_T0_ASK need SMSG_T0_KINDS")
		}
		if r != "" {
			v.t0Degree = smallT0Values(t, cfg, names, "SMSG_T0_R", r, 0)
		}
		if ask != "" {
			if os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS") == "" {
				t.Fatal("SMSG_T0_ASK needs SEGMENT_IWANT_DISCIPLINE_MS")
			}
			ms := smallT0Values(t, cfg, names, "SMSG_T0_ASK", ask, 1)
			v.t0Wait = func(topic string) (time.Duration, bool) {
				w, ok := ms(topic)
				return time.Duration(w) * time.Millisecond, ok
			}
		}
	}
	// SMSG_SEG_KINDS=<kind>[,<kind>...]: SEACAST on those background kinds' topics only, each of
	// their messages a group (SEACAST on the aggregates' topic, the mirror of 4b's sc
	// arms, which run it on the vote topics only). Phase forwarding and its per-message pull rules
	// act on those topics; the votes and the other kinds run stock gossipsub. With votes among
	// them (and at least one background kind), the votes are SEACAST's too, each one uncoded chunk
	// (smallSegVoteMatch). The node-level mechanisms (the hose, paced gossip, the heartbeat limits
	// and the HAVE dispatch's order) stay node-wide, as they do in the sc arms.
	if names := os.Getenv("SMSG_SEG_KINDS"); names != "" {
		if cell.arms[0] != "phase" || os.Getenv("SMSG_PHASE_ALL") != "" || os.Getenv("SMSG_T0_KINDS") != "" {
			t.Fatal("SMSG_SEG_KINDS needs SEGMENT_ARMS=phase, without SMSG_PHASE_ALL and SMSG_T0_KINDS")
		}
		var bg []string
		for _, name := range strings.Split(names, ",") {
			if name != "votes" {
				bg = append(bg, name)
				continue
			}
			if cfg.segVotes {
				t.Fatal("SMSG_SEG_KINDS names votes twice")
			}
			cfg.segVotes = true
		}
		// The votes alone: the phase arm without SMSG_SEG_KINDS cuts each vote with the arm's
		// shape, so they keep this arm's one uncoded chunk only here. That is the votes' path
		// when SMSG_SG_KINDS takes the background kinds that would otherwise be SEACAST's.
		if len(bg) == 0 && os.Getenv("SMSG_SG_KINDS") == "" {
			t.Fatal("SMSG_SEG_KINDS=votes alone is the phase arm without it")
		}
		match := func(string) bool { return false }
		if len(bg) > 0 {
			match = smallKindMatch(t, cfg, strings.Join(bg, ","), "SMSG_SEG_KINDS")
		}
		cfg.segKinds = map[string]bool{}
		for _, name := range bg {
			cfg.segKinds[name] = true
		}
		v.phaseMatch = match
		if cfg.segVotes {
			v.phaseMatch = smallSegVoteMatch(match)
		}
	}
	// SMSG_SG_KINDS=<kind>[,<kind>...]: those background kinds on seacast-go's Waggle binding, each a type of its own
	// (smallsg_test.go); the votes and the other kinds keep their paths.
	smallSGKindsFromEnv(t, &cfg, cell.arms[0])
	// SMSG_ORDER=<kind>[,<kind>...]: each node's arrivals of those kinds' frames or chunks, and their line each slot
	// (smallorder_test.go).
	cfg.order, cfg.orderDump = smallOrderFromEnv(t, cfg)
	// SMSG_SEG_R=<kind>:<r>,...: a push degree for each named kind of SMSG_SEG_KINDS ("votes" the
	// vote subnets), each kind at most once, r at least 0, in place of the node's own
	// (SEGMENT_A_PHASE_R, or SEGMENT_A_PHASE_R_FAST at a fast relay) on that kind's topics; a kind
	// left out keeps the node's. 0 is pull-only on those topics: a relay announces each frame it
	// holds and pushes it to no one unasked (WithPhaseForwarding's degree 0, per topic through
	// WithPhaseTopicDegree). The publisher's own first send keeps SEGMENT_A_PHASE_R_SOURCE and the
	// striped source, which the router applies ahead of a topic's degree. votes:0 is the pull-only
	// vote arm of 2026-12-01: every subscribed node, aggregators included, runs it.
	if spec := os.Getenv("SMSG_SEG_R"); spec != "" {
		if len(cfg.segKinds) == 0 && !cfg.segVotes {
			t.Fatal("SMSG_SEG_R needs SMSG_SEG_KINDS")
		}
		v.t0Degree = smallSegValues(t, cfg, "SMSG_SEG_R", spec, 0)
	}
	// SMSG_SEG_ASK=<kind>:<ms>,...: an ask wait for each named kind of SMSG_SEG_KINDS ("votes" the
	// vote subnets), each kind at most once, ms at least 1, in place of SEGMENT_IWANT_DISCIPLINE_MS
	// on that kind's topics (WithIWantTopicWindow: how long an id asked of one announcer waits
	// before it may be asked of the next); a kind left out keeps the node's wait. SEACAST's promise
	// (SEGMENT_IHAVE_PARK_PROMISE_MS) and the last resort's backoff keep their own values. The
	// router looks the wait up when an IHAVE names an id it may ask for (noteIWantTopic), and
	// v.segAsk counts those lookups by kind for smallSlotReport. One of the arms runs it
	// at 100 ms on the votes and the aggregates.
	if spec := os.Getenv("SMSG_SEG_ASK"); spec != "" {
		if len(cfg.segKinds) == 0 && !cfg.segVotes {
			t.Fatal("SMSG_SEG_ASK needs SMSG_SEG_KINDS")
		}
		if os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS") == "" {
			t.Fatal("SMSG_SEG_ASK needs SEGMENT_IWANT_DISCIPLINE_MS")
		}
		if v.t0Wait != nil {
			t.Fatal("SMSG_SEG_ASK and SMSG_T0_ASK both set an ask wait")
		}
		c := &smallSegAskCount{entries: smallSegEntries(t, cfg, "SMSG_SEG_ASK", spec, 1)}
		c.own = make([]atomic.Int64, len(c.entries))
		v.segAsk = c
		v.t0Wait = func(topic string) (time.Duration, bool) {
			i, ms, ok := c.lookup(topic)
			if !ok {
				c.node.Add(1)
				return 0, false
			}
			c.own[i].Add(1)
			return time.Duration(ms) * time.Millisecond, true
		}
	}
	if spec := os.Getenv("SMSG_SEG_SHAPES"); spec != "" {
		cfg.segShapes = smallSegShapesFromEnv(t, cfg, spec)
	}
	smallSGShapes(t, cfg)
	if mode := os.Getenv("SMSG_SEG_IGNORE"); mode != "" {
		if mode != "decode" && mode != "hold" {
			t.Fatalf("bad SMSG_SEG_IGNORE %q (want decode or hold)", mode)
		}
		ok := false
		for _, b := range cfg.bg {
			ok = ok || (cfg.segKinds[b.name] && b.stagger.subset)
		}
		if !ok {
			t.Fatal("SMSG_SEG_IGNORE needs a kind of SMSG_SEG_KINDS with ignore=subset")
		}
		cfg.segIgnore = mode
	}
	if mode := os.Getenv("SMSG_SEG_HOLD_FETCH"); mode != "" {
		if mode != "stop" && mode != "park" {
			t.Fatalf("bad SMSG_SEG_HOLD_FETCH %q (want stop or park)", mode)
		}
		if cfg.segIgnore != "hold" {
			t.Fatal("SMSG_SEG_HOLD_FETCH needs SMSG_SEG_IGNORE=hold")
		}
		cfg.holdFetch = mode
	}
	if spec := os.Getenv("SMSG_SEG_HEADER"); spec != "" {
		cfg.hdrKind, cfg.hdrMode, cfg.hdrSeg = smallHeaderFromEnv(t, cfg, spec)
		for _, k := range cfg.bg {
			if k.slots != nil {
				// A skipped group would leave its header uncounted, and the tally would fail: refused until
				// both are skipped together.
				t.Fatalf("SMSG_SEG_HEADER and slots= (kind %s) together: a skipped group's header is not skipped with it", k.name)
			}
		}
	}
	smallRefuse(t, v)
	p := diffusionParams{n: n, rate: rate, latency: defaultLatency, deadline: cfg.deadline, seed: meshGraphSeed(t)}
	w := buildSmallWorkload(t, cfg, v, cell.segment, cell.segmentOne, cell.segmentShaped, tiers, n, p.seed)
	t.Logf("%s", smallPairLine(t, &w, n, smallPairNet(t, cfg, n, p.latency, meshLinks(t, n, p.rate))))
	// The hose window counts frames: the cell sized it on its own message 1, a compressible
	// stand-in of the same length, so it is sized again on this workload's group frames, the
	// votes', or under SMSG_SEG_KINDS those kinds' (a whole message's frame carries no group index,
	// and the window does not count it).
	frame := w.voteWire / w.voteFrames
	if w.segFrames > 0 {
		frame = w.segWire / w.segFrames
	}
	if cfg.segVotes {
		// Both kinds' frames share the window: their mean (SEGMENT_HOSE_BYTES sizes it in bytes
		// and reads no frame size).
		frame = (w.voteWire + w.segWire) / (w.voteFrames + w.segFrames)
	}
	// SEGMENT_HOSE_MSG_SLOTS=uplink under SMSG_T0_KINDS: the window counts those kinds' whole
	// messages, so it is sized on their mean wire bytes (card 14 with the message as the frame).
	if cell.hose != nil && cell.hose.msgUplink && v.wholeScoped {
		names := strings.Split(os.Getenv("SMSG_T0_KINDS"), ",")
		wire, msgs := 0, 0
		if slices.Contains(names, "votes") {
			wire, msgs = w.voteWire, w.voteFrames // whole: a vote is one frame
		}
		for _, kd := range w.kinds[1:] {
			if slices.Contains(names, kd.spec.name) {
				wire, msgs = wire+kd.wire, msgs+kd.msgs
			}
		}
		if msgs == 0 {
			t.Fatal("SEGMENT_HOSE_MSG_SLOTS=uplink: SMSG_T0_KINDS's kinds have no whole messages")
		}
		frame = wire / msgs
	}
	v.hose = cell.hose.sized(t, meshLinks(t, n, rate), frame)
	if v.wholeScoped && v.hose != nil {
		v.hose.cfg.MessageTopics = v.phaseMatch
	}
	if name := os.Getenv("SEGMENT_HOSE_SHARE"); name != "" {
		smallShare(t, &cfg, v, &w, n, name)
	}
	runSmall(t, cfg, v, p, w)
}

// smallT0Match is SMSG_T0_KINDS's matcher: SMSG_BG's kinds as smallKindMatch reads them, and
// "votes" the vote topics (segmentTopic()'s prefix, which no whole background kind's topic has).
func smallT0Match(t *testing.T, cfg smallConfig, names string) func(string) bool {
	t.Helper()
	var bg []string
	votes := false
	for _, name := range strings.Split(names, ",") {
		if name != "votes" {
			bg = append(bg, name)
			continue
		}
		if votes {
			t.Fatal("SMSG_T0_KINDS names votes twice")
		}
		votes = true
	}
	var match func(string) bool
	if len(bg) > 0 {
		match = smallKindMatch(t, cfg, strings.Join(bg, ","), "SMSG_T0_KINDS")
	}
	vote := segmentTopic()
	return func(topic string) bool {
		return (votes && strings.HasPrefix(topic, vote)) || (match != nil && match(topic))
	}
}

// smallT0Values reads knob's value, <kind>:<n>,..., over the kinds of SMSG_T0_KINDS (names):
// each kind named at most once, each n a whole number of at least min. It returns a function
// from a topic to its kind's n, false for a topic of no named kind.
func smallT0Values(t *testing.T, cfg smallConfig, names, knob, spec string, min int) func(string) (int, bool) {
	t.Helper()
	kinds := strings.Split(names, ",")
	type entry struct {
		match func(string) bool
		n     int
	}
	var entries []entry
	var seen []string
	for _, item := range strings.Split(spec, ",") {
		name, num, ok := strings.Cut(item, ":")
		n, err := strconv.Atoi(num)
		if !ok || err != nil || n < min || !slices.Contains(kinds, name) || slices.Contains(seen, name) {
			t.Fatalf("bad %s %q: want <kind>:<n>,... over SMSG_T0_KINDS's kinds (%s), each once, n at least %d", knob, spec, names, min)
		}
		seen = append(seen, name)
		entries = append(entries, entry{smallT0Match(t, cfg, name), n})
	}
	return func(topic string) (int, bool) {
		for _, e := range entries {
			if e.match(topic) {
				return e.n, true
			}
		}
		return 0, false
	}
}

// smallSegEntry is one <kind>:<n> of SMSG_SEG_R or SMSG_SEG_ASK: the kind, which of its topics
// it covers, and its value.
type smallSegEntry struct {
	name  string
	match func(string) bool
	n     int
}

// smallSegEntries reads knob's <kind>:<n>,... (SMSG_SEG_R, SMSG_SEG_ASK) over SMSG_SEG_KINDS's
// kinds (cfg.segKinds, and "votes" when the votes are among them): each kind named at most once,
// each n a whole number of at least min. The votes' topics are the vote subnets, as
// smallSegVoteMatch tells them from the background kinds' segment topics.
func smallSegEntries(t *testing.T, cfg smallConfig, knob, spec string, min int) []smallSegEntry {
	t.Helper()
	var entries []smallSegEntry
	var seen []string
	for _, item := range strings.Split(spec, ",") {
		name, num, ok := strings.Cut(item, ":")
		n, err := strconv.Atoi(num)
		known := cfg.segKinds[name] || (name == "votes" && cfg.segVotes)
		if !ok || err != nil || n < min || !known || slices.Contains(seen, name) {
			t.Fatalf("bad %s %q: want <kind>:<n>,... over SMSG_SEG_KINDS's kinds (%s), each once, n at least %d",
				knob, spec, os.Getenv("SMSG_SEG_KINDS"), min)
		}
		seen = append(seen, name)
		match := smallSegVoteMatch(func(string) bool { return false })
		if name != "votes" {
			match = smallKindMatch(t, cfg, name, knob)
		}
		entries = append(entries, smallSegEntry{name, match, n})
	}
	return entries
}

// smallSegValues is smallSegEntries as a function from a topic to its kind's n, false for a
// topic of no named kind.
func smallSegValues(t *testing.T, cfg smallConfig, knob, spec string, min int) func(string) (int, bool) {
	t.Helper()
	entries := smallSegEntries(t, cfg, knob, spec, min)
	return func(topic string) (int, bool) {
		for _, e := range entries {
			if e.match(topic) {
				return e.n, true
			}
		}
		return 0, false
	}
}

// smallSegAskCount holds SMSG_SEG_ASK's kinds and counts the router's lookups of a topic's ask
// wait, one each time an IHAVE names an id that a node may ask for on a scoped topic: own[i] on
// entries[i]'s topics, which take its wait, and node on the other scoped topics, which keep
// SEGMENT_IWANT_DISCIPLINE_MS. Every node's router goroutine adds to them; smallSlotReport logs
// and resets them.
type smallSegAskCount struct {
	entries []smallSegEntry
	own     []atomic.Int64
	node    atomic.Int64
}

// lookup is topic's entry and wait, without counting; false for a topic of no named kind.
func (c *smallSegAskCount) lookup(topic string) (int, int, bool) {
	for i, e := range c.entries {
		if e.match(topic) {
			return i, e.n, true
		}
	}
	return 0, 0, false
}

// smallKindTopics is the topics of the workload's kind name (the votes' subnets for "votes").
func smallKindTopics(w *smallWorkload, name string) []string {
	var out []string
	for c, k := range w.kinds {
		if k.spec.name != name {
			continue
		}
		for s := range k.spec.topics {
			out = append(out, w.kindTopic(c, s))
		}
	}
	return out
}

// smallQuickKey identifies a workload message by its length and its first and last 32 bytes: a
// lookup a node can afford at every push to every peer, where a digest of a 266 kB aggregate is
// not. smallShare refuses a workload in which two messages share one.
type smallQuickKey struct {
	n          int
	head, tail [32]byte
}

func smallQuickKeyOf(b []byte) smallQuickKey {
	k := smallQuickKey{n: len(b)}
	copy(k.head[:], b)
	if len(b) > 32 {
		copy(k.tail[:], b[len(b)-32:])
	}
	return k
}

// smallShare sets SEGMENT_HOSE_SHARE's rule on every node's window (fork share.go): the kinds of
// SMSG_T0_KINDS (the whole-message window) or of SMSG_SEG_KINDS (the frame window, under the phase
// arm with votes as SEACAST's) in their order (kind 0 first under strict), and each message's
// deadline its slot's start, in the node's own bubble, plus its kind's cutoff; a frame's is its
// message's. Every rule reads the deadlines, so that each counts its late pops.
func smallShare(t *testing.T, cfg *smallConfig, v *q6Variant, w *smallWorkload, n int, name string) {
	t.Helper()
	policy, err := pubsub.ParseSharePolicy(name)
	if err != nil {
		t.Fatal(err)
	}
	// The kinds: tier 0+'s on the whole-message window, or under the phase arm SMSG_SEG_KINDS's on
	// the frame window (HAVE dispatch, the frames acknowledged by HAVE bitmaps).
	knob, frames := "SMSG_T0_KINDS", false
	switch {
	case v.wholeScoped && v.hose != nil && v.hose.cfg.MessageSlots:
	case cfg.segVotes && v.hose != nil && v.hose.cfg.FrameSlots:
		knob, frames = "SMSG_SEG_KINDS", true
	default:
		t.Fatal("SEGMENT_HOSE_SHARE needs SMSG_T0_KINDS and the whole-message window (SEGMENT_HOSE_MSG_SLOTS), or SMSG_SEG_KINDS with votes and the frame window (SEGMENT_HOSE_FRAME_SLOTS)")
	}
	names := strings.Split(os.Getenv(knob), ",")
	// SMSG_SHARE_CLASSES=<kind>,.../<kind>,...: the rule shares between these classes instead of
	// between the knob's kinds one by one, in their order (class 0 first under strict), first come
	// first served within a class. Every kind of the knob is in exactly one class. Unset: each kind
	// its own class, in the knob's order. EDF reads each message's own deadline either way.
	class := make([]int, len(names))
	var groups [][]string
	if cs := os.Getenv("SMSG_SHARE_CLASSES"); cs != "" {
		seen := map[string]int{}
		for g, part := range strings.Split(cs, "/") {
			ks := strings.Split(part, ",")
			for _, kn := range ks {
				if _, dup := seen[kn]; dup || kn == "" {
					t.Fatalf("bad SMSG_SHARE_CLASSES %q: kind %q empty or named twice", cs, kn)
				}
				seen[kn] = g
			}
			groups = append(groups, ks)
		}
		for j, kn := range names {
			g, ok := seen[kn]
			if !ok {
				t.Fatalf("SMSG_SHARE_CLASSES %q leaves out %s's kind %s", cs, knob, kn)
			}
			class[j] = g
			delete(seen, kn)
		}
		for kn := range seen {
			t.Fatalf("SMSG_SHARE_CLASSES %q names %s, which is not a kind of %s", cs, kn, knob)
		}
	} else {
		for j, kn := range names {
			class[j] = j
			groups = append(groups, []string{kn})
		}
	}
	topicShare := map[string]int{}
	first := make([]int, len(groups))
	for g := range first {
		first[g] = -1
	}
	for j, kn := range names {
		c := slices.IndexFunc(w.kinds, func(kd smallKind) bool { return kd.spec.name == kn })
		if c < 0 {
			t.Fatalf("SEGMENT_HOSE_SHARE: %s's %q is no kind of the workload", knob, kn)
		}
		// A whole message below gossipsub's IDONTWANT threshold is never acknowledged, so its credit
		// would come back only at the window's timeout. (A frame's acknowledgement is a HAVE.)
		if !frames && w.kinds[c].spec.bytes < pubsub.GossipSubIDontWantMessageThreshold {
			t.Fatalf("SEGMENT_HOSE_SHARE: kind %s's %d B messages are below the IDONTWANT threshold %d B: no acknowledgement frees their credit",
				kn, w.kinds[c].spec.bytes, pubsub.GossipSubIDontWantMessageThreshold)
		}
		if first[class[j]] < 0 {
			first[class[j]] = c
		}
		for s := range w.kinds[c].spec.topics {
			topicShare[w.kindTopic(c, s)] = class[j]
		}
	}
	nclass := len(groups)
	cfg.shareKinds = first // a class's first kind in the knob stands for it in the report's count
	quick := map[smallQuickKey]int32{}
	for k, frames := range w.msgs {
		for _, f := range frames {
			q := smallQuickKeyOf(f)
			if j, dup := quick[q]; dup {
				t.Fatalf("SEGMENT_HOSE_SHARE: messages %d and %d have the same length and ends", j, k)
			}
			quick[q] = int32(k) // lint:ignore uintcast -- k is below the cell's message count.
		}
	}
	cfg.share = policy.String()
	cfg.slotBase = make([]atomic.Int64, n)
	base, perSlot, kindOf, kinds, slot := cfg.slotBase, w.perSlot, w.kind, w.kinds, cfg.slot
	v.hose.share = func(i int) *pubsub.ShareRule {
		return &pubsub.ShareRule{Policy: policy, Kinds: nclass,
			Kind: func(topic string) int {
				if j, ok := topicShare[topic]; ok {
					return j
				}
				return nclass - 1 // not reached: the window scopes the knob's topics only (under HAVE dispatch, the indexed frames: the votes' and SMSG_SEG_KINDS's)
			},
			Deadline: func(m *pubsubpb.Message) (time.Time, bool) {
				b := base[i].Load()
				k, ok := quick[smallQuickKeyOf(m.GetData())]
				if b == 0 || !ok {
					return time.Time{}, false
				}
				s := int(k) / perSlot
				return time.Unix(0, b).Add(time.Duration(s)*slot + kinds[kindOf[k]].spec.cutoff), true
			}}
	}
	parts := make([]string, nclass)
	for g, ks := range groups {
		cuts := make([]string, len(ks))
		for x, kn := range ks {
			c := slices.IndexFunc(w.kinds, func(kd smallKind) bool { return kd.spec.name == kn })
			cuts[x] = w.kinds[c].spec.cutoff.String()
		}
		if len(ks) == 1 {
			parts[g] = fmt.Sprintf("%d %s (cutoff %s)", g, ks[0], cuts[0])
		} else {
			parts[g] = fmt.Sprintf("%d {%s} (cutoffs %s)", g, strings.Join(ks, ", "), strings.Join(cuts, ", "))
		}
	}
	t.Logf("      hose sharing rule %s between %s; a message's deadline is its slot's start plus its kind's cutoff", cfg.share, strings.Join(parts, ", "))
}

// smallSegVoteMatch is SMSG_SEG_KINDS's matcher with votes among its kinds: the vote topics, which
// share the seg kinds' prefix but carry no /smsg_ name, and match's.
func smallSegVoteMatch(match func(topic string) bool) func(topic string) bool {
	vote := segmentTopic()
	return func(topic string) bool {
		return (strings.HasPrefix(topic, vote) && !strings.Contains(topic, "/smsg_")) || match(topic)
	}
}

// smallSegShapesFromEnv reads SMSG_SEG_SHAPES=<kind>:<K>+<P>,...: each kind one of SMSG_SEG_KINDS's
// background kinds, or of SMSG_SG_KINDS's, named once, K at least 1, P at least 0.
func smallSegShapesFromEnv(t *testing.T, cfg smallConfig, spec string) map[string]groupShape {
	t.Helper()
	if len(cfg.segKinds) == 0 && len(cfg.sgKinds) == 0 {
		t.Fatal("SMSG_SEG_SHAPES needs SMSG_SEG_KINDS or SMSG_SG_KINDS")
	}
	out := map[string]groupShape{}
	for _, item := range strings.Split(spec, ",") {
		name, shape, ok := strings.Cut(item, ":")
		ks, ps, ok2 := strings.Cut(shape, "+")
		k, errK := strconv.Atoi(ks)
		p, errP := strconv.Atoi(ps)
		if !ok || !ok2 || errK != nil || errP != nil || k < 1 || p < 0 {
			t.Fatalf("bad SMSG_SEG_SHAPES item %q (want <kind>:<K>+<P>, K at least 1, P at least 0)", item)
		}
		if !cfg.segKinds[name] && !cfg.sgKinds[name] {
			t.Fatalf("SMSG_SEG_SHAPES: %s is not a background kind of SMSG_SEG_KINDS or SMSG_SG_KINDS", name)
		}
		if _, dup := out[name]; dup {
			t.Fatalf("SMSG_SEG_SHAPES names %s twice", name)
		}
		out[name] = groupShape{k: k, parity: p}
	}
	return out
}

// smallProjectionNeed is the projection's need by topic under SMSG_SEG_SHAPES: K on a shaped
// kind's topics (<vote prefix>/smsg_<name>_<s>, kindTopic), 1 on the vote topics when the votes
// are SEACAST's, 0 (the arm's need) on every other.
func smallProjectionNeed(cfg smallConfig) func(topic string) uint32 {
	vote := segmentTopic()
	type mark struct {
		prefix string
		need   uint32
	}
	marks := make([]mark, 0, len(cfg.segShapes))
	for name, sh := range cfg.segShapes {
		marks = append(marks, mark{vote + "/smsg_" + name + "_", uint32(sh.k)}) // lint:ignore uintcast -- K is at most a group's 256 chunks.
	}
	return func(topic string) uint32 {
		if !strings.Contains(topic, "/smsg_") {
			if cfg.segVotes && strings.HasPrefix(topic, vote) {
				return 1
			}
			return 0
		}
		for _, m := range marks {
			if strings.HasPrefix(topic, m.prefix) {
				return m.need
			}
		}
		return 0
	}
}

// smallKindMatch reads knob's list of SMSG_BG kinds (SMSG_T0_KINDS, SMSG_SEG_KINDS) and matches
// their topics: a kind's topic holds "/smsg_<name>_" (kindTopic).
func smallKindMatch(t *testing.T, cfg smallConfig, names, knob string) func(string) bool {
	t.Helper()
	var marks []string
	for _, name := range strings.Split(names, ",") {
		found := false
		for _, k := range cfg.bg {
			found = found || k.name == name
		}
		if !found || slices.Contains(marks, "/smsg_"+name+"_") {
			t.Fatalf("%s names %q: want SMSG_BG's kinds, each once", knob, name)
		}
		marks = append(marks, "/smsg_"+name+"_")
	}
	return func(topic string) bool {
		for _, m := range marks {
			if strings.Contains(topic, m) {
				return true
			}
		}
		return false
	}
}

// smallHeaderFromEnv reads SMSG_SEG_HEADER=<kind>:<link|mesh>: a background kind whose messages
// are the headers of a kind of SMSG_SEG_KINDS, message for message: the one background kind of
// SMSG_SEG_KINDS with its topics, count, release, cutoff, publishers and members. It returns the
// header kind, the mode and that seg kind.
func smallHeaderFromEnv(t *testing.T, cfg smallConfig, spec string) (string, pubsub.GroupHeaderMode, string) {
	t.Helper()
	name, mode, ok := strings.Cut(spec, ":")
	modes := map[string]pubsub.GroupHeaderMode{"link": pubsub.GroupHeaderLink, "mesh": pubsub.GroupHeaderMesh}
	if !ok || modes[mode] == 0 {
		t.Fatalf("bad SMSG_SEG_HEADER %q (want <kind>:link or <kind>:mesh)", spec)
	}
	if len(cfg.segKinds) == 0 || cfg.segKinds[name] || !structuredIDsEnabled() {
		t.Fatalf("SMSG_SEG_HEADER needs SMSG_SEG_KINDS without %s, and SEGMENT_STRUCTURED_IDS", name)
	}
	var hdr *smallKindSpec
	for i := range cfg.bg {
		if cfg.bg[i].name == name {
			hdr = &cfg.bg[i]
		}
	}
	if hdr == nil {
		t.Fatalf("SMSG_SEG_HEADER's kind %s is not a kind of SMSG_BG", name)
	}
	// The seg kind whose groups the headers are of: the one background kind of SMSG_SEG_KINDS with
	// the header kind's topics, count, release, cutoff, publishers and members (the votes are none).
	var seg []string
	for i := range cfg.bg {
		b := &cfg.bg[i]
		if cfg.segKinds[b.name] && b.topics == hdr.topics && b.count == hdr.count && b.at == hdr.at &&
			b.cutoff == hdr.cutoff && b.pubs == hdr.pubs && b.members == hdr.members {
			seg = append(seg, b.name)
		}
	}
	if len(seg) != 1 {
		t.Fatalf("SMSG_SEG_HEADER's kind %s: want one kind of SMSG_SEG_KINDS with its topics, count, release, cutoff, publishers and members, found %v", name, seg)
	}
	return name, modes[mode], seg[0]
}

// smallHeaderOpts gives each node the fork's WithGroupHeaders for SMSG_SEG_HEADER: the header
// topics, and each chunk's header by message id, as the nodes' structured ids name them.
func smallHeaderOpts(w *smallWorkload, cfg smallConfig, n int) ([]*pubsub.GroupHeaderStats, func(int) pubsub.Option) {
	headerOf, hdrTopics := smallHeaderMaps(w)
	stats := make([]*pubsub.GroupHeaderStats, n)
	return stats, func(i int) pubsub.Option {
		stats[i] = new(pubsub.GroupHeaderStats)
		return pubsub.WithGroupHeaders(cfg.hdrMode, func(topic string) bool { return hdrTopics[topic] },
			func(mid string) (string, bool) { h, ok := headerOf[mid]; return h, ok }, stats[i])
	}
}

// smallHeaderMaps gives each frame of a seg message its header's id, by the frame's id, with the
// id function the nodes run (structuredIDOpts), and the header topics.
func smallHeaderMaps(w *smallWorkload) (map[string]string, map[string]bool) {
	var root [32]byte
	id := msgIDFn(root[:])
	headerOf := make(map[string]string)
	hdrTopics := make(map[string]bool)
	for k, h := range w.hdrOf {
		if h < 0 {
			continue
		}
		ht, st := w.kindTopic(w.kind[h], w.subnet[h]), w.kindTopic(w.kind[k], w.subnet[k])
		hdrTopics[ht] = true
		hid := id(&pubsubpb.Message{Topic: &ht, Data: w.msgs[h][0]})
		for _, f := range w.msgs[k] {
			headerOf[id(&pubsubpb.Message{Topic: &st, Data: f})] = hid
		}
	}
	return headerOf, hdrTopics
}

// smallRefuse stops a cell that sets a knob this driver does not run: each is about one message
// from one source (often node 0), or an instrument this driver does not report.
func smallRefuse(t *testing.T, v *q6Variant) {
	t.Helper()
	for _, k := range []string{"SEGMENT_MESSAGES", "SEGMENT_PUBLISHER", "SEGMENT_WARMUP", "SEGMENT_WARMUP_BYTES", "SEGMENT_WARMUP_ONLY",
		"SEGMENT_PAIR", "SEGMENT_SRC_STEM", "SEGMENT_SRC_ROUTES", "SEGMENT_SRC_STAGGER", "SEGMENT_PUBLISH_REPLAY",
		"SEGMENT_SRC_ADMIT", "SEGMENT_SRC_PER_PEER", "SEGMENT_PUBLISH_MODE", "SEGMENT_HOSE_SOURCE_ONLY", "SEGMENT_DISPATCH_CREDITS_SOURCE",
		"SEGMENT_PROC_US", "SEGMENT_BG_INTERVAL_MS", "SEGMENT_DIFFUSION", "SEGMENT_REBUILT", "SEGMENT_ASK_TRACE", "SEGMENT_SPY_TRACE",
		"SEGMENT_XC_DUMP", "SEGMENT_TOPO_DUMP"} {
		if os.Getenv(k) != "" {
			t.Fatalf("%s is not run by TestSmallMessages", k)
		}
	}
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		// Fault injection and the authority gate act on one message; the outbound queue's depth
		// (SEGMENT_FAIL_QUEUE_SIZE) is a setting of every node and is allowed.
		if (strings.HasPrefix(k, "SEGMENT_FAIL_") && k != "SEGMENT_FAIL_QUEUE_SIZE") || strings.HasPrefix(k, "SEGMENT_GATE") {
			t.Fatalf("%s is not run by TestSmallMessages", k)
		}
	}
	if v.stopPull {
		// The gate has one completion flag per node: the first group a node completed would stop
		// its pulls of every later one, so a coded group's arm runs here without it.
		t.Fatal("SEGMENT_STOP_PULL is not run by TestSmallMessages: its gate is one flag per node")
	}
	if v.tailK > 0 || v.havePredictMS > 0 || v.havePredictPeer > 0 {
		t.Fatal("the tail hedge and the HAVE prediction are per-message instruments TestSmallMessages does not run")
	}
}

// smallWorkload is every message of the cell, built before the bubble. Messages are slot-major; in
// each slot the votes come first (SMSG_COUNT in each subnet), then each background kind's in
// SMSG_BG's order.
type smallWorkload struct {
	msgs       [][][]byte       // each message's frames: one for a whole message, the group's for a vote in the phase arm
	pub        []int            // each message's publisher
	offset     []time.Duration  // each message's release from its slot's start
	index      map[digest]int32 // a frame's number over the cell's frames, message-major
	ownFrame   map[*byte]int32  // a frame's first byte as the driver holds it: its message. Only the publisher sends these very bytes (a relay sends what it read), so a send of them is the publisher's own
	frameMsg   []int32          // a frame's message
	frameIdx   []int32          // a frame's index in its message
	need       []int            // each message's frames that complete it: one, or a vote's group's K
	aggs       []int
	isAgg      []bool
	class      []string // each node's class in the report: its tier, else home or dc
	classes    []string // the classes in the report's order
	frames     int      // the cell's frames, every kind's
	voteWire   int      // summed over the votes' frames
	voteFrames int      // the votes' frames
	segWire    int      // summed over the frames of SMSG_SEG_KINDS's messages
	segFrames  int      // their frames
	hdrOf      []int    // SMSG_SEG_HEADER: each seg message's header message, -1 for any other
	hdrFor     []int    // the seg message a header message heads, -1 for any other
	perSlot    int      // messages a slot, every kind's
	votes      int      // votes a slot: SMSG_COUNT in each of SMSG_SUBNETS subnets
	kind       []int    // each message's kind: 0 the votes, c+1 SMSG_BG's kind c
	kinds      []smallKind
	subnet     []int          // each message's topic within its kind (a vote's subnet)
	member     [][]bool       // [subnet][node]: SMSG_MEMBERS, the votes' kinds[0].member
	allMember  bool           // every node in every vote subnet: the single-topic driver's case, nothing to change
	ownTopics  bool           // every vote subnet on a topic of its own (topic): any cell but one subnet of every node
	topicKind  map[string]int // each topic's kind, for the bytes by kind (runSmall, before the tracers)
}

// smallKind is one kind of message: the votes (kind 0) or a background kind of SMSG_BG.
type smallKind struct {
	spec   smallKindSpec // the votes': name "votes", SMSG_SUBNETS topics, SMSG_COUNT, SMSG_BYTES, the release, SMSG_DEADLINE_MS, SMSG_MEMBERS
	member [][]bool      // [topic][node]
	all    bool          // every node in every topic
	first  int           // its first message's place in a slot
	seg    bool          // a background kind of SMSG_SEG_KINDS: each message a group, on topics under the vote topics' prefix
	sg     bool          // a background kind of SMSG_SG_KINDS: each message a group on seacast-go's Waggle binding (smallsg_test.go), cut as a seg kind to its shape
	shape  groupShape    // its own group shape under SMSG_SEG_SHAPES; k 0: the arm's cut
	wire   int           // a background kind sent whole: its messages' wire bytes, summed; a shaped kind's frames' bytes
	msgs   int           // and their number; a shaped kind's frames' number
	// decodeRule: a seg kind with ignore=subset under SMSG_SEG_IGNORE=decode, judged at each node's decode.
	decodeRule bool
	// holdRule: a seg kind with ignore=subset under SMSG_SEG_IGNORE=hold, ranked and held by the fork.
	holdRule bool
}

// grouped says whether kind c's messages are groups that may complete before every frame is in
// (the drain's completion claim): the votes in the phase arm, or SMSG_SEG_KINDS's kinds.
func (w *smallWorkload) grouped(c int) bool {
	if w.segFrames > 0 {
		return w.kinds[c].seg
	}
	return c == 0
}

// isVote says whether message k is a vote.
func (w *smallWorkload) isVote(k int) bool { return w.kind[k] == 0 }

// multi says whether the cell has more than the single-topic driver's one topic of every node.
func (w *smallWorkload) multi() bool { return !w.allMember || len(w.member) > 1 || len(w.kinds) > 1 }

// smallMembersLine counts each subnet's members by class, and the nodes in every subnet and in none
// (known answer K1: the counts follow SMSG_MEMBERS).
func smallMembersLine(w smallWorkload) string {
	n := len(w.class)
	parts := []string{}
	for s := range w.member {
		by := map[string]int{}
		total := 0
		for i := range n {
			if w.member[s][i] {
				by[w.class[i]]++
				total++
			}
		}
		c := []string{}
		for _, name := range w.classes {
			c = append(c, fmt.Sprintf("%s %d", name, by[name]))
		}
		parts = append(parts, fmt.Sprintf("subnet %d %d (%s)", s, total, strings.Join(c, ", ")))
	}
	every, none, ranges := smallMembership(w, w.member)
	return fmt.Sprintf("%s; in every subnet %d, in none %d; subnets a node is in, by tier: %s",
		strings.Join(parts, "; "), every, none, ranges)
}

// smallMembership counts the nodes in every topic of member and in none, and each class's fewest and
// most topics a node is in.
func smallMembership(w smallWorkload, member [][]bool) (every, none int, ranges string) {
	lo, hi := map[string]int{}, map[string]int{}
	for i := range w.class {
		in := 0
		for s := range member {
			if member[s][i] {
				in++
			}
		}
		if in == len(member) {
			every++
		}
		if in == 0 {
			none++
		}
		c := w.class[i]
		if v, ok := lo[c]; !ok || in < v {
			lo[c] = in
		}
		if in > hi[c] {
			hi[c] = in
		}
	}
	parts := []string{}
	for _, name := range w.classes {
		parts = append(parts, fmt.Sprintf("%s %d-%d", name, lo[name], hi[name]))
	}
	return every, none, strings.Join(parts, ", ")
}

// smallKindLine describes background kind c and counts its members (known answers K1 and B2): the
// (node, topic) memberships by class summed over its topics, a topic's fewest and most members, the
// nodes in every topic and in none, and each class's fewest and most topics a node is in. A kind of
// many topics gets sums, not a part per topic.
func smallKindLine(w smallWorkload, c int) string {
	k := w.kinds[c]
	by := map[string]int{}
	lo, hi := -1, 0
	for s := range k.member {
		in := 0
		for i, m := range k.member[s] {
			if m {
				by[w.class[i]]++
				in++
			}
		}
		if lo < 0 || in < lo {
			lo = in
		}
		hi = max(hi, in)
	}
	parts := []string{}
	total := 0
	for _, name := range w.classes {
		parts = append(parts, fmt.Sprintf("%s %d", name, by[name]))
		total += by[name]
	}
	every, none, ranges := smallMembership(w, k.member)
	members := k.spec.members
	if members == "" {
		members = "all"
	}
	return fmt.Sprintf("kind %s: %d topics, %d messages a topic a slot of %d B, released %v after the slot's start, cutoff %v after it, publishers %s; members %q: (node, topic) memberships %d (%s), a topic's members %d-%d; in every topic %d, in none %d; topics a node is in, by tier: %s",
		k.spec.name, k.spec.topics, k.spec.count, k.spec.bytes, k.spec.at, k.spec.cutoff, k.spec.pubs, members, total, strings.Join(parts, ", "), lo, hi, every, none, ranges)
}

// topic is subnet s's topic. One subnet of every node keeps the segment topic, which the setup
// subscribed every node to, so that cell runs as the single-topic driver did. Any other cell puts
// every subnet, subnet 0 included, on a topic of its own that only its members subscribe to: a node
// that cancels a subscription after the setup's mesh formed stays in the meshes of the members it
// sent no PRUNE to, and they push to it (4a's subnet 0).
func (w *smallWorkload) topic(s int) string {
	if !w.ownTopics {
		return segmentTopic()
	}
	return segmentTopicIndexed(s)
}

// kindTopic is topic s of kind c: a vote subnet's (topic), or a background kind's own,
// /eth2/<digest>/smsg_<name>_<s>/ssz_snappy. The digest is needed: Prysm's message id is the
// constant "invalid" for a topic without one, which would make every message of the kind one. The
// name keeps the topic outside the vote topics' prefix, which the structured ids read. A kind of
// SMSG_SEG_KINDS is under that prefix instead, <vote prefix>/smsg_<name>_<s>, so that its groups'
// frames get structured ids as the votes' do in the phase arm.
func (w *smallWorkload) kindTopic(c, s int) string {
	if c == 0 {
		return w.topic(s)
	}
	if w.kinds[c].seg {
		return fmt.Sprintf("%s/smsg_%s_%d", segmentTopic(), w.kinds[c].spec.name, s)
	}
	return fmt.Sprintf(p2p.GossipProtocolAndDigest+"smsg_%s_%d", params.ForkDigest(params.BeaconConfig().FuluForkEpoch), w.kinds[c].spec.name, s) +
		encoder.SszNetworkEncoder{}.ProtocolSuffix()
}

// smallDrain reads node i's subscription sub until ctx ends (arrivals are recorded by the node's own
// tracer at delivery) and, under SEGMENT_HAVE_COMPLETE, says it holds every frame of a group it
// completes, unless it published the group.
func smallDrain(ctx context.Context, v *q6Variant, w smallWorkload, ps *pubsub.PubSub, sub *pubsub.Subscription, i int, foreign *atomic.Int64, vote bool) {
	if !vote || !v.haveComplete {
		// Nothing to say: read and check only. A background kind has many topics a node, and a record
		// of every frame for each would cost a cell gigabytes.
		for {
			msg, err := sub.Next(ctx)
			if err != nil {
				return
			}
			if _, ok := w.index[digestOf(msg.Data)]; !ok {
				foreign.Add(1)
			}
		}
	}
	got := make([]bool, w.frames)
	held := make([]int32, len(w.msgs))
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			return
		}
		f, ok := w.index[digestOf(msg.Data)]
		if !ok {
			foreign.Add(1)
			continue
		}
		if got[f] {
			continue
		}
		got[f] = true
		k := w.frameMsg[f]
		held[k]++
		if w.pub[k] != i && int(held[k]) == w.need[k] {
			if root, _, ok := haveIndexOf(msg.ID); ok {
				ps.HaveAll(sub.Topic(), root, uint32(len(w.msgs[k]))) // lint:ignore uintcast -- a group's frame count, at most 256.
			}
		}
	}
}

// smallSubnetMeshLine summarises, once the subnets are settled, each node's mesh by how many subnets
// it is in (the tracer's mesh count is over every topic), and the (member, subnet) pairs with fewer
// than 8 connected peers in the subnet (known answer K4: his runner tops such pairs up to 8; ours
// counts them). It reads the membership back from pubsub (known answer K1): each node's subscribed
// topics (GetTopics) and, for each node and subnet, the connected peers pubsub knows as subscribed
// (ListPeers). It returns how many of either differ from SMSG_MEMBERS. The background kinds get the
// same counts over their topics, one part each after the votes' (K1 for them too); the mesh sizes
// are over every topic, the kinds' included.
// smallNodeView is node i's subscribed topics (GetTopics) and, for each topic of the workload, the
// connected peers its pubsub knows as subscribed (ListPeers). Both are read through the node's
// event loop, so in a partitioned network (SMSG_PARTS) only by the node's own partition.
type smallNodeView struct {
	topics map[string]bool
	listed map[string][]peer.ID
	// For K1's cause (partitioned runs): the peers the node's pubsub has a writer to (ListPeers("")),
	// the peers its host is connected to, and those of them whose gossipsub protocols its peerstore
	// doesn't know, which Identify fills in. Pubsub opens a writer only to an identified peer, and a
	// peer without the node's writer never hears its subscriptions, so either gap hides both ends of
	// an edge from each other's ListPeers.
	writers      map[peer.ID]bool
	conns        []peer.ID
	unidentified map[peer.ID]bool
}

// smallViewOf is node i's view, taken in the node's own bubble.
func smallViewOf(nw *simNetwork, w smallWorkload, i int) smallNodeView {
	v := smallNodeView{topics: map[string]bool{}, listed: map[string][]peer.ID{}, writers: map[peer.ID]bool{},
		unidentified: map[peer.ID]bool{}}
	for _, tp := range nw.Pubsubs[i].GetTopics() {
		v.topics[tp] = true
	}
	for c, k := range w.kinds {
		for s := range k.member {
			topic := w.kindTopic(c, s)
			v.listed[topic] = nw.Pubsubs[i].ListPeers(topic)
		}
	}
	for _, pid := range nw.Pubsubs[i].ListPeers("") {
		v.writers[pid] = true
	}
	h := nw.Hosts[i]
	v.conns = h.Network().Peers()
	for _, pid := range v.conns {
		if ps, err := h.Peerstore().SupportsProtocols(pid, pubsub.GossipSubDefaultProtocols...); err != nil || len(ps) == 0 {
			v.unidentified[pid] = true
		}
	}
	return v
}

// smallPeerStateLine counts, over every node, the (node, peer) pairs connected at the check, those
// whose peer the node hasn't identified (the peer's gossipsub protocols unknown), and those with no
// pubsub writer to the peer. The first few of each are named, as node-peer.
func smallPeerStateLine(nw *simNetwork, views []smallNodeView) string {
	idx := make(map[peer.ID]int, nw.Len())
	for j, h := range nw.Hosts {
		idx[h.ID()] = j
	}
	conns, unid, noWriter := 0, 0, 0
	var unidPairs, noWriterPairs []string
	for i, v := range views {
		for _, pid := range v.conns {
			conns++
			j, ok := idx[pid]
			if !ok {
				j = -1
			}
			if v.unidentified[pid] {
				unid++
				if len(unidPairs) < 6 {
					unidPairs = append(unidPairs, fmt.Sprintf("%d-%d", i, j))
				}
			}
			if !v.writers[pid] {
				noWriter++
				if len(noWriterPairs) < 6 {
					noWriterPairs = append(noWriterPairs, fmt.Sprintf("%d-%d", i, j))
				}
			}
		}
	}
	return fmt.Sprintf("(node, peer) pairs connected %d; whose peer the node hasn't identified (its gossipsub protocols unknown) %d [%s]; with no pubsub writer to the peer %d [%s]",
		conns, unid, strings.Join(unidPairs, " "), noWriter, strings.Join(noWriterPairs, " "))
}

// smallEdgeState is what each end of edge (i, j) has of the other at the check: identified or not,
// a pubsub writer or not, and how many connections.
func smallEdgeState(nw *simNetwork, views []smallNodeView, i, j int) string {
	end := func(a, b int) string {
		pid := nw.Hosts[b].ID()
		return fmt.Sprintf("node %d about node %d: identified %v, writer %v, connections %d", a, b,
			!views[a].unidentified[pid] && slices.Contains(views[a].conns, pid), views[a].writers[pid],
			len(nw.Hosts[a].Network().ConnsToPeer(pid)))
	}
	return end(i, j) + "; " + end(j, i)
}

func smallSubnetMeshLine(nw *simNetwork, w smallWorkload, tracers []*recordingTracer, views []smallNodeView) (string, int, [][2]int) {
	n := len(tracers)
	idx := make(map[peer.ID]int, n)
	for j, h := range nw.Hosts {
		idx[h.ID()] = j
	}
	byIn := map[int][]int{}
	type count struct{ pairs, short, minPeers, subscribed, wrongSub, wrongPeers, staleMesh int }
	per := make([]count, len(w.kinds))
	for c := range per {
		per[c].minPeers = -1
	}
	subscribed := make([]int, len(w.member))
	var diffs []string // the first (node, topic) pairs whose listed peers differ from the connected members
	var edges [][2]int // the first edges, lower end first, in those pairs
	seenEdge := map[[2]int]bool{}
	for i := range n {
		mine := views[i].topics
		in := 0
		for c, k := range w.kinds {
			cn := &per[c]
			for s := range k.member {
				topic := w.kindTopic(c, s)
				if mine[topic] {
					cn.subscribed++
					if c == 0 {
						subscribed[s]++
					}
				}
				if mine[topic] != k.member[s][i] {
					cn.wrongSub++
				}
				peers := 0
				conn := map[int]bool{}
				for _, pid := range nw.Hosts[i].Network().Peers() {
					if j, ok := idx[pid]; ok && k.member[s][j] {
						peers++
						conn[j] = true
					}
				}
				listed := views[i].listed[topic]
				// By the peers themselves, not only their count (a missing peer and an extra one would
				// leave the count equal).
				diff := smallDiffPeers(conn, listed, idx)
				if len(listed) != peers || len(diff) > 0 {
					cn.wrongPeers++
					if len(diffs) < 6 {
						diffs = append(diffs, smallPeerDiff(i, topic, conn, listed, idx))
					}
					for _, j := range diff {
						e := [2]int{min(i, j), max(i, j)}
						if !seenEdge[e] && len(edges) < 4 {
							seenEdge[e] = true
							edges = append(edges, e)
						}
					}
				}
				// A mesh entry whose peer is not subscribed to the topic: the node pushes to a peer that
				// is not a member, and the peer holds a mesh place. Pubsub drops an unsubscribed peer
				// from its topic map but not from the router's mesh, which only a PRUNE clears (4a's
				// subnet 0, where the non-members cancelled after the setup's mesh had formed).
				sub := make(map[peer.ID]bool, len(listed))
				for _, pid := range listed {
					sub[pid] = true
				}
				for _, pid := range tracers[i].MeshPeerIDsInTopic(topic) {
					if !sub[pid] {
						cn.staleMesh++
					}
				}
				if !k.member[s][i] {
					continue
				}
				if c == 0 {
					in++
				}
				cn.pairs++
				if peers < 8 {
					cn.short++
				}
				if cn.minPeers < 0 || peers < cn.minPeers {
					cn.minPeers = peers
				}
			}
		}
		byIn[in] = append(byIn[in], len(tracers[i].MeshPeerIDs()))
	}
	parts := []string{}
	for in := 0; in <= len(w.member); in++ {
		if m := byIn[in]; len(m) > 0 {
			parts = append(parts, fmt.Sprintf("in %d subnets %d nodes, mesh %s", in, len(m), summariseMesh(m)))
		}
	}
	subs := []string{}
	for s, c := range subscribed {
		subs = append(subs, fmt.Sprintf("subnet %d %d", s, c))
	}
	v := per[0]
	wrong := v.wrongSub + v.wrongPeers + v.staleMesh
	line := fmt.Sprintf("%s; (member, subnet) pairs %d, with fewer than 8 connected subnet peers %d, fewest %d; pubsub's own view: subscribed %s, (node, subnet) pairs whose subscription differs from SMSG_MEMBERS %d, whose subscribed peers (ListPeers) differ from the connected members %d; mesh entries on a subnet's topic whose peer is not subscribed to it %d",
		strings.Join(parts, "; "), v.pairs, v.short, v.minPeers, strings.Join(subs, ", "), v.wrongSub, v.wrongPeers, v.staleMesh)
	for c := 1; c < len(w.kinds); c++ {
		k := per[c]
		wrong += k.wrongSub + k.wrongPeers + k.staleMesh
		line += fmt.Sprintf("; kind %s: (member, topic) pairs %d, with fewer than 8 connected topic peers %d, fewest %d; pubsub's own view: (node, topic) pairs subscribed %d, whose subscription differs from its members %d, whose subscribed peers differ from the connected members %d; mesh entries whose peer is not subscribed %d",
			w.kinds[c].spec.name, k.pairs, k.short, k.minPeers, k.subscribed, k.wrongSub, k.wrongPeers, k.staleMesh)
	}
	if len(diffs) > 0 {
		line += "; the first pairs whose listed peers differ: " + strings.Join(diffs, "; ")
	}
	return line, wrong, edges
}

// smallDiffPeers is the nodes in exactly one of conn (node i's connected members) and listed (its
// pubsub's peers on the topic), in order.
func smallDiffPeers(conn map[int]bool, listed []peer.ID, idx map[peer.ID]int) []int {
	in := map[int]bool{}
	var out []int
	for _, pid := range listed {
		if j, ok := idx[pid]; ok {
			in[j] = true
			if !conn[j] {
				out = append(out, j)
			}
		}
	}
	for j := range conn {
		if !in[j] {
			out = append(out, j)
		}
	}
	sort.Ints(out)
	return out
}

// smallPeerDiff names how node i's listed peers on topic differ from its connected members (conn):
// the members it is connected to that its pubsub does not list, and the listed peers it is not
// connected to (by node index, or by peer ID for a peer outside the network).
func smallPeerDiff(i int, topic string, conn map[int]bool, listed []peer.ID, idx map[peer.ID]int) string {
	var notListed, notConn []string
	seen := map[int]bool{}
	for _, pid := range listed {
		j, ok := idx[pid]
		if !ok {
			notConn = append(notConn, pid.String())
			continue
		}
		seen[j] = true
		if !conn[j] {
			notConn = append(notConn, strconv.Itoa(j))
		}
	}
	for j := range conn {
		if !seen[j] {
			notListed = append(notListed, strconv.Itoa(j))
		}
	}
	sort.Strings(notListed)
	return fmt.Sprintf("node %d topic %s: connected members not listed [%s], listed peers not connected [%s]",
		i, topic, strings.Join(notListed, " "), strings.Join(notConn, " "))
}

// isMember says whether node i is in message k's topic: a pair (k, i) exists only then.
func (w *smallWorkload) isMember(i, k int) bool { return w.kinds[w.kind[k]].member[w.subnet[k]][i] }

// smallMembers reads a members spec (SMSG_MEMBERS's rules; what names it in errors) over topics
// topics into [topic][node] (every node in every topic when the spec is empty), and whether that is
// every node in every topic. The <k> rule draws from the stream given, one of its own, so the
// publishers, times and aggregators drawn from the seed stay as they were.
func smallMembers(t *testing.T, what, spec string, topics int, tiers []linkTier, n int, seed, stream uint64) ([][]bool, bool) {
	t.Helper()
	m := make([][]bool, topics)
	for s := range m {
		m[s] = make([]bool, n)
	}
	if spec == "" {
		for s := range m {
			for i := range n {
				m[s][i] = true
			}
		}
		return m, true
	}
	if tiers == nil {
		t.Fatalf("%s needs SEGMENT_TIERS", what)
	}
	drawRNG := rand.New(rand.NewPCG(seed, stream))
	seen := map[string]bool{}
	for _, part := range strings.Split(spec, ",") {
		name, rule, ok := strings.Cut(part, ":")
		lo, hi, known := tierRange(tiers, name)
		if !ok || !known || seen[name] {
			t.Fatalf("bad %s part %q: want <tier>:<rule> for a SEGMENT_TIERS tier, each tier once", what, part)
		}
		seen[name] = true
		var k int
		var err error
		switch {
		case rule == "all":
			k = hi - lo
			rule = "both"
		case strings.HasPrefix(rule, "both"):
			k, err = strconv.Atoi(rule[len("both"):])
			rule = "both"
		case strings.HasPrefix(rule, "each"):
			k, err = strconv.Atoi(rule[len("each"):])
			rule = "each"
		case rule != "" && rule[0] >= '0' && rule[0] <= '9':
			k, err = strconv.Atoi(rule)
			rule = "draw"
		case strings.HasPrefix(rule, "p"):
			k, err = strconv.Atoi(rule[len("p"):])
			rule = "permille"
		default:
			err = fmt.Errorf("unknown rule")
		}
		if err != nil || k < 0 || (rule == "permille" && k > 1000) {
			t.Fatalf("bad %s rule %q for tier %s: want all, both<k>, each<k>, <k> or p<permille>", what, part, name)
		}
		if rule == "permille" {
			// each node of the tier in each topic on its own, with probability k/1000: a node's
			// long-lived subnets when the topics are a slot's active subnets of many
			for i := lo; i < hi; i++ {
				for s := range topics {
					m[s][i] = drawRNG.IntN(1000) < k
				}
			}
			continue
		}
		if (rule == "both" && k > hi-lo) || (rule == "each" && k*topics > hi-lo) {
			t.Fatalf("%s %q: tier %s has %d nodes", what, part, name, hi-lo)
		}
		if rule == "draw" {
			if k > topics {
				t.Fatalf("%s %q: there are %d topics", what, part, topics)
			}
			for i := lo; i < hi; i++ {
				for _, s := range drawRNG.Perm(topics)[:k] {
					m[s][i] = true
				}
			}
			continue
		}
		for s := range m {
			first := lo
			if rule == "each" {
				first = lo + s*k
			}
			for i := first; i < first+k; i++ {
				m[s][i] = true
			}
		}
	}
	return m, false
}

// buildSmallWorkload makes every message's frames. A vote is the whole arm's one frame, or
// segment's group (the Q6 cell's cut, q6Cell.segment), and every vote must have the variant's arm's
// frame count and completion count: the router options that take a group's frame count read them
// from the arm. A background kind's message is whole in every arm, one frame completing it. Under
// SMSG_SEG_KINDS it is the other way round: those kinds' messages are the arm's groups, and the
// votes are whole, or with votes among SMSG_SEG_KINDS each one uncoded chunk (segmentOne).
func buildSmallWorkload(t *testing.T, cfg smallConfig, v *q6Variant, segment func(*testing.T, []byte, primitives.Slot) (wireArm, int),
	segmentOne func(*testing.T, []byte, primitives.Slot) wireArm, segmentShaped func(*testing.T, []byte, primitives.Slot, groupShape) wireArm,
	tiers []linkTier, n int, seed uint64) smallWorkload {
	t.Helper()
	votes := cfg.count * cfg.subnets
	perSlot := votes
	for _, b := range cfg.bg {
		perSlot += b.topics * b.count
	}
	total := perSlot * cfg.slots
	w := smallWorkload{
		msgs:     make([][][]byte, total),
		pub:      make([]int, total),
		offset:   make([]time.Duration, total),
		index:    make(map[digest]int32, total*len(v.arm.msgs)),
		ownFrame: make(map[*byte]int32, total*len(v.arm.msgs)),
		isAgg:    make([]bool, n),
		class:    make([]string, n),
		need:     make([]int, total),
		perSlot:  perSlot,
		votes:    votes,
		kind:     make([]int, total),
		subnet:   make([]int, total),
	}
	vk := smallKind{spec: smallKindSpec{name: "votes", topics: cfg.subnets, count: cfg.count, bytes: cfg.bytes, at: cfg.release,
		cutoff: cfg.deadline, members: cfg.members}, seg: cfg.segVotes, sg: cfg.sgKinds["votes"]}
	if vk.sg {
		vk.shape = groupShape{k: 1} // one uncoded chunk (the cut below); SMSG_SEG_SHAPES names only SMSG_BG's kinds
	}
	vk.member, vk.all = smallMembers(t, "SMSG_MEMBERS", cfg.members, cfg.subnets, tiers, n, seed, 0x5a11_0004)
	w.kinds = append(w.kinds, vk)
	w.member, w.allMember = vk.member, vk.all
	w.ownTopics = !w.allMember || cfg.subnets > 1
	first := votes
	for c, b := range cfg.bg {
		k := smallKind{spec: b, first: first, seg: cfg.segKinds[b.name], sg: cfg.sgKinds[b.name], shape: cfg.segShapes[b.name],
			decodeRule: cfg.segIgnore == "decode" && cfg.segKinds[b.name] && b.stagger.subset,
			holdRule:   cfg.segIgnore == "hold" && cfg.segKinds[b.name] && b.stagger.subset}
		k.member, k.all = smallMembers(t, "SMSG_BG kind "+b.name+"'s members", b.members, b.topics, tiers, n, seed, 0x5a11_0200+uint64(c)) // lint:ignore uintcast -- c is a small kind index.
		w.kinds = append(w.kinds, k)
		first += b.topics * b.count
	}
	// Three streams for the votes, so that a change in one draw leaves the others as they were; the
	// background kinds draw from streams of their own, so the votes' draws are the same with or
	// without them.
	pubRNG := rand.New(rand.NewPCG(seed, 0x5a11_0001))
	timeRNG := rand.New(rand.NewPCG(seed, 0x5a11_0002))
	aggRNG := rand.New(rand.NewPCG(seed, 0x5a11_0003))
	if cfg.aggTier != "" {
		lo, hi, _ := tierRange(tiers, cfg.aggTier)
		for i := lo; i < hi; i++ {
			w.aggs = append(w.aggs, i)
		}
	} else {
		w.aggs = aggRNG.Perm(n)[:cfg.aggregators]
	}
	sort.Ints(w.aggs)
	for _, a := range w.aggs {
		w.isAgg[a] = true
	}
	pubLo, pubHi, _ := tierRange(tiers, cfg.pubTier)
	if tiers != nil {
		of := tierOf(tiers)
		for i := range n {
			w.class[i] = tiers[of[i]].name
		}
		for _, tr := range tiers {
			w.classes = append(w.classes, tr.name)
		}
	} else {
		for i := range n {
			w.class[i] = "home"
			if i < len(v.uplinks) && v.uplinks[i] >= 500*simlibp2p.OneMbps {
				w.class[i] = "dc"
			}
		}
		w.classes = []string{"home", "dc"}
	}
	// The proposers: one node of the tier a slot for every kind with pubs=proposer:<tier>, drawn slot
	// by slot over the tiers in name order.
	proposer := map[string][]int{}
	for _, b := range cfg.bg {
		if b.proposer {
			proposer[b.pubTier] = nil
		}
	}
	propTiers := make([]string, 0, len(proposer))
	for name := range proposer {
		propTiers = append(propTiers, name)
	}
	sort.Strings(propTiers)
	propRNG := rand.New(rand.NewPCG(seed, 0x5a11_0005))
	for range cfg.slots {
		for _, name := range propTiers {
			lo, hi, _ := tierRange(tiers, name)
			proposer[name] = append(proposer[name], lo+propRNG.IntN(hi-lo))
		}
	}
	bgPubRNG := make([]*rand.Rand, len(cfg.bg))
	for c := range bgPubRNG {
		bgPubRNG[c] = rand.New(rand.NewPCG(seed, 0x5a11_0100+uint64(c))) // lint:ignore uintcast -- c is a small kind index.
	}
	add := func(k int, frames [][]byte) {
		w.msgs[k] = frames
		for j, f := range frames {
			d := digestOf(f)
			if _, dup := w.index[d]; dup {
				t.Fatalf("message %d: a digest twice", k)
			}
			w.index[d] = int32(w.frames)              // lint:ignore uintcast -- below the cell's frame count.
			w.frameMsg = append(w.frameMsg, int32(k)) // lint:ignore uintcast -- k is below the cell's message count.
			w.frameIdx = append(w.frameIdx, int32(j)) // lint:ignore uintcast -- j is below a message's frame count.
			if len(f) > 0 {
				w.ownFrame[&f[0]] = int32(k) // lint:ignore uintcast -- k is below the cell's message count.
			}
			w.frames++
		}
	}
	compress := os.Getenv("SEGMENT_COMPRESS_FIRST") != ""
	need := v.arm.completeAt()
	allVotes := votes * cfg.slots
	stagPubs := make([][]int, len(w.kinds)) // a staggered kind's current committee's aggregators
	stagOutside := 0                        // aggregators outside their committee's vote subnet
	for k := range total {
		s, j := k/perSlot, k%perSlot
		if j >= votes {
			// A background kind's message: the kind c whose messages hold place j, its m-th.
			c := len(w.kinds) - 1
			for w.kinds[c].first > j {
				c--
			}
			b := w.kinds[c].spec
			m := j - w.kinds[c].first
			w.kind[k], w.subnet[k], w.need[k] = c, m%b.topics, 1
			// Seeds apart from the votes' (below 2^39) and from one another.
			ps := seed<<40 ^ (1<<39 | uint64(c)<<32 | uint64(s)<<16 | uint64(m)) // lint:ignore uintcast -- small kind, slot and message indices.
			if w.kinds[c].seg || w.kinds[c].sg {
				// The arm's group, cut as a vote's is in the phase arm, at the vote's slot numbering. A kind of
				// SMSG_SG_KINDS is cut to its shape the same way, and its frames go to seacast-go (smallsg_test.go).
				wp := gossipsim.HighEntropyPayload(b.bytes, ps)
				if compress {
					wp = snappy.Encode(nil, wp)
				}
				var arm wireArm
				if sh := w.kinds[c].shape; sh.k > 0 {
					// SMSG_SEG_SHAPES: the kind's own shape, whatever the arm's (shapedArm checks it).
					arm = segmentShaped(t, wp, primitives.Slot(10000+s), sh) // lint:ignore uintcast -- s is a small slot number.
					w.need[k] = sh.k
					for _, f := range arm.msgs {
						w.kinds[c].wire += len(f)
						w.kinds[c].msgs++
					}
				} else {
					arm, _ = segment(t, wp, primitives.Slot(10000+s)) // lint:ignore uintcast -- s is a small slot number.
					if len(arm.msgs) != len(v.arm.msgs) || arm.completeAt() != need {
						t.Fatalf("message %d of kind %s: %d frames completing at %d, the arm's %d at %d: set SEGMENT_PAYLOAD_BYTES to the kind's bytes (%d)",
							k, b.name, len(arm.msgs), arm.completeAt(), len(v.arm.msgs), need, b.bytes)
					}
					w.need[k] = need
				}
				add(k, arm.msgs)
				for _, f := range arm.msgs {
					if w.kinds[c].sg {
						break // the hose's frame size and SEACAST's line read the fork's seg kinds only
					}
					w.segWire += len(f)
					w.segFrames++
				}
			} else {
				whole := wholeArm(t, gossipsim.HighEntropyPayload(b.bytes, ps)).msgs
				add(k, whole)
				w.kinds[c].wire += len(whole[0])
				w.kinds[c].msgs++
			}
			w.offset[k] = b.at
			switch {
			case b.stagger.positions > 0:
				// A committee's aggregators: distinct nodes of the kind's publishers, drawn at its
				// position 0 (smallstagger_test.go); position p released p steps later.
				pos := m % b.stagger.positions
				if pos == 0 {
					lo, hi := 0, n
					if b.pubTier != "" {
						lo, hi, _ = tierRange(tiers, b.pubTier)
					}
					if hi-lo < b.stagger.positions {
						t.Fatalf("SMSG_BG kind %s: %d aggregators a committee from %d nodes", b.name, b.stagger.positions, hi-lo)
					}
					stagPubs[c] = bgPubRNG[c-1].Perm(hi - lo)[:b.stagger.positions]
					for p := range stagPubs[c] {
						stagPubs[c][p] += lo
					}
				}
				w.pub[k] = stagPubs[c][pos]
				_, w.offset[k] = b.stagger.times(b.at, pos)
				if !w.kinds[0].member[m/b.stagger.positions%cfg.subnets][w.pub[k]] {
					stagOutside++
				}
			case b.proposer:
				w.pub[k] = proposer[b.pubTier][s]
			case b.pubTier != "":
				lo, hi, _ := tierRange(tiers, b.pubTier)
				w.pub[k] = lo + bgPubRNG[c-1].IntN(hi-lo)
			default:
				w.pub[k] = bgPubRNG[c-1].IntN(n)
			}
			continue
		}
		// A vote: its number over the cell's votes, x, is k when there is no background.
		x := s*votes + j
		w.subnet[k], w.need[k] = j%cfg.subnets, need
		payload := gossipsim.HighEntropyPayload(cfg.bytes, seed<<40^uint64(x)) // lint:ignore uintcast -- x is a small message index.
		if cfg.q6Payloads {
			// q6CellFromEnv's build: message m = x+1 has seed 11 if m is 1, else 1000+m.
			ps := uint64(11)
			if x > 0 {
				ps = uint64(1000 + x + 1) // lint:ignore uintcast -- x is a small message index.
			}
			payload = mainnetLikePayload(cfg.bytes, ps)
		}
		var arm wireArm
		switch {
		case cfg.segVotes || cfg.sgKinds["votes"]:
			// One uncoded chunk under SEACAST beside the seg kinds' groups, cut as the sc arms cut a
			// vote, at the vote's slot numbering; on seacast-go too (SMSG_SG_KINDS with votes).
			wp := payload
			if compress {
				wp = snappy.Encode(nil, payload)
			}
			arm = segmentOne(t, wp, primitives.Slot(10000+s)) // lint:ignore uintcast -- s is a small slot number.
			if len(arm.msgs) != 1 || arm.completeAt() != 1 {
				t.Fatalf("message %d: a vote cut into %d frames completing at %d, want one", k, len(arm.msgs), arm.completeAt())
			}
			w.need[k] = 1
		case v.armName == "whole" || len(cfg.segKinds) > 0:
			arm = wholeArm(t, payload)
			w.need[k] = 1
		default:
			wp := payload
			if compress {
				wp = snappy.Encode(nil, payload)
			}
			slot := primitives.Slot(10000 + s) // lint:ignore uintcast -- s is a small slot number.
			if cfg.q6Payloads {
				// The Q6 cell's slots too (q6CellFromEnv's build): the slot is in every message id,
				// and ids seed the router's hash-based draws, so a replay needs the same ones.
				slot = primitives.Slot(2048)
				if x > 0 {
					slot = primitives.Slot(4096 + x + 1) // lint:ignore uintcast -- x is a small message index.
				}
			}
			arm, _ = segment(t, wp, slot)
		}
		if len(cfg.segKinds) == 0 && !cfg.segVotes && !cfg.sgKinds["votes"] && (len(arm.msgs) != len(v.arm.msgs) || arm.completeAt() != need) {
			t.Fatalf("message %d: %d frames completing at %d, the arm's %d at %d: set SEGMENT_FIXED_COUNT (and SEGMENT_PAYLOAD_BYTES to SMSG_BYTES)",
				k, len(arm.msgs), arm.completeAt(), len(v.arm.msgs), need)
		}
		add(k, arm.msgs)
		for _, f := range arm.msgs {
			w.voteWire += len(f)
			w.voteFrames++
		}
		switch {
		case cfg.fixedPublisher >= 0:
			w.pub[k] = cfg.fixedPublisher
		case cfg.fixedPublisher == -2:
			w.pub[k] = x * n / allVotes
		case cfg.fixedPublisher == -3:
			w.pub[k] = pubLo + pubRNG.IntN(pubHi-pubLo)
		default:
			w.pub[k] = pubRNG.IntN(n)
		}
		w.offset[k] = cfg.release
		if cfg.spread > 0 {
			w.offset[k] += time.Duration(timeRNG.Int64N(int64(cfg.spread)))
		}
	}
	if cfg.hdrKind != "" {
		w.pairHeaders(cfg.hdrKind, cfg.hdrSeg)
	}
	if stagOutside > 0 {
		t.Logf("      aggregators outside their committee's vote subnet: %d (they collect only the votes they publish)", stagOutside)
	}
	return w
}

// pairHeaders pairs, slot by slot, the m-th message of the seg kind segName with the m-th of the
// header kind name (SMSG_SEG_HEADER), which takes its publisher and release.
func (w *smallWorkload) pairHeaders(name, segName string) {
	w.hdrOf, w.hdrFor = make([]int, len(w.msgs)), make([]int, len(w.msgs))
	for k := range w.msgs {
		w.hdrOf[k], w.hdrFor[k] = -1, -1
	}
	seg, hdr := -1, -1
	for c, k := range w.kinds {
		if c > 0 && k.spec.name == segName {
			seg = c
		}
		if k.spec.name == name {
			hdr = c
		}
	}
	n := w.kinds[seg].spec.topics * w.kinds[seg].spec.count
	for s := 0; s*w.perSlot < len(w.msgs); s++ {
		for m := range n {
			k, h := s*w.perSlot+w.kinds[seg].first+m, s*w.perSlot+w.kinds[hdr].first+m
			w.hdrOf[k], w.hdrFor[h] = h, k
			w.pub[h], w.offset[h] = w.pub[k], w.offset[k]
		}
	}
}

// smallCPU is a node's verification CPU: at most workers validations at once, each holding a
// worker for cost of virtual time. The node's own messages pass at once, as Prysm accepts its own
// attestation (beacon-chain/sync/validate_beacon_attestation.go). Its channel is made inside the
// cell's bubble (memory synctest-channels-made-in-bubble): newSmallCPUs runs there. busy and calls
// are charged when a validation ends, so at a slot's boundary at most one service time per worker
// is counted in the slot after the one it began in.
type smallCPU struct {
	self  peer.ID
	cost  time.Duration
	sem   chan struct{}
	mu    sync.Mutex
	busy  time.Duration
	calls int
	waits []time.Duration
}

func newSmallCPUs(n int, cfg smallConfig) []*smallCPU {
	out := make([]*smallCPU, n)
	for i := range out {
		out[i] = newSmallCPU(cfg)
	}
	return out
}

// newSmallCPU is one node's CPU. Make it in the node's bubble: its validators wait on its channel.
func newSmallCPU(cfg smallConfig) *smallCPU {
	return &smallCPU{cost: cfg.verify, sem: make(chan struct{}, cfg.workers)}
}

func (c *smallCPU) validate(ctx context.Context, from peer.ID, _ *pubsub.Message) pubsub.ValidationResult {
	if from == c.self && c.self != "" {
		return pubsub.ValidationAccept
	}
	t0 := time.Now()
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return pubsub.ValidationIgnore
	}
	wait := time.Since(t0)
	time.Sleep(c.cost)
	<-c.sem
	c.mu.Lock()
	c.busy += c.cost
	c.calls++
	c.waits = append(c.waits, wait)
	c.mu.Unlock()
	return pubsub.ValidationAccept
}

// reset starts the node's counts afresh for the next slot and returns what they were.
func (c *smallCPU) reset() (busy time.Duration, calls int, waits []time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	busy, calls, waits = c.busy, c.calls, c.waits
	c.busy, c.calls, c.waits = 0, 0, nil
	return busy, calls, waits
}

// smallTracer is a node's own tracer: each workload message's arrival, the moment pubsub delivers
// the message's need-th distinct frame (before the subscription's buffer, which can drop; for one
// frame a message, its first delivery), and the rejections by reason, which the byte counters
// cannot show (a throttled or queue-full validation).
type smallTracer struct {
	w      *smallWorkload // read only
	arr    []atomic.Int64 // this node's row of arrivals, virtual UnixNano, 0 = none
	mu     sync.Mutex
	got    []bool  // the frames delivered, by frame number (under mu)
	held   []int32 // each message's distinct frames delivered (under mu)
	reason map[string]int
	self   int              // this node
	rec    *smallRecords    // the publishers' sends (SendRPC)
	mesh   *recordingTracer // this node's mesh per topic, read at its own pushes (B3)
	// rxKind and txKind are this node's data bytes by kind since the slot's start (take): every
	// rpc.Publish received, duplicates included, and every one handed to its writers (a relay's
	// forwards and answers too, and a frame the writer later cancels), by its topic's kind.
	rxKind, txKind []atomic.Int64
	// expiredK is the messages past their deadline at this node (SMSG_EXPIRE), set once its
	// ExpireMessages returned; lateExpired counts their frames delivered after (known answer:
	// none). Under mu.
	expiredK    map[int32]bool
	lateExpired int
	// drop is SMSG_SEG_IGNORE=decode's action at this node: an aggregate its subset rule ignored at
	// its decode has its group dropped here (set in the node's bubble; nil without the rule).
	drop atomic.Pointer[func(k int32)]
	// tl is SMSG_TIMELINE_MS's counters (smalltimeline_test.go), shared by every node; nil without it.
	tl *smallTimeline
	// sgRouted counts the frames of SMSG_SG_KINDS's messages pubsub delivered, which their kinds' topics never carry:
	// such a delivery is no arrival (smallsg_test.go). Nil without the knob.
	sgRouted *atomic.Int64
	// order is SMSG_ORDER's record, shared by every node; nil without it.
	order *smallOrder
}

// judgeAtDecode is SMSG_SEG_IGNORE=decode at this node's decode of message k: an aggregate of a kind
// with the rule goes to the node's subset rule, level 3, and an ignored one's group is dropped. Under mu.
func (r *smallTracer) judgeAtDecode(k int32) {
	drop := r.drop.Load()
	if drop == nil || !r.w.kinds[r.w.kind[k]].decodeRule {
		return
	}
	if r.rec.subset[r.self].judge(int(k)) {
		(*drop)(k)
	}
}

// markExpired notes that ks are past their deadline at this node.
func (r *smallTracer) markExpired(ks []int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.expiredK == nil {
		r.expiredK = make(map[int32]bool)
	}
	for _, k := range ks {
		r.expiredK[k] = true
	}
}

// takeLate returns the frames delivered past their deadline since the last call.
func (r *smallTracer) takeLate() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.lateExpired
	r.lateExpired = 0
	return n
}

func newSmallTracer(w *smallWorkload, arr []atomic.Int64) *smallTracer {
	return &smallTracer{w: w, arr: arr, got: make([]bool, w.frames), held: make([]int32, len(w.msgs)), reason: make(map[string]int),
		rxKind: make([]atomic.Int64, len(w.kinds)), txKind: make([]atomic.Int64, len(w.kinds))}
}

// countKind adds each rpc.Publish's data to its topic's kind. A topic outside the workload adds
// nothing, so the kinds' sum falls short of the recording tracer's (the report counts such nodes).
func (r *smallTracer) countKind(rpc *pubsub.RPC, to []atomic.Int64) {
	for _, m := range rpc.Publish {
		if c, ok := r.w.topicKind[m.GetTopic()]; ok {
			to[c].Add(int64(len(m.Data)))
		}
	}
}

// RecvRPC counts the data received by kind (piece 3's bytes by kind).
func (r *smallTracer) RecvRPC(rpc *pubsub.RPC) {
	if rpc != nil {
		r.countKind(rpc, r.rxKind)
		if r.tl != nil {
			r.tl.count(r.self, r.w.topicKind, rpc, false)
		}
	}
}

func (r *smallTracer) DeliverMessage(msg *pubsub.Message) {
	f, ok := r.w.index[digestOf(msg.Data)]
	if !ok {
		return
	}
	k := r.w.frameMsg[f]
	if r.sgRouted != nil && r.w.kinds[r.w.kind[k]].sg {
		r.sgRouted.Add(1)
		return
	}
	if r.order != nil && r.order.on[r.w.kind[k]] {
		r.order.add(r.self, k, r.w.frameIdx[f], msg.ReceivedFrom, orderNoMark)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.expiredK[k] {
		r.lateExpired++
	}
	if r.got[f] {
		return
	}
	r.got[f] = true
	r.held[k]++
	if int(r.held[k]) == r.w.need[k] && r.arr[k].Load() == 0 {
		r.arr[k].Store(time.Now().UnixNano())
		r.judgeAtDecode(k)
	}
}

func (r *smallTracer) RejectMessage(_ *pubsub.Message, reason string) {
	r.mu.Lock()
	r.reason[reason]++
	r.mu.Unlock()
}

func (r *smallTracer) take() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.reason
	r.reason = make(map[string]int)
	return out
}

// resetKinds starts the bytes by kind over, at a slot's start.
func (r *smallTracer) resetKinds() {
	for c := range r.rxKind {
		r.rxKind[c].Store(0)
		r.txKind[c].Store(0)
	}
}

func (*smallTracer) OnNewOutboundStream(peer.ID, protocol.ID) {}
func (*smallTracer) OnClosedOutboundStream(peer.ID)           {}
func (*smallTracer) Join(string)                              {}
func (*smallTracer) Leave(string)                             {}
func (*smallTracer) Graft(peer.ID, string)                    {}
func (*smallTracer) Prune(peer.ID, string)                    {}
func (*smallTracer) ValidateMessage(*pubsub.Message)          {}
func (*smallTracer) ThrottlePeer(peer.ID)                     {}

// DuplicateMessage records a copy of a frame the node holds under SMSG_ORDER, for a kind it names; otherwise nothing.
func (r *smallTracer) DuplicateMessage(msg *pubsub.Message) {
	if r.order == nil {
		return
	}
	f, ok := r.w.index[digestOf(msg.Data)]
	if !ok {
		return
	}
	if k := r.w.frameMsg[f]; r.order.on[r.w.kind[k]] && !r.w.kinds[r.w.kind[k]].sg {
		r.order.add(r.self, k, r.w.frameIdx[f], msg.ReceivedFrom, orderNoMark)
	}
}

// SendRPC counts the publisher's sends of its own frames: at the release, the push to its mesh (or to
// its fanout, outside the subnet); later, its answers (K3).
func (r *smallTracer) SendRPC(rpc *pubsub.RPC, _ peer.ID) {
	if rpc == nil {
		return
	}
	r.countKind(rpc, r.txKind)
	if r.tl != nil {
		r.tl.count(r.self, r.w.topicKind, rpc, true)
	}
	if r.rec == nil {
		return
	}
	for _, m := range rpc.Publish {
		if len(m.Data) == 0 {
			continue
		}
		k, ok := r.w.ownFrame[&m.Data[0]]
		if !ok || r.w.pub[k] != r.self {
			continue
		}
		if time.Now().UnixNano() == r.rec.pub[k].Load() {
			r.rec.push[k].Add(1)
			if r.mesh != nil && r.rec.meshAt[k].Load() == 0 {
				r.rec.meshAt[k].Store(int32(len(r.mesh.MeshPeerIDsInTopic(m.GetTopic())) + 1)) // lint:ignore uintcast -- a mesh's size.
			}
		} else {
			r.rec.later[k].Add(1)
		}
	}
}
func (*smallTracer) DropRPC(*pubsub.RPC, peer.ID)         {}
func (*smallTracer) UndeliverableMessage(*pubsub.Message) {}

// smallRecords is every (node, message) arrival and every message's release, in virtual UnixNano;
// zero is "not yet". A node's row is written by its tracer only.
type smallRecords struct {
	arr [][]atomic.Int64
	pub []atomic.Int64
	// Each message's frames sent by its publisher, at the release (the push: gossipsub's mesh, or its
	// fanout when the publisher is outside the subnet) and later (answers to IWANT). Known answer K3.
	push, later []atomic.Int32
	// meshAt is each message's publisher's mesh on the message's topic at its first push at the
	// release, plus one (0: no push), as the publisher's recording tracer holds it. The tracer and
	// the push run on the router's goroutine, so no graft or prune falls between them. Known
	// answer B3: a whole message's publisher pushes to its whole mesh.
	meshAt []atomic.Int32
	// hdr is each node's header sends under SMSG_SEG_HEADER, nil without it.
	hdr []*pubsub.GroupHeaderStats
	// hold is each node's hold under SMSG_SEG_IGNORE=hold, nil without it; holdFetch its fetch
	// stop under SMSG_SEG_HOLD_FETCH, nil without it.
	hold      []*pubsub.GroupHoldStats
	holdFetch *smallHoldFetch
	// aggSet is each staggered aggregate's vote set, kept at its release; skipped says the aggregator
	// sent nothing (skip=covered). subset is each node's subset rule (ignore=subset), nil without it.
	aggSet  []atomic.Pointer[[]uint64]
	skipped []atomic.Bool
	subset  []*smallSubsetRule
}

// smallSlotStart is what a slot's report compares against: the counters at the slot's start.
type smallSlotStart struct {
	at                                     time.Time
	link                                   []uint64
	linkUp                                 []uint64 // each uplink's bytes less its drops (uplinkBytes)
	v05                                    v05Snap
	ihaveIgnored, idwIgnored, idwTruncated int64
	offers                                 [3]int64
	mesh                                   []int
	wire                                   wireSnap
	hdr                                    [5]int64
	share                                  []pubsub.ShareStat // each node's sharing-rule counters (SEGMENT_HOSE_SHARE); nil without
}

// shareSnap reads every node's sharing-rule counters; nil when the cell runs no rule.
func shareSnap(cfg smallConfig, nw *simNetwork) []pubsub.ShareStat {
	if cfg.share == "" {
		return nil
	}
	out := make([]pubsub.ShareStat, len(nw.Pubsubs))
	for i, ps := range nw.Pubsubs {
		out[i], _ = ps.ShareStats()
	}
	return out
}

// smallShareReport logs the slot's sharing-rule counters by node class (SEGMENT_HOSE_SHARE) and
// checks the rule's known answers: FIFO overtakes nothing, at the pop or at the grant; with one
// kind, nothing is contested and no two kinds wait at once.
func smallShareReport(t *testing.T, cfg smallConfig, nw *simNetwork, w smallWorkload, base []pubsub.ShareStat, s int) {
	t.Helper()
	if cfg.share == "" || base == nil {
		return
	}
	now := shareSnap(cfg, nw)
	kinds := len(cfg.shareKinds)
	type sums struct {
		nodes                                                    int
		pops, popBytes, popLate, grants                          []int64
		grantWait                                                []time.Duration
		popContested, popOvertook, grantContested, grantOvertook int64
		both                                                     time.Duration
	}
	newSums := func() *sums {
		return &sums{pops: make([]int64, kinds), popBytes: make([]int64, kinds), popLate: make([]int64, kinds),
			grants: make([]int64, kinds), grantWait: make([]time.Duration, kinds)}
	}
	byClass := map[string]*sums{}
	all := newSums()
	for i := range now {
		a, b := now[i], base[i]
		if len(a.Pops) != kinds || len(b.Pops) != kinds {
			continue // no window at this node (a withholder sends no acknowledgement and has none)
		}
		c := byClass[w.class[i]]
		if c == nil {
			c = newSums()
			byClass[w.class[i]] = c
		}
		for _, x := range []*sums{c, all} {
			x.nodes++
			for k := range kinds {
				x.pops[k] += a.Pops[k] - b.Pops[k]
				x.popBytes[k] += a.PopBytes[k] - b.PopBytes[k]
				x.popLate[k] += a.PopLate[k] - b.PopLate[k]
				x.grants[k] += a.Grants[k] - b.Grants[k]
				x.grantWait[k] += a.GrantWait[k] - b.GrantWait[k]
			}
			x.popContested += a.PopContested - b.PopContested
			x.popOvertook += a.PopOvertook - b.PopOvertook
			x.grantContested += a.GrantContested - b.GrantContested
			x.grantOvertook += a.GrantOvertook - b.GrantOvertook
			x.both += a.BothWaiting - b.BothWaiting
		}
	}
	line := func(name string, x *sums) {
		per := func(v []int64) string {
			out := make([]string, kinds)
			for k := range kinds {
				out[k] = strconv.FormatInt(v[k], 10)
			}
			return strings.Join(out, " / ")
		}
		mb := make([]string, kinds)
		waits := make([]string, kinds)
		for k := range kinds {
			mb[k] = fmt.Sprintf("%.1f", float64(x.popBytes[k])/1e6)
			waits[k] = "-"
			if x.grants[k] > 0 {
				waits[k] = (x.grantWait[k] / time.Duration(x.grants[k])).Round(time.Microsecond).String()
			}
		}
		t.Logf("        share %s, %s (%d nodes): pops %s (MB %s), late %s; at the pop contested %d, overtook %d; grants %s, mean wait %s; contested %d, overtook %d; two kinds waiting %.3f s a node",
			cfg.share, name, x.nodes, per(x.pops), strings.Join(mb, " / "), per(x.popLate), x.popContested, x.popOvertook,
			per(x.grants), strings.Join(waits, " / "), x.grantContested, x.grantOvertook, x.both.Seconds()/float64(max(x.nodes, 1)))
	}
	for _, c := range w.classes {
		if x := byClass[c]; x != nil {
			line("class "+c, x)
		}
	}
	line("all", all)
	if cfg.share == "fifo" && (all.popOvertook != 0 || all.grantOvertook != 0) {
		t.Errorf("slot %d: the FIFO rule overtook %d pops and %d grants: it must overtake none", s+1, all.popOvertook, all.grantOvertook)
	}
	if kinds == 1 && (all.popContested != 0 || all.grantContested != 0 || all.both != 0) {
		t.Errorf("slot %d: one kind under the rule, yet %d pops and %d grants contested and %v with two kinds waiting", s+1, all.popContested, all.grantContested, all.both)
	}
}

// hdrTotals sums the nodes' header sends (SMSG_SEG_HEADER): forwarded on the header's topic, sent
// ahead of a chunk, left out as known to the peer, chunks sent with no header held, and chunks
// held for their header.
func hdrTotals(st []*pubsub.GroupHeaderStats) (t [5]int64) {
	for _, s := range st {
		if s == nil {
			continue
		}
		t[0] += s.Forwarded.Load()
		t[1] += s.AheadOfChunk.Load()
		t[2] += s.Known.Load()
		t[3] += s.Missing.Load()
		t[4] += s.Held.Load()
	}
	return t
}

func runSmall(t *testing.T, cfg smallConfig, v *q6Variant, p diffusionParams, w smallWorkload) {
	t.Helper()
	wall := time.Now()
	applyInitialCWND(t)
	n := p.n
	total := len(w.msgs)
	if cfg.expire != nil {
		for k := range w.msgs {
			if dl := cfg.expire[w.kind[k]]; dl > 0 && w.offset[k] >= dl {
				t.Fatalf("SMSG_EXPIRE: %s's deadline %v is not after its message %d's release %v", w.kinds[w.kind[k]].spec.name, dl, k, w.offset[k])
			}
		}
	}
	allVotes := w.votes * cfg.slots
	t.Logf("small messages: arm %s, %d nodes, %d slots of %d messages of %d B (wire %.0f B mean), spread %v, cutoff %v after the slot's start, %d aggregators %v, verify %v x %d workers, validation queue %d, publishers %s, heartbeat phase %q (applied after the arm's options), seed %d",
		v.armName, n, cfg.slots, cfg.count, cfg.bytes, float64(w.voteWire)/float64(allVotes), cfg.spread, cfg.deadline, cfg.aggregators, smallAggsName(cfg, w),
		cfg.verify, cfg.workers, cfg.validateQueue, smallPublishersName(cfg), smallHeartbeatPhase(), p.seed)
	if per := len(w.msgs[0]); per > 1 {
		t.Logf("      frames: %d a message (%.0f B wire mean), a message arrives at a node holding %d of them", per, float64(w.voteWire)/float64(w.voteFrames), w.need[0])
	}
	if cfg.release > 0 {
		t.Logf("      votes released %v after the slot's start, each at its spread draw after that", cfg.release)
	}
	if !w.allMember || cfg.subnets > 1 {
		t.Logf("      subnets: %d, each with %d messages a slot (message j of a slot in subnet j mod %d); members %q: %s",
			cfg.subnets, cfg.count, cfg.subnets, cfg.members, smallMembersLine(w))
	}
	for c := 1; c < len(w.kinds); c++ {
		t.Logf("      background %s", smallKindLine(w, c))
		if st := w.kinds[c].spec.stagger; st.positions > 0 {
			line := st.String()
			switch {
			case st.subset && w.kinds[c].holdRule:
				line += " (under the hold, SMSG_SEG_IGNORE=hold: of each slot and committee one group is forwarded before its decode, the others when they pass it unless one that passed covers them; pq-silver's rank and settle, the fork's WithGroupHold)"
			case st.subset && w.kinds[c].decodeRule:
				line += " (at each node's decode, SMSG_SEG_IGNORE=decode: an ignored aggregate's group is dropped at that node, seacast-lite.md's drop_group, through ExpireMessages)"
			case st.subset && w.kinds[c].seg:
				line += " (not applied here: the kind is SEACAST's, whose nodes forward chunks before they decode)"
			}
			t.Logf("        kind %s, staggered: %s", w.kinds[c].spec.name, line)
		}
	}
	if v.armName == "phase" && len(w.kinds) > 1 {
		scope := "the vote topics only; a background kind's ids are pushed and asked as stock gossipsub's"
		if v.phaseMatch == nil {
			scope = "every topic, the background kinds' too (SMSG_PHASE_ALL)"
		}
		if os.Getenv("SMSG_PHASE_ALL") == "0" {
			scope = "no topic (SMSG_PHASE_ALL=0): every topic's ids, the votes' too, are pushed and asked as stock gossipsub's"
		}
		if w.segFrames > 0 {
			scope = os.Getenv("SMSG_SEG_KINDS") + " only (SMSG_SEG_KINDS); the votes' and the other kinds' ids are pushed and asked as stock gossipsub's"
			if cfg.segVotes {
				scope = os.Getenv("SMSG_SEG_KINDS") + " only (SMSG_SEG_KINDS); the other kinds' ids are pushed and asked as stock gossipsub's"
			}
		}
		if w.segFrames == 0 && cfg.segVotes {
			scope = fmt.Sprintf("the votes only (SMSG_SEG_KINDS=votes), one uncoded chunk each (%.0f B wire mean); the background kinds "+
				"go on seacast-go (SMSG_SG_KINDS) or, if not there, as stock gossipsub's", float64(w.voteWire)/float64(w.voteFrames))
		}
		t.Logf("      phase forwarding and its pull rules: %s", scope)
	}
	if w.segFrames > 0 {
		segMsgs := 0
		for k := range w.msgs {
			if w.kind[k] > 0 && w.kinds[w.kind[k]].seg {
				segMsgs++
			}
		}
		votes := "the votes whole, one frame each"
		if cfg.segVotes {
			votes = fmt.Sprintf("the votes one uncoded chunk each (%.0f B wire mean), arriving with it", float64(w.voteWire)/float64(w.voteFrames))
		}
		if len(cfg.segShapes) == 0 {
			t.Logf("      SEACAST on %s only: %d frames a message (%.0f B wire mean), a message arrives at a node holding %d of them; %s",
				os.Getenv("SMSG_SEG_KINDS"), w.segFrames/segMsgs, float64(w.segWire)/float64(w.segFrames), v.arm.completeAt(), votes)
		} else {
			var kinds []string
			for _, kd := range w.kinds[1:] {
				switch {
				case kd.seg && kd.shape.k > 0:
					kinds = append(kinds, fmt.Sprintf("%s %s (%d frames a message, %.0f B wire mean, arriving at %d)", kd.spec.name, kd.shape,
						kd.msgs/(kd.spec.topics*kd.spec.count*cfg.slots), float64(kd.wire)/float64(kd.msgs), kd.shape.k))
				case kd.seg:
					kinds = append(kinds, fmt.Sprintf("%s the arm's cut (%d frames, arriving at %d)", kd.spec.name, len(v.arm.msgs), v.arm.completeAt()))
				}
			}
			t.Logf("      SEACAST on %s only, a shape per kind (SMSG_SEG_SHAPES): %s; %s", os.Getenv("SMSG_SEG_KINDS"), strings.Join(kinds, "; "), votes)
		}
	}
	if v.t0Degree != nil && !v.wholeScoped {
		// SMSG_SEG_R: what each of SMSG_SEG_KINDS's kinds gets on its topics; a kind whose topics
		// disagree is logged as mixed.
		for _, name := range strings.Split(os.Getenv("SMSG_SEG_KINDS"), ",") {
			pushes := map[string]bool{}
			topics := smallKindTopics(&w, name)
			for _, topic := range topics {
				push := "the node's (SEGMENT_A_PHASE_R, SEGMENT_A_PHASE_R_FAST at a fast relay)"
				if r, ok := v.t0Degree(topic); ok {
					push = fmt.Sprintf("%d", r)
				}
				pushes[push] = true
			}
			push := strings.Join(slices.Sorted(maps.Keys(pushes)), " and ")
			mixed := ""
			if len(pushes) > 1 {
				mixed = " (MIXED: the kind's topics disagree)"
			}
			t.Logf("      SEACAST per kind (SMSG_SEG_R): %s on %d topics, push to %s; the publisher's own first send keeps SEGMENT_A_PHASE_R_SOURCE%s",
				name, len(topics), push, mixed)
		}
	}
	if v.segAsk != nil {
		// SMSG_SEG_ASK: the ask wait each of SMSG_SEG_KINDS's kinds gets on its topics; a kind whose
		// topics disagree is logged as mixed.
		for _, name := range strings.Split(os.Getenv("SMSG_SEG_KINDS"), ",") {
			waits := map[string]bool{}
			topics := smallKindTopics(&w, name)
			for _, topic := range topics {
				wait := os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS") + " ms, the node's (SEGMENT_IWANT_DISCIPLINE_MS)"
				if _, ms, ok := v.segAsk.lookup(topic); ok {
					wait = fmt.Sprintf("%d ms", ms)
				}
				waits[wait] = true
			}
			wait := strings.Join(slices.Sorted(maps.Keys(waits)), " and ")
			mixed := ""
			if len(waits) > 1 {
				mixed = " (MIXED: the kind's topics disagree)"
			}
			t.Logf("      SEACAST per kind (SMSG_SEG_ASK): %s on %d topics, ask wait %s; the promise (SEGMENT_IHAVE_PARK_PROMISE_MS %s) and the last resort's backoff keep theirs%s",
				name, len(topics), wait, os.Getenv("SEGMENT_IHAVE_PARK_PROMISE_MS"), mixed)
		}
	}
	if v.wholeScoped {
		t.Logf("      tier 0+ on %s only: phase forwarding, its pull rules, the whole-message window and paced gossip; the votes and the other kinds as stock gossipsub", os.Getenv("SMSG_T0_KINDS"))
		if v.t0Degree != nil || v.t0Wait != nil {
			for _, name := range strings.Split(os.Getenv("SMSG_T0_KINDS"), ",") {
				// What each of the kind's topics gets; a kind whose topics disagree is logged as mixed.
				pushes, waits := map[string]bool{}, map[string]bool{}
				topics := smallKindTopics(&w, name)
				for _, topic := range topics {
					push := fmt.Sprintf("%d (SEGMENT_WHOLE_PHASE_R)", v.wholePhaseR)
					if v.t0Degree != nil {
						if r, ok := v.t0Degree(topic); ok {
							push = fmt.Sprintf("%d", r)
						}
					}
					wait := os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS") + " (SEGMENT_IWANT_DISCIPLINE_MS)"
					if v.t0Wait != nil {
						if d, ok := v.t0Wait(topic); ok {
							wait = fmt.Sprintf("%d", d.Milliseconds())
						}
					}
					pushes[push], waits[wait] = true, true
				}
				push, wait := strings.Join(slices.Sorted(maps.Keys(pushes)), " and "), strings.Join(slices.Sorted(maps.Keys(waits)), " and ")
				mixed := ""
				if len(pushes) > 1 || len(waits) > 1 {
					mixed = " (MIXED: the kind's topics disagree)"
				}
				t.Logf("      tier 0+ per kind: %s on %d topics, push to %s, ask wait %s ms%s", name, len(topics), push, wait, mixed)
			}
		}
	}
	if v.fast != nil {
		fast := 0
		for i := range n {
			if v.pushDegree(i) == v.fastR {
				fast++
			}
		}
		t.Logf("      relays at the fast push degree %d: %d nodes, node 0 among them if its uplink is (this driver's rule; the line above is the Q6 cell's)", v.fastR, fast)
	}
	rec := smallRecords{arr: make([][]atomic.Int64, n), pub: make([]atomic.Int64, total),
		push: make([]atomic.Int32, total), later: make([]atomic.Int32, total), meshAt: make([]atomic.Int32, total),
		aggSet: make([]atomic.Pointer[[]uint64], total), skipped: make([]atomic.Bool, total)}
	for _, kd := range w.kinds {
		if kd.spec.stagger.subset && (!kd.seg || kd.decodeRule) && rec.subset == nil {
			// Outside the bubbles, shared by every partition's: they hold no channel or timer.
			rec.subset = newSmallSubsetRules(&w, &rec, n)
		}
	}
	for i := range n {
		rec.arr[i] = make([]atomic.Int64, total)
	}

	// The nodes' tracers hold no channel or timer, so they are made here, outside the bubbles, and
	// shared by every partition's steps over the whole network.
	tracers := make([]*recordingTracer, n)
	own := make([]*smallTracer, n)
	w.topicKind = make(map[string]int)
	for c, k := range w.kinds {
		for s := range k.spec.topics {
			w.topicKind[w.kindTopic(c, s)] = c
		}
	}
	order := newSmallOrder(&w, cfg.order, n) // SMSG_ORDER's record, nil without it
	for i := range tracers {
		tracers[i] = newRecordingTracer()
		tracers[i].CountersOnly()
		own[i] = newSmallTracer(&w, rec.arr[i])
		own[i].self, own[i].rec, own[i].mesh, own[i].order = i, &rec, tracers[i], order
	}
	// SMSG_PEER_TRACE=1: each node's log of its peers' lifecycle (peertrace_test.go), also made
	// outside the bubbles.
	pt := newPeerTraces(t, n)
	onHost, pubsubHost := pt.onHost(), failFirstOpen(t, n)
	// SMSG_SEG_HEADER: each node's header stats, one a node, also made outside the bubbles.
	var hdrStats []*pubsub.GroupHeaderStats
	var hdrOpt func(i int) pubsub.Option
	if cfg.hdrKind != "" {
		hdrStats, hdrOpt = smallHeaderOpts(&w, cfg, n)
	}
	rec.hdr = hdrStats
	// SMSG_SEG_IGNORE=hold: each node's hold, its counters made outside the bubbles too.
	var holdOpt func(i int) []pubsub.Option
	if cfg.segIgnore == "hold" {
		if cfg.holdFetch != "" {
			rec.holdFetch = newSmallHoldFetch(cfg.holdFetch, n)
		}
		rec.hold, holdOpt = smallHoldOpts(&w, &rec, n, rec.holdFetch)
	}
	var sg *smallSG // SMSG_SG_KINDS (smallsg_test.go), made once the partitions are known, before any bubble
	perNodeOpts := func(t *testing.T) func(i int) []pubsub.Option {
		return func(i int) []pubsub.Option {
			// No WithRequestObservation: its ledger never expires and no decision reads it.
			opts := []pubsub.Option{pubsub.WithRawTracer(tracers[i]), pubsub.WithRawTracer(own[i]),
				pubsub.WithValidateQueueSize(cfg.validateQueue)}
			opts = append(opts, pt.opts(i)...)
			opts = append(opts, structuredIDOpts()...)
			if hdrOpt != nil {
				opts = append(opts, hdrOpt(i))
			}
			if holdOpt != nil {
				opts = append(opts, holdOpt(i)...)
			}
			opts = append(opts, v.pubsubOpts(t, i)...)
			// After pubsubOpts: WithPhaseTopicDegree needs WithPhaseForwarding applied first.
			if v.t0Degree != nil {
				opts = append(opts, pubsub.WithPhaseTopicDegree(v.t0Degree))
			}
			if v.t0Wait != nil {
				opts = append(opts, pubsub.WithIWantTopicWindow(v.t0Wait))
			}
			if cfg.segVotes && v.haveProject > 0 && len(cfg.segShapes) == 0 {
				// Groups of two shapes: a vote is complete at its one chunk, every other group at
				// the arm's need (after WithHaveDispatchProjection, in pubsubOpts).
				vote := segmentTopic()
				opts = append(opts, pubsub.WithHaveDispatchProjectionNeed(func(topic string) uint32 {
					if strings.HasPrefix(topic, vote) && !strings.Contains(topic, "/smsg_") {
						return 1
					}
					return 0
				}))
			}
			if len(cfg.segShapes) > 0 && v.haveProject > 0 {
				// SMSG_SEG_SHAPES: a shaped kind's group is complete at its own K, a vote under
				// SEACAST at its one chunk, any other group at the arm's need.
				opts = append(opts, pubsub.WithHaveDispatchProjectionNeed(smallProjectionNeed(cfg)))
			}
			// Last: the phase arm's WithGossipSubParams overwrites every parameter, the
			// heartbeat's initial delay with them, so placed before it the per-node heartbeat
			// phase would leave the arm in lockstep (memory harness-mesh-is-latency-biased).
			opts = append(opts, gossipPaceOpts(t, i, p.seed)...)
			if v.wholeScoped && os.Getenv("SEGMENT_GOSSIP_PACE") != "" {
				opts = append(opts, pubsub.WithPacedGossipTopics(v.phaseMatch)) // after WithPacedGossip
			}
			if sg != nil {
				// The node's seacast-go settings, at the phase arm's push degree; its binding starts on the host
				// once the subnets have settled.
				sg.opts(i, v.pushDegree(i), v.uplinks[i])
			}
			return opts
		}
	}
	// SMSG_PARTS=<K>: the nodes in K partitions, each its own bubble, joined by an
	// exchange in windows of SMSG_WINDOW_US (smallParts). Without it, one bubble, as always.
	parts, window := smallParts(t, cfg, v, p)
	if sg = newSmallSG(t, cfg, &w, &rec, own, tracers, n, parts, p.seed); sg != nil {
		sg.order = order
		t.Logf("      %s", sg.kindsLine())
		t.Logf("      %s", sg.stripeLine(v.uplinks))
	}
	var pn *gossipsim.Partitioned
	var partCfg gossipsim.NetworkConfig
	if parts > 0 {
		pn = gossipsim.NewPartitioned(n, parts, window, p.seed)
		partCfg = simNetworkConfig(t, networkConfig{links: meshLinks(t, n, p.rate), edges: meshGraph(t, n),
			latency: simnet.StaticLatency(p.latency), perNodeOpts: perNodeOpts(t), onHost: onHost, pubsubHost: pubsubHost})
	}
	// Shared by every partition: each node's CPU (made in its own bubble), each node's view of its
	// subscriptions, and the counts over every partition's goroutines.
	// SMSG_TIMELINE_MS (smalltimeline_test.go): the slots' traffic and arrivals over time, counted by each node's
	// tracer; set before any bubble runs.
	tl := newSmallTimeline(t, cfg, n, len(w.kinds), parts)
	for i := range own {
		own[i].tl = tl
	}
	if tl != nil && pn != nil {
		partCfg.LinkTap = tl.link // each node's access link, as it carries the packets
	}
	cpus := make([]*smallCPU, n)
	sg.useCPUs(cpus) // seacast-go's gated kinds (the votes, SMSG_VERIFY_KINDS') validate on the same CPUs (smallsgverify_test.go)
	views := make([]smallNodeView, n)
	var foreign atomic.Int64
	released := make([]atomic.Int64, cfg.slots)
	skippedAggs := make([]atomic.Int64, cfg.slots) // staggered aggregates their aggregators did not send
	maxLag := make([]atomic.Int64, cfg.slots)

	// body runs the cell in one bubble (part 0, pn nil), or partition part's share of it. A step over
	// the whole network (a mesh check, a slot's resets and report) is nw.Global, which every
	// partition reaches at the same virtual instant after a settle; partition 0 takes it, and logs
	// what every partition would.
	body := func(t *testing.T, part int) {
		// pubsub's announceRetry sleepers (driver_test.go's runDiffusion has the reason).
		defer func() {
			time.Sleep(announceRetryCeiling)
			synctest.Wait()
		}()
		memPhase("hosts")
		var nw *simNetwork
		var stop func()
		if pn == nil {
			nw, stop = newSimNetwork(t, networkConfig{
				links:       meshLinks(t, n, p.rate),
				edges:       meshGraph(t, n),
				latency:     simnet.StaticLatency(p.latency),
				perNodeOpts: perNodeOpts(t),
				onHost:      onHost,
				pubsubHost:  pubsubHost,
			})
		} else {
			nw, stop = pn.Build(t, part, partCfg)
		}
		var wg sync.WaitGroup
		defer stop()
		defer pt.close(nw.Owns) // the trace's Identify readers, before the hosts close
		defer wg.Wait()

		for i := range n {
			if nw.Owns(i) {
				cpus[i] = newSmallCPU(cfg)
			}
		}
		for c, kd := range w.kinds {
			if !kd.spec.stagger.subset || kd.seg {
				continue
			}
			// ignore=subset on a kind sent whole: each node's validator on the kind's topic.
			for i, ps := range nw.Pubsubs {
				if !nw.Owns(i) {
					continue
				}
				if err := ps.RegisterTopicValidator(w.kindTopic(c, 0), rec.subset[i].validate); err != nil {
					t.Fatal(err)
				}
			}
		}
		if f := rec.holdFetch; f != nil {
			// SMSG_SEG_HOLD_FETCH: each node's pubsub and tracer, for its fetch stop.
			for i, ps := range nw.Pubsubs {
				if nw.Owns(i) {
					f.own[i] = own[i]
					f.ps[i].Store(ps)
				}
			}
		}
		if cfg.segIgnore == "decode" {
			// SMSG_SEG_IGNORE=decode: each node's drop of an aggregate its subset rule ignored at its
			// decode. The tracer judges in the node's event loop, which ExpireMessages waits on, so
			// the drop runs beside it and takes effect at the loop's next turn.
			for i, ps := range nw.Pubsubs {
				if !nw.Owns(i) {
					continue
				}
				r, rule := own[i], rec.subset[i]
				drop := func(k int32) {
					go func() {
						if ps.ExpireMessages(smallMsgIDs(&w, int(k), ps.MessageID)) == nil {
							r.markExpired([]int32{k})
							rule.dropped.Add(1)
						}
					}()
				}
				r.drop.Store(&drop)
			}
		}
		if cfg.verify > 0 {
			for i, ps := range nw.Pubsubs {
				if !nw.Owns(i) {
					continue
				}
				cpus[i].self = nw.Hosts[i].ID()
				for s := range cfg.subnets {
					// One CPU a node, whatever the subnet: its workers are shared.
					if err := ps.RegisterTopicValidator(w.topic(s), cpus[i].validate); err != nil {
						t.Fatal(err)
					}
				}
				for c, kd := range w.kinds {
					if c == 0 || !cfg.verifyKinds[kd.spec.name] {
						continue
					}
					// SMSG_VERIFY_KINDS: the kind's topics on the same CPU, so a kind's checks queue with the votes'.
					for j := range kd.spec.topics {
						if err := ps.RegisterTopicValidator(w.kindTopic(c, j), cpus[i].validate); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
		}
		// A partition's run writes nothing to v, which every partition's bubble shares (partRun).
		var run *q6Run
		if pn == nil {
			var ok bool
			if run, ok = v.setup(t, nw, p).(*q6Run); !ok {
				t.Fatal("the Q6 variant's run is not a q6Run")
			}
		} else {
			run = v.partRun(t, nw)
		}
		defer run.cancel()
		memPhase("settle")
		var meshLine string
		if pn == nil {
			meshLine = run.settle(t, tracers)
		} else {
			meshLine = run.settlePart(t, tracers)
		}
		if nw.Leads() {
			t.Logf("      mesh settled: %s", meshLine)
		}
		memPhase("subnets")
		// The subnets. One subnet of every node is the setup's topic, which every node joined and
		// subscribed to. In any other cell every node cancels that subscription, and every subnet's
		// topic (w.topic) is joined by every node, for fanout, and subscribed to by its members only.
		// Each background kind's topics (w.kindTopic) are joined and subscribed to the same way, kind
		// after kind.
		type nodeSub struct {
			sub  *pubsub.Subscription
			vote bool // the kind's messages are groups (grouped): the drain makes the completion claim
		}
		topics := make([][][]*pubsub.Topic, len(w.kinds)) // [kind][topic][node]
		subsOf := make([][]nodeSub, n)
		first := 0
		if !w.ownTopics {
			topics[0] = append(topics[0], run.topics)
			for i := range n {
				if nw.Owns(i) {
					subsOf[i] = append(subsOf[i], nodeSub{run.subs[i], true})
				}
			}
			first = 1
		} else {
			for i := range n {
				if nw.Owns(i) {
					run.subs[i].Cancel()
				}
			}
		}
		// SMSG_SUB_BATCHES: a batch ends at the topic whose subscriptions bring the (node, topic) pairs
		// done to its share of all of them. Each batch but the last is followed by subGap of virtual
		// time and a wait, so its announcements (an RPC to every peer for each subscription) and the
		// heartbeat's grafts are delivered and acknowledged before the next batch writes its own.
		pairs := 0
		for c, k := range w.kinds {
			from := 0
			if c == 0 {
				from = first
			}
			for s := from; s < len(k.member); s++ {
				for i := range n {
					if k.member[s][i] {
						pairs++
					}
				}
			}
		}
		subbed, batch := 0, 1
		var batchEnds []int
		for c, k := range w.kinds {
			from := 0
			if c == 0 {
				from = first
			}
			for s := from; s < len(k.member); s++ {
				ts := make([]*pubsub.Topic, n)
				for i, ps := range nw.Pubsubs {
					if !nw.Owns(i) {
						continue
					}
					tp, err := ps.Join(w.kindTopic(c, s))
					if err != nil {
						t.Fatal(err)
					}
					ts[i] = tp
					if k.member[s][i] {
						sub, err := tp.Subscribe(pubsub.WithBufferSize(gossipsim.SubscriptionBuffer))
						if err != nil {
							t.Fatal(err)
						}
						subsOf[i] = append(subsOf[i], nodeSub{sub, w.grouped(c)})
						defer sub.Cancel()
						subbed++
					}
				}
				topics[c] = append(topics[c], ts)
				if subbed < pairs && batch < cfg.subBatches && subbed*cfg.subBatches >= batch*pairs {
					time.Sleep(cfg.subGap)
					synctest.Wait()
					batchEnds = append(batchEnds, subbed)
					// a topic larger than a share ends more than one
					for batch < cfg.subBatches && subbed*cfg.subBatches >= batch*pairs {
						batch++
					}
				}
			}
		}
		if cfg.subBatches > 1 && nw.Leads() {
			t.Logf("      subscriptions (SMSG_SUB_BATCHES=%d): %d (node, topic) pairs in %d batches, ending after pairs %v and %d, with %v of virtual time and a wait after each but the last",
				cfg.subBatches, pairs, len(batchEnds)+1, batchEnds, subbed, cfg.subGap)
		}
		if w.multi() {
			// The meshes form again over the members, as JoinAndSubscribe lets them.
			time.Sleep(gossipsim.MeshFormation)
			synctest.Wait()
			for i := range n {
				if nw.Owns(i) {
					views[i] = smallViewOf(nw, w, i)
				}
			}
			nw.Global(func() {
				line, wrong, edges := smallSubnetMeshLine(nw, w, tracers, views)
				t.Logf("      subnets settled: %s", line)
				t.Logf("      peers at the check (K1's cause): %s", smallPeerStateLine(nw, views))
				for _, e := range edges {
					t.Logf("      an edge whose listed peers differ: %s", smallEdgeState(nw, views, e[0], e[1]))
				}
				if pt != nil {
					t.Logf("      peer trace (SMSG_PEER_TRACE): %s", pt.summary(nw.Hosts))
					for _, e := range edges {
						t.Logf("      peer trace of an edge whose listed peers differ: %s", pt.edge(e[0], e[1], nw.Hosts))
					}
				}
				if wrong > 0 {
					t.Errorf("K1: %d (node, topic) pairs where pubsub's view differs from the members, and mesh entries whose peer is not subscribed", wrong)
				}
			})
		}
		if cfg.setupOnly {
			memPhase("teardown")
			if nw.Leads() {
				t.Logf("      setup only (SMSG_SETUP_ONLY): the subnets have settled; no slot runs")
			}
			return
		}
		if sg != nil {
			// SMSG_SG_KINDS: the partition's nodes' bindings start on their hosts, with their links up, and stop
			// before the subscriptions and the hosts do.
			sg.setup(t, nw)
			defer sg.stop(nw)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.slots)*cfg.slot+networkOpTimeout)
		defer cancel()
		// Each node drains each of its subscriptions (arrivals are read at pubsub's delivery, by its
		// tracer), and a receiver that completes a group (holds the need-th distinct frame) says it
		// holds every frame, as the Q6 driver's watch does at completion (SEGMENT_HAVE_COMPLETE, which
		// the decode claim needs). The Q6 driver starts no watch for the publisher, so the publisher
		// of a message makes no such claim for it. A subscription sees only its subnet's frames, so
		// each drain keeps its own record of them. A background kind's message is one frame, with no
		// such claim to make.
		for i := range n {
			for _, ns := range subsOf[i] { // empty for another partition's node
				wg.Add(1)
				go func(i int, ns nodeSub) {
					defer wg.Done()
					smallDrain(ctx, v, w, nw.Pubsubs[i], ns.sub, i, &foreign, ns.vote)
				}(i, ns)
			}
		}

		t0 := time.Now()
		tl.startOf(part, t0)
		// The sharing rule's deadlines (SEGMENT_HOSE_SHARE) count from here, in this bubble, for
		// the nodes this partition runs.
		for i := range cfg.slotBase {
			if nw.Owns(i) {
				cfg.slotBase[i].Store(t0.UnixNano())
			}
		}
		prevUndelivered := 0
		for s := range cfg.slots {
			slotStart := t0.Add(time.Duration(s) * cfg.slot)
			time.Sleep(time.Until(slotStart))
			if sg != nil {
				sg.advance(t, nw, s) // the partition's nodes to the slot, before its releases
			}
			memPhase(fmt.Sprintf("slot%d", s+1))
			// Everything runnable at this instant runs before the counters are read and reset.
			synctest.Wait()
			var base smallSlotStart
			var expBase smallExpired
			nw.Global(func() {
				for _, tr := range tracers {
					tr.ResetCounters()
				}
				for _, r := range own {
					r.take()
					r.resetKinds()
				}
				tl.startSlot(s, slotStart) // where the bytes by kind start over
				for _, c := range cpus {
					c.reset()
				}
				uploadNewWindow(nw)
				hoseNewWindow(nw)
				announceStats.Reset()
				q6Coalesced.Store(0)
				base = smallSlotStart{at: slotStart, link: downlinkBytes(nw), linkUp: uplinkBytes(nw), v05: v05Now(),
					ihaveIgnored: pubsub.IHaveFramesIgnored.Load(), idwIgnored: pubsub.IDontWantFramesIgnored.Load(),
					idwTruncated: pubsub.IDontWantIDsTruncated.Load(),
					offers:       offerOutcomes.totals(), mesh: meshSizes(tracers), wire: takeWireSnap(nw), hdr: hdrTotals(rec.hdr),
					share: shareSnap(cfg, nw)}
				// In the global step: it reads and takes every node's late count (SMSG_EXPIRE, and
				// SMSG_SEG_IGNORE=decode's drops).
				if cfg.expire != nil || cfg.segIgnore != "" {
					expBase = smallExpiredNow(own)
				}
				if s == 0 && v.hose != nil {
					// The network each node's hose reads its own connections through (nwOf): the
					// one setup recorded, or the one the node's partition stored.
					has := 0
					for i := range n {
						if v.nwOf(i) != nil {
							has++
						}
					}
					t.Logf("      hose: %d of %d nodes read their base round trips through their network (SMSG_PARTS: their partition's)", has, n)
				}
			})
			first, last := s*w.perSlot, (s+1)*w.perSlot
			released, maxLag, skippedAggs := &released[s], &maxLag[s], &skippedAggs[s]
			for k := first; k < last; k++ {
				if !nw.Owns(w.pub[k]) {
					continue // another partition publishes it
				}
				wg.Add(1)
				go func(k int) {
					defer wg.Done()
					at := slotStart.Add(w.offset[k])
					timer := time.NewTimer(time.Until(at))
					defer timer.Stop()
					select {
					case <-ctx.Done():
						return
					case <-timer.C:
					}
					if w.hdrFor != nil && w.hdrFor[k] >= 0 {
						return // a header: published with its group's chunks, just before them
					}
					if sl := w.kinds[w.kind[k]].spec.slots; sl != nil && !sl[s+1] {
						rec.skipped[k].Store(true) // slots=: this kind is not sent in this slot
						skippedAggs.Add(1)
						return
					}
					if w.kinds[w.kind[k]].spec.stagger.positions > 0 && !smallAggregate(t, &w, &rec, k, slotStart) {
						skippedAggs.Add(1) // should_broadcast_aggregate: covered, not sent
						return
					}
					pub := w.pub[k]
					rec.pub[k].Store(at.UnixNano()) // the release: delays are read from it
					if w.hdrOf != nil && w.hdrOf[k] >= 0 {
						// The group's header first, as a message of its own (SMSG_SEG_HEADER).
						h := w.hdrOf[k]
						rec.pub[h].Store(at.UnixNano())
						if err := topics[w.kind[h]][w.subnet[h]][pub].Publish(ctx, w.msgs[h][0]); err != nil {
							t.Errorf("message %d, the header of %d: %v", h, k, err)
							return
						}
						released.Add(1)
					}
					if sg != nil && w.kinds[w.kind[k]].sg {
						// SMSG_SG_KINDS: the group goes out through the publisher's seacast-go node.
						if err := sg.publish(ctx, k, pub); err != nil {
							t.Errorf("message %d: %v", k, err)
							return
						}
					} else {
						// Every frame of the message in one batch, as the Q6 driver publishes a group.
						var batch pubsub.MessageBatch
						for _, f := range w.msgs[k] {
							if err := topics[w.kind[k]][w.subnet[k]][pub].AddToBatch(ctx, &batch, f); err != nil {
								t.Errorf("message %d: %v", k, err)
								return
							}
						}
						if err := nw.Pubsubs[pub].PublishBatch(&batch); err != nil {
							t.Errorf("message %d: %v", k, err)
							return
						}
					}
					released.Add(1)
					lag := int64(time.Since(at))
					for {
						m := maxLag.Load()
						if lag <= m || maxLag.CompareAndSwap(m, lag) {
							break
						}
					}
				}(k)
			}
			if cfg.expire != nil {
				// The slot's kinds expire in their deadlines' order, one at a time, so that each
				// expiry's line reads the counters' change of its own.
				order := make([]int, 0, len(cfg.expire))
				for c, dl := range cfg.expire {
					if dl > 0 {
						order = append(order, c)
					}
				}
				sort.SliceStable(order, func(a, b int) bool { return cfg.expire[order[a]] < cfg.expire[order[b]] })
				wg.Add(1)
				go func(s int, slotStart time.Time) {
					defer wg.Done()
					for _, c := range order {
						at := slotStart.Add(cfg.expire[c])
						if d := time.Until(at); d > 0 {
							timer := time.NewTimer(d)
							select {
							case <-ctx.Done():
								timer.Stop()
								return
							case <-timer.C:
							}
						}
						if !smallExpireSlot(t, nw, w, own, s, c, cfg.expire[c]) {
							return
						}
					}
				}(s, slotStart)
			}
			time.Sleep(time.Until(slotStart.Add(cfg.slot)))
			synctest.Wait()
			if sg != nil {
				sg.take(t, nw) // the partition's links and relations, for the slot's line
			}
			nw.Global(func() {
				if r, sk := int(released.Load()), int(skippedAggs.Load()); r+sk != last-first {
					t.Errorf("slot %d: %d of %d messages handed to pubsub by the slot's end, %d aggregates skipped", s+1, r, last-first, sk)
				}
				prevUndelivered = smallSlotReport(t, cfg, v, nw, w, &rec, s, first, last, base, tracers, own, cpus, prevUndelivered,
					time.Duration(maxLag.Load()))
				if sg != nil {
					t.Logf("%s", sg.line(t, s))
					t.Logf("%s", sg.firstLine(s))
					for _, l := range append([]string{sg.custodyLine(s), sg.voteCustodyLine(s), sg.columnsLine(s), sg.aggLine(s)},
						sg.diagLines(s, first, slotStart)...) {
						if l != "" {
							t.Logf("%s", l)
						}
					}
				}
				if order != nil {
					hostIdx := make(map[peer.ID]int, len(nw.Hosts))
					for i, h := range nw.Hosts {
						hostIdx[h.ID()] = i
					}
					idx := func(p peer.ID) int {
						if i, ok := hostIdx[p]; ok {
							return i
						}
						return -1
					}
					t.Logf("%s", order.line(&w, &rec, s, func(c int) string {
						if w.kinds[c].sg {
							return "seacast-go"
						}
						return "the fork"
					}, idx))
					if cfg.orderDump != "" {
						if err := order.dump(cfg.orderDump, &w, &rec, s, idx); err != nil {
							t.Errorf("SMSG_ORDER_DUMP: %v", err)
						}
					}
				}
				if cfg.expire != nil || cfg.segIgnore != "" {
					d := smallExpiredNow(own).minus(expBase)
					t.Logf("expired, slot %d: refused on arrival %d frames (%d data bytes), at validation's end %d; the writer's backstop dropped %d frames and %d ids; delivered after a node's expiry %d",
						s+1, d.refused, d.refusedBytes, d.inValidation, d.writerFrames, d.writerIDs, d.late)
					if d.late > 0 {
						t.Errorf("slot %d: %d frames delivered at a node after their expiry there", s+1, d.late)
					}
				}
				memCheck(t, s+1)
			})
		}
		memPhase("teardown")
		if f := foreign.Load(); f > 0 && nw.Leads() {
			t.Errorf("%d deliveries of messages outside the workload", f)
		}
		cancel()
	}
	if pn == nil {
		synctest.Test(t, func(t *testing.T) { body(t, 0) })
	} else {
		var pw sync.WaitGroup
		for part := range parts {
			pw.Add(1)
			go func() {
				defer pw.Done()
				synctest.Test(t, func(t *testing.T) { body(t, part) })
			}()
		}
		pw.Wait()
		st := pn.Stats()
		t.Logf("      partitions (SMSG_PARTS): %d, window %v: %d windows, %d packets crossed, %d dropped (for a partition that had left), %d due within a window, %d delivered late; each partition's real time waiting at barriers %v",
			parts, window, st.Windows, st.Crossed, st.Dropped, st.Early, st.Late, st.Waited)
		if st.Early != 0 || st.Late != 0 {
			t.Errorf("partitions: %d packets between partitions due within a window, %d delivered late (want 0 and 0)", st.Early, st.Late)
		}
	}
	tl.write(t, &w, &rec, n) // after every bubble has ended
	t.Logf("small messages: wall %v", time.Since(wall).Round(time.Millisecond))
}

// smallExpireIDs is slot s's messages of kind c and their frames' ids: each frame on its
// message's topic (w.kindTopic, the name every node joined), as msgID computes it. It reads no
// node's topic handle: in a partitioned network a partition holds those of its own nodes only.
func smallExpireIDs(w smallWorkload, s, c int, msgID func(*pubsubpb.Message) string) (ids []string, ks []int32) {
	for k := s * w.perSlot; k < (s+1)*w.perSlot; k++ {
		if w.kind[k] != c {
			continue
		}
		ks = append(ks, int32(k)) // lint:ignore uintcast -- k is below the cell's message count.
		ids = append(ids, smallMsgIDs(&w, k, msgID)...)
	}
	return ids, ks
}

// smallMsgIDs is message k's frames' ids, each frame on the message's topic, as msgID computes it.
func smallMsgIDs(w *smallWorkload, k int, msgID func(*pubsubpb.Message) string) []string {
	name := w.kindTopic(w.kind[k], w.subnet[k])
	ids := make([]string, 0, len(w.msgs[k]))
	for _, f := range w.msgs[k] {
		ids = append(ids, msgID(&pubsubpb.Message{Topic: &name, Data: f}))
	}
	return ids
}

// smallExpireSlot puts slot s's messages of kind c past their deadline dl at every node this view
// owns (SMSG_EXPIRE: in a partitioned network each partition expires its own nodes, in its own
// bubble) and logs what that dropped. Their ids are those of the publisher's frames on their
// topics, as the view's first own node computes them (every node's message id function is the
// same). False when the cell is ending.
func smallExpireSlot(t *testing.T, nw *simNetwork, w smallWorkload, own []*smallTracer, s, c int, dl time.Duration) bool {
	first := -1
	for i := range nw.Pubsubs {
		if nw.Owns(i) {
			first = i
			break
		}
	}
	if first < 0 {
		return true // a view with no node of its own: nothing to expire
	}
	ids, ks := smallExpireIDs(w, s, c, nw.Pubsubs[first].MessageID)
	qf, qi := pubsub.ExpiredQueuedFrames.Load(), pubsub.ExpiredQueuedIDs.Load()
	ca, pr := pubsub.ExpiredCached.Load(), pubsub.ExpiredPromises.Load()
	gx, gd := v05Ctr.Expired.Load(), v05Ctr.ExpiredDiscards.Load()
	nodes := 0
	for i, ps := range nw.Pubsubs {
		if !nw.Owns(i) {
			continue
		}
		if err := ps.ExpireMessages(ids); err != nil {
			return false
		}
		own[i].markExpired(ks)
		nodes++
	}
	if nw.Part != nil {
		// The counters are process-wide, and the other partitions expire at the same virtual
		// instant on threads of their own, so a partition's change of them is not its own: the line
		// names its nodes and leaves them out (the readers read no such line). The known answer,
		// "delivered after a node's expiry", is the slot report's, read over every node at once.
		t.Logf("expire, partition %d: slot %d %s at %v: %d messages (%d ids) at %d nodes",
			nw.Part.Index(), s+1, w.kinds[c].spec.name, dl, len(ks), len(ids), nodes)
		return true
	}
	// Under v0.5's expiry a group's own expiry (D′) empties the queues of its frames, offers and
	// asks first: those are its discards, frames and ids together; the queues' counts are what was
	// left after it.
	t.Logf("expire: slot %d %s at %v: %d messages (%d ids) at %d nodes; dropped from the queues %d frames and %d ids, from the caches %d; promises voided %d; v0.5 group expiries %d, their discards %d",
		s+1, w.kinds[c].spec.name, dl, len(ks), len(ids), len(nw.Pubsubs), pubsub.ExpiredQueuedFrames.Load()-qf,
		pubsub.ExpiredQueuedIDs.Load()-qi, pubsub.ExpiredCached.Load()-ca, pubsub.ExpiredPromises.Load()-pr,
		v05Ctr.Expired.Load()-gx, v05Ctr.ExpiredDiscards.Load()-gd)
	return true
}

// smallExpired is what the deadline drop refused or dropped after an expiry (SMSG_EXPIRE).
type smallExpired struct {
	refused, refusedBytes, inValidation, writerFrames, writerIDs int64
	late                                                         int64 // frames delivered at a node after their expiry there
}

// smallExpiredNow reads the counters; own's late deliveries are taken, so a reading is a slot's.
func smallExpiredNow(own []*smallTracer) smallExpired {
	e := smallExpired{refused: pubsub.ExpiredRefused.Load(), refusedBytes: pubsub.ExpiredRefusedBytes.Load(),
		inValidation: pubsub.ExpiredInValidation.Load(), writerFrames: pubsub.ExpiredWriterFrames.Load(),
		writerIDs: pubsub.ExpiredWriterIDs.Load()}
	for _, r := range own {
		e.late += int64(r.takeLate())
	}
	return e
}

func (e smallExpired) minus(b smallExpired) smallExpired {
	return smallExpired{refused: e.refused - b.refused, refusedBytes: e.refusedBytes - b.refusedBytes,
		inValidation: e.inValidation - b.inValidation, writerFrames: e.writerFrames - b.writerFrames,
		writerIDs: e.writerIDs - b.writerIDs, late: e.late}
}

func smallHeartbeatPhase() string {
	if v := os.Getenv("SEGMENT_HEARTBEAT_PHASE"); v != "" {
		return v
	}
	return "random"
}

func smallPublishersName(cfg smallConfig) string {
	switch cfg.fixedPublisher {
	case -1:
		return "uniform"
	case -2:
		return "rotate"
	case -3:
		return "uniform over tier " + cfg.pubTier
	}
	return fmt.Sprintf("node %d", cfg.fixedPublisher)
}

// smallAggsName is the counting set as the header names it: the nodes drawn, or the tier.
func smallAggsName(cfg smallConfig, w smallWorkload) string {
	if cfg.aggTier != "" {
		return fmt.Sprintf("(tier %s, nodes %d-%d)", cfg.aggTier, w.aggs[0], w.aggs[len(w.aggs)-1])
	}
	return fmt.Sprint(w.aggs)
}

// smallOfferedRoots names the bound the offers-not-kept count is at.
func smallOfferedRoots() string {
	if v := os.Getenv("SEGMENT_OFFERED_ROOTS"); v != "" {
		return "SEGMENT_OFFERED_ROOTS=" + v
	}
	return fmt.Sprintf("the fork's %d", pubsub.OfferedRootsPerPeer)
}

// smallQuantiles is the nearest-rank p50, p90, p99 and max of ds, with censored entries ranked
// last; -1 where the rank falls among them.
func smallQuantiles(ds []time.Duration, censored int) (p50, p90, p99, maxD time.Duration) {
	sort.Slice(ds, func(a, b int) bool { return ds[a] < ds[b] })
	all := len(ds) + censored
	q := func(p float64) time.Duration {
		rank := int(math.Ceil(p * float64(all)))
		if rank < 1 {
			rank = 1
		}
		if rank > len(ds) {
			return -1
		}
		return ds[rank-1]
	}
	maxD = -1
	if censored == 0 && len(ds) > 0 {
		maxD = ds[len(ds)-1]
	}
	return q(0.50), q(0.90), q(0.99), maxD
}

func smallMs(d time.Duration) string {
	if d < 0 {
		return "censored"
	}
	return fmt.Sprintf("%.0fms", float64(d)/float64(time.Millisecond))
}

// smallPairs reads the (message, receiver) pairs of the messages k of [first, last) for which
// msgIn(k) holds, over the receivers for which in(i) holds that are members of the message's
// topic, the publisher excluded: the delays from release, the pairs with no delivery yet, the pairs
// delivered by the cutoff (the slot's start plus the kind's cutoff), the messages delivered to every
// such receiver by the cutoff, and the messages read.
func smallPairs(w smallWorkload, rec *smallRecords, first, last, n int, msgIn func(int) bool, in func(int) bool, cutoff int64) (ds []time.Duration, censored, byCutoff, allByCutoff, msgs int) {
	for k := first; k < last; k++ {
		if !msgIn(k) {
			continue
		}
		msgs++
		relAt := rec.pub[k].Load()
		all := true
		for i := range n {
			if i == w.pub[k] || !in(i) || !w.isMember(i, k) {
				continue
			}
			at := rec.arr[i][k].Load()
			if relAt == 0 || at == 0 {
				censored++
				all = false
				continue
			}
			ds = append(ds, time.Duration(at-relAt))
			if at <= cutoff {
				byCutoff++
			} else {
				all = false
			}
		}
		if all {
			allByCutoff++
		}
	}
	return ds, censored, byCutoff, allByCutoff, msgs
}

func smallMedianP99(v []int64) (int64, int64) {
	if len(v) == 0 {
		return 0, 0
	}
	s := append([]int64(nil), v...)
	sort.Slice(s, func(a, b int) bool { return s[a] < s[b] })
	return s[len(s)/2], s[int(math.Ceil(0.99*float64(len(s))))-1]
}

// smallSlotReport reads slot s and returns how many of its aggregator pairs were undelivered at its
// end, which the next slot's report flags: past a breaking point a slot's backlog spills into the
// next one's bytes. Every line reads the votes alone, messages [first, first+votes), except each
// background kind's own lines (smallKindReport) and the byte and limit lines, which count whatever
// moved.
func smallSlotReport(t *testing.T, cfg smallConfig, v *q6Variant, nw *simNetwork, w smallWorkload, rec *smallRecords, s, first, last int,
	base smallSlotStart, tracers []*recordingTracer, own []*smallTracer, cpus []*smallCPU, prevUndelivered int, maxLag time.Duration) int {
	t.Helper()
	n := len(tracers)
	a := w.votes
	vLast := first + a
	tiered := os.Getenv("SEGMENT_TIERS") != ""
	wire := 0
	pubs, byClass := map[int]bool{}, map[string]int{}
	for k := first; k < vLast; k++ {
		for _, f := range w.msgs[k] {
			wire += len(f)
		}
		pubs[w.pub[k]] = true
		byClass[w.class[w.pub[k]]]++
	}
	meshSum := 0
	for _, m := range base.mesh {
		meshSum += m
	}
	from := fmt.Sprintf("%d messages from datacenter nodes", byClass["dc"])
	if tiered {
		parts := []string{}
		for _, c := range w.classes {
			if byClass[c] > 0 {
				parts = append(parts, fmt.Sprintf("%s %d", c, byClass[c]))
			}
		}
		from = "messages by publisher tier: " + strings.Join(parts, ", ")
	}
	t.Logf("=== slot %d/%d: %d messages, %d B wire mean, from %d publishers (%s); release to hand-off at most %v; mesh at the slot's start %s (sum %d)",
		s+1, cfg.slots, a, wire/a, len(pubs), from, maxLag, summariseMesh(base.mesh), meshSum)
	if prevUndelivered > 0 {
		t.Logf("        CARRY-OVER: the previous slot ended with %d aggregator pairs undelivered; any of its traffic still moving is in this slot's bytes", prevUndelivered)
	}
	cutoff := base.at.Add(cfg.deadline).UnixNano()
	undeliveredAgg, delivered := 0, 0
	anySubnet := func(int) bool { return true }
	readIn := func(name string, msgIn func(int) bool, in func(int) bool, agg bool) (pairs, by int) {
		ds, cens, by, allBy, msgs := smallPairs(w, rec, first, vLast, n, msgIn, in, cutoff)
		delivered += len(ds)
		if agg {
			undeliveredAgg = cens
		}
		p50, p90, p99, mx := smallQuantiles(ds, cens)
		pairs = len(ds) + cens
		t.Logf("        %s: %d pairs; from release p50 %s p90 %s p99 %s max %s; by the cutoff (%v after the slot's start) %d/%d (%.4f); undelivered at the slot's end %d; messages at every one by the cutoff %d/%d",
			name, pairs, smallMs(p50), smallMs(p90), smallMs(p99), smallMs(mx), cfg.deadline, by, pairs, float64(by)/float64(max(pairs, 1)), cens, allBy, msgs)
		return pairs, by
	}
	read := func(name string, in func(int) bool, agg bool) (pairs, by int) {
		return readIn(name, anySubnet, in, agg)
	}
	read(fmt.Sprintf("aggregators (%d)", len(w.aggs)), func(i int) bool { return w.isAgg[i] }, true)
	// The votes the aggregators hold by each collection cutoff of a staggered kind (position p
	// collects until its collect + p x step: 4.8, 5.4, 6.0 and 6.6 s under BG=pqspec). A reading
	// only, beside the line above: the share of (aggregator, vote) pairs an aggregator at each
	// position could include, were it any of these nodes.
	for c := 1; c < len(w.kinds); c++ {
		st := w.kinds[c].spec.stagger
		if st.positions == 0 {
			continue
		}
		parts := make([]string, 0, st.positions)
		for pos := range st.positions {
			collect, _ := st.times(w.kinds[c].spec.at, pos)
			ds, cens, by, _, _ := smallPairs(w, rec, first, vLast, n, anySubnet, func(i int) bool { return w.isAgg[i] }, base.at.Add(collect).UnixNano())
			pairs := len(ds) + cens
			parts = append(parts, fmt.Sprintf("%v %d/%d (%.4f)", collect, by, pairs, float64(by)/float64(max(pairs, 1))))
		}
		t.Logf("        aggregators (%d) by the collection cutoffs of kind %s: %s", len(w.aggs), w.kinds[c].spec.name, strings.Join(parts, ", "))
	}
	allPairs, allBy := read(fmt.Sprintf("all nodes (%d)", n), func(int) bool { return true }, false)
	if !w.allMember || cfg.subnets > 1 {
		// Each subnet's own line, over its members; the subnets part the messages, so their pairs
		// sum to the all-node line's (a check on the membership, every slot).
		delivered0 := delivered
		sumPairs, sumBy := 0, 0
		for s := range cfg.subnets {
			members := 0
			for i := range n {
				if w.member[s][i] {
					members++
				}
			}
			p, b := readIn(fmt.Sprintf("subnet %d (%d members)", s, members), func(k int) bool { return w.subnet[k] == s }, func(int) bool { return true }, false)
			sumPairs += p
			sumBy += b
		}
		delivered = delivered0 // the subnet lines count again what the all-node line counted
		if sumPairs != allPairs || sumBy != allBy {
			t.Errorf("slot %d: the subnets' pairs %d (by the cutoff %d), all nodes' %d (%d)", s+1, sumPairs, sumBy, allPairs, allBy)
		}
		// The publishers' sends of their own frames (K3), by whether the publisher is in the message's
		// subnet: a member pushes to its mesh, a node outside to its fanout; later sends answer IWANTs.
		parts := []string{}
		for _, inside := range []bool{true, false} {
			msgs, none, push, later, lo, hi := 0, 0, 0, 0, -1, 0
			for k := first; k < vLast; k++ {
				if w.isMember(w.pub[k], k) != inside {
					continue
				}
				msgs++
				p := int(rec.push[k].Load())
				push += p
				later += int(rec.later[k].Load())
				if p == 0 {
					none++
				}
				if lo < 0 || p < lo {
					lo = p
				}
				hi = max(hi, p)
			}
			name := map[bool]string{true: "publisher in the subnet (mesh)", false: "publisher outside it (fanout)"}[inside]
			parts = append(parts, fmt.Sprintf("%s %d messages, frames pushed at the release %d (%.2f a message, min %d, max %d), messages with none %d, frames sent later %d",
				name, msgs, push, float64(push)/float64(max(msgs, 1)), max(lo, 0), hi, none, later))
		}
		t.Logf("        own sends: %s", strings.Join(parts, "; "))
	}
	if tiered {
		// Each tier's own line; the tiers part the nodes, so their pairs and their pairs by the
		// cutoff sum to the all-node line's (a check on the classes, every slot).
		sumPairs, sumBy := 0, 0
		for _, c := range w.classes {
			size := 0
			for i := range n {
				if w.class[i] == c {
					size++
				}
			}
			p, b := read(fmt.Sprintf("tier %s (%d)", c, size), func(i int) bool { return w.class[i] == c }, false)
			sumPairs += p
			sumBy += b
		}
		if sumPairs != allPairs || sumBy != allBy {
			t.Errorf("slot %d: the tiers' pairs %d (by the cutoff %d), all nodes' %d (%d)", s+1, sumPairs, sumBy, allPairs, allBy)
		}
	}
	if delivered == 0 {
		t.Errorf("slot %d: no pair delivered", s+1)
	}
	for c := 1; c < len(w.kinds); c++ {
		smallKindReport(t, w, rec, s, first, c, base.at, n)
	}
	smallNodeReadyReport(t, w, rec, first, base.at, n)
	// Earlier slots' votes delivered during this slot (the validations' identity, K5, counts votes).
	carried := 0
	startNano := base.at.UnixNano()
	for k := 0; k < first; k++ {
		if !w.isVote(k) {
			continue
		}
		for i := range n {
			if at := rec.arr[i][k].Load(); at >= startNano {
				carried++
			}
		}
	}
	if carried > 0 {
		t.Logf("        CARRY-OVER: %d first deliveries in this slot were of earlier slots' messages", carried)
	}

	// Bytes per node class, over the slot's 12 s window: whatever moved in it, an earlier slot's
	// duplicates or answers included (the carry-over lines count only first deliveries). Received:
	// data is the payload of every rpc.Publish (pushes and answers alike, duplicates included),
	// control the protobuf size of every control message, link rx what each downlink took in (every
	// protocol and framing). Sent: what each node's writer wrote (the fork's upload counters, at the
	// write: a frame cancelled at dispatch is not in it).
	linkNow, upNow := downlinkBytes(nw), uplinkBytes(nw)
	// voteRx is the ratio's numerator: the data received, which with a background is the votes' alone
	// (the tracer's bytes by kind); every other figure of the line counts every kind.
	type row struct{ dataRx, voteRx, ctrlRx, link, linkUp, written, dups, idw, frames []int64 }
	classes := map[string]*row{}
	for _, c := range w.classes {
		classes[c] = &row{}
	}
	totFrames, totDrops, totIDW, totAns, undeliverable := 0, 0, 0, int64(0), 0
	traced := wireTraced{data: make([]int64, n), ctrl: make([]int64, n), frames: make([]int64, n)}
	for i, tr := range tracers {
		dups, _, rx, _ := tr.Counts()
		c := tr.ControlSeen()
		drops, undel := tr.Losses()
		frames, _ := tr.RecvFrames()
		up := nw.Pubsubs[i].UploadStats()
		totFrames += frames
		totDrops += drops
		undeliverable += undel
		totIDW += c.IdontwantSent
		totAns += up.AnswerFrames
		r := classes[w.class[i]]
		r.dataRx, r.ctrlRx = append(r.dataRx, int64(rx)), append(r.ctrlRx, int64(c.BytesRecv))
		voteRx := int64(rx)
		if len(w.kinds) > 1 {
			voteRx = own[i].rxKind[0].Load()
		}
		r.voteRx = append(r.voteRx, voteRx)
		traced.data[i], traced.ctrl[i], traced.frames[i] = int64(rx), int64(c.BytesRecv), int64(frames)
		r.link = append(r.link, int64(linkNow[i]-base.link[i])) // lint:ignore uintcast -- a slot's bytes on one downlink.
		if len(upNow) == n && len(base.linkUp) == n {
			r.linkUp = append(r.linkUp, int64(upNow[i]-base.linkUp[i])) // lint:ignore uintcast -- a slot's bytes on one uplink.
		}
		r.written = append(r.written, up.AllBytes)
		r.dups, r.idw, r.frames = append(r.dups, int64(dups)), append(r.idw, int64(c.IdontwantSent)), append(r.frames, int64(frames))
	}
	meanWire := float64(wire) / float64(a)
	for _, name := range w.classes {
		r := classes[name]
		if len(r.dataRx) == 0 {
			continue
		}
		dr50, dr99 := smallMedianP99(r.dataRx)
		cr50, cr99 := smallMedianP99(r.ctrlRx)
		l50, l99 := smallMedianP99(r.link)
		w50, w99 := smallMedianP99(r.written)
		du50, _ := smallMedianP99(r.dups)
		id50, _ := smallMedianP99(r.idw)
		f50, _ := smallMedianP99(r.frames)
		vr50, _ := smallMedianP99(r.voteRx)
		t.Logf("        bytes [%s %d] per node p50/p99: received data %d/%d, control %d/%d, link %d/%d; written %d/%d; data received over %d x %.0f B (duplicates included) p50 %.2f; frames received p50 %d; duplicates p50 %d, IDONTWANT sent p50 %d",
			name, len(r.dataRx), dr50, dr99, cr50, cr99, l50, l99, w50, w99, a, meanWire, float64(vr50)/(float64(a)*meanWire), f50, du50, id50)
		set := []int{}
		for i := range n {
			if w.class[i] == name {
				set = append(set, i)
			}
		}
		if l := uploadLine(nw, name, set); l != "" {
			t.Logf("        %s", l)
		}
		if len(r.linkUp) > 0 {
			// The same for every arm: what each uplink carried in the slot's window, every protocol and
			// framing included (pq-orbit's D1 compares upload across code bases on this line).
			u50, u99 := smallMedianP99(r.linkUp)
			t.Logf("        link tx [%s %d] per node p50/p99: %d/%d B (uplink bytes less drops, over the slot's window)", name, len(r.linkUp), u50, u99)
		}
		// Each node's own totals first (data: pushes and answers; control: every control kind and
		// the rest of the write), then each kind's p99 on its own: the tails of different kinds can
		// come from different nodes, so the kinds' figures neither sum nor give the totals' tails.
		var dataW, ctrlW, push, ans, ihave, iwant, idw, gp, other []int64
		for _, i := range set {
			u := nw.Pubsubs[i].UploadStats()
			dataW = append(dataW, u.PushBytes+u.AnswerBytes)
			ctrlW = append(ctrlW, u.IHaveBytes+u.IWantBytes+u.IDontWantBytes+u.GraftPruneBytes+u.OtherBytes)
			push, ans, ihave, iwant = append(push, u.PushBytes), append(ans, u.AnswerBytes), append(ihave, u.IHaveBytes), append(iwant, u.IWantBytes)
			idw, gp, other = append(idw, u.IDontWantBytes), append(gp, u.GraftPruneBytes), append(other, u.OtherBytes)
		}
		d50, d99 := smallMedianP99(dataW)
		c50, c99 := smallMedianP99(ctrlW)
		_, p99push := smallMedianP99(push)
		_, p99ans := smallMedianP99(ans)
		_, p99ihave := smallMedianP99(ihave)
		_, p99iwant := smallMedianP99(iwant)
		_, p99idw := smallMedianP99(idw)
		_, p99gp := smallMedianP99(gp)
		_, p99other := smallMedianP99(other)
		t.Logf("        written [%s] per node p50/p99 of its own totals: data (push + answers; each frame's whole publish field, topic and tags included, where received data is the payload alone) %d/%d, control (IHAVE + IWANT + IDONTWANT/HAVE + GRAFT/PRUNE + other) %d/%d; each kind's p99 on its own (they neither sum nor give the totals' tails, as the upload line's medians do not sum to its total): push %d, answers %d, IHAVE %d, IWANT %d, IDONTWANT/HAVE %d, GRAFT/PRUNE %d, other %d",
			name, d50, d99, c50, c99, p99push, p99ans, p99ihave, p99iwant, p99idw, p99gp, p99other)
	}
	if len(w.kinds) > 1 {
		smallKindBytes(t, w, rec, own, tracers, first, last)
	}
	oneForward := fmt.Sprintf("the mesh's one-forward count, sum of mesh sizes - (n - 1) = %d", meshSum-(n-1))
	if w.multi() {
		// The tracer's mesh sizes are over every topic, and a message reaches only its subnet.
		oneForward = "no one-forward count: the mesh sizes are over every subnet's topic"
	}
	t.Logf("        data frames received per message %.2f, answers written per message %.2f (%s); IDONTWANT sent per message %.2f; RPCs dropped at the outbound queue or otherwise %d",
		float64(totFrames)/float64(a), float64(totAns)/float64(a), oneForward, float64(totIDW)/float64(a), totDrops)
	wireReport(t, nw, w, base.wire, traced)
	if undeliverable > 0 {
		t.Errorf("slot %d: %d deliveries dropped at a full subscription buffer: the drain fell behind", s+1, undeliverable)
	}

	// The limits: what each refused this slot.
	hoseTimeouts, hoseNodes := int64(0), 0
	for _, ps := range nw.Pubsubs {
		if hs, ok := ps.HoseStats(); ok {
			hoseTimeouts += hs.Timeouts
			hoseNodes++
		}
	}
	offers := offerOutcomes.totals()
	limits := fmt.Sprintf("limits this slot: IHAVE-bearing frames ignored at the per-heartbeat limits %d; IDONTWANT frames ignored at the per-heartbeat limit %d, IDONTWANT ids skipped past the per-frame limit %d (announced ids left unasked at the IHAVE length allowance are not counted)",
		pubsub.IHaveFramesIgnored.Load()-base.ihaveIgnored, pubsub.IDontWantFramesIgnored.Load()-base.idwIgnored, pubsub.IDontWantIDsTruncated.Load()-base.idwTruncated)
	if hoseNodes > 0 {
		limits += fmt.Sprintf("; hose slots freed by timeout %d", hoseTimeouts)
	}
	if os.Getenv("SEGMENT_OFFER_REFUSALS") != "" {
		limits += fmt.Sprintf("; offer table recorded %d, refused at the per-peer bound %d, at the per-id bound %d",
			offers[pubsub.OfferRecorded]-base.offers[pubsub.OfferRecorded], offers[pubsub.OfferRefusedPeerBound]-base.offers[pubsub.OfferRefusedPeerBound],
			offers[pubsub.OfferRefusedIDBound]-base.offers[pubsub.OfferRefusedIDBound])
	}
	t.Logf("        %s", limits)
	smallShareReport(t, cfg, nw, w, base.share, s)
	t.Logf("        %s", announceStats.Line())
	if os.Getenv("SEGMENT_CONTROL_COALESCE") != "" {
		t.Logf("        control coalescing this slot: %d control RPCs folded into one already queued", q6Coalesced.Load())
	}
	if rec.hdr != nil {
		var d [5]int64
		now := hdrTotals(rec.hdr)
		for j := range d {
			d[j] = now[j] - base.hdr[j]
		}
		t.Logf("        group headers this slot (SMSG_SEG_HEADER %s): forwarded on the header's topic %d, sent ahead of a chunk %d, left out as known to the peer %d, chunks sent with no header held %d, chunks held for their header %d",
			os.Getenv("SMSG_SEG_HEADER"), d[0], d[1], d[2], d[3], d[4])
		if d[3] > 0 {
			t.Errorf("slot %d: %d chunks sent with no header held: a chunk is held until its header arrives", s+1, d[3])
		}
	}
	if os.Getenv("SEGMENT_V05") != "" {
		now := v05Now()
		t.Logf("        %s", base.v05.line(now))
		t.Logf("        offers not kept, their announcer at the groups a connection keeps (%s): %d", smallOfferedRoots(), now.rootsFull-base.v05.rootsFull)
	}
	if v.segAsk != nil {
		// Since the last report: lookups of each kind's own wait, and of the node's on the other
		// scoped topics (the counts are reset here, so each slot's line is its own).
		var parts []string
		for i, e := range v.segAsk.entries {
			parts = append(parts, fmt.Sprintf("%s %d (%d ms)", e.name, v.segAsk.own[i].Swap(0), e.n))
		}
		t.Logf("        ask waits this slot (SMSG_SEG_ASK): ids looked up for an ask under their kind's own wait: %s; under the node's (SEGMENT_IWANT_DISCIPLINE_MS %s ms) on the other SEACAST topics: %d",
			strings.Join(parts, ", "), os.Getenv("SEGMENT_IWANT_DISCIPLINE_MS"), v.segAsk.node.Swap(0))
	}
	reasons := map[string]int{}
	for _, r := range own {
		for k, c := range r.take() {
			reasons[k] += c
		}
	}
	if len(reasons) > 0 {
		keys := make([]string, 0, len(reasons))
		for k := range reasons {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s %d", k, reasons[k]))
		}
		t.Logf("        rejected messages: %s", strings.Join(parts, ", "))
	}
	if cfg.verify > 0 {
		var busy []float64
		var waits []time.Duration
		calls := 0
		nodeMaxWait := time.Duration(0)
		for _, c := range cpus {
			b, k, ws := c.reset()
			busy = append(busy, float64(b)/float64(cfg.slot)/float64(cfg.workers))
			waits = append(waits, ws...)
			calls += k
			for _, x := range ws {
				nodeMaxWait = max(nodeMaxWait, x)
			}
		}
		sort.Float64s(busy)
		if len(waits) == 0 {
			t.Logf("        cpu: %v a message on %d workers; no validations", cfg.verify, cfg.workers)
		} else {
			w50, _, w99, _ := smallQuantiles(waits, 0)
			t.Logf("        cpu: %v a message on %d workers, own messages free; %d validations; busy share of the %v slot p50 %.4f max %.4f; wait for a worker over all validations p50 %v p99 %v, longest %v (pubsub's own queue and throttle are before this wait, their refusals among the rejected)",
				cfg.verify, cfg.workers, calls, cfg.slot, busy[len(busy)/2], busy[len(busy)-1], w50, w99, nodeMaxWait)
		}
	}
	return undeliveredAgg
}

// smallKindReport reads background kind c's messages of slot s over their topics' members, by the
// kind's cutoff: one line over every member, then one per tier, whose pairs sum to it (checked). The
// first line counts the messages whose publisher is a member of their topic, which does not receive
// its own (known answer B2: pairs = count x the (node, topic) memberships - those messages). The lines
// do not take the vote lines' form ("tier <name> (<size>): ..."), which the readers parse.
func smallKindReport(t *testing.T, w smallWorkload, rec *smallRecords, s, first, c int, slotStart time.Time, n int) {
	t.Helper()
	k := w.kinds[c]
	kFirst := first + k.first
	kLast := kFirst + k.spec.topics*k.spec.count
	cutoff := slotStart.Add(k.spec.cutoff).UnixNano()
	pubs, byClass := map[int]bool{}, map[string]int{}
	ownIn, skipped := 0, 0
	for x := kFirst; x < kLast; x++ {
		if rec.skipped[x].Load() {
			skipped++ // staggered, and its aggregator sent nothing: no pairs, no publisher
			continue
		}
		pubs[w.pub[x]] = true
		byClass[w.class[w.pub[x]]]++
		if w.isMember(w.pub[x], x) {
			ownIn++
		}
	}
	parts := []string{}
	for _, name := range w.classes {
		if byClass[name] > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", name, byClass[name]))
		}
	}
	anyMsg := func(x int) bool { return !rec.skipped[x].Load() }
	read := func(in func(int) bool) (pairs, by int, line string) {
		ds, cens, by, allBy, msgs := smallPairs(w, rec, kFirst, kLast, n, anyMsg, in, cutoff)
		p50, p90, p99, mx := smallQuantiles(ds, cens)
		pairs = len(ds) + cens
		return pairs, by, fmt.Sprintf("%d pairs; from release p50 %s p90 %s p99 %s max %s; by the cutoff (%v after the slot's start) %d/%d (%.4f); undelivered at the slot's end %d; messages at every member by the cutoff %d/%d",
			pairs, smallMs(p50), smallMs(p90), smallMs(p99), smallMs(mx), k.spec.cutoff, by, pairs, float64(by)/float64(max(pairs, 1)), cens, allBy, msgs)
	}
	allPairs, allBy, line := read(func(int) bool { return true })
	staggered := k.spec.stagger.positions > 0
	if staggered {
		smallStaggerReport(t, &w, rec, rec.subset, kFirst, kLast)
	}
	t.Logf("        kind %s, all members: %d messages from %d publishers (by tier: %s), whose publisher is a member of its topic %d; %s",
		k.spec.name, kLast-kFirst-skipped, len(pubs), strings.Join(parts, ", "), ownIn, line)
	var votePairs, voteBy int
	if staggered {
		var vline string
		votePairs, voteBy, vline = smallVoteCover(&w, rec, kFirst, kLast, n, cutoff, func(int) bool { return true })
		t.Logf("        kind %s, votes, all members: %s", k.spec.name, vline)
	}
	if os.Getenv("SEGMENT_TIERS") == "" {
		return
	}
	sumPairs, sumBy, sumVP, sumVB := 0, 0, 0, 0
	for _, name := range w.classes {
		inTier := func(i int) bool { return w.class[i] == name }
		p, b, line := read(inTier)
		sumPairs += p
		sumBy += b
		t.Logf("        kind %s, tier %s: %s", k.spec.name, name, line)
		if staggered {
			vp, vb, vline := smallVoteCover(&w, rec, kFirst, kLast, n, cutoff, inTier)
			sumVP += vp
			sumVB += vb
			t.Logf("        kind %s, votes, tier %s: %s", k.spec.name, name, vline)
		}
	}
	if sumPairs != allPairs || sumBy != allBy {
		t.Errorf("slot %d, kind %s: the tiers' pairs %d (by the cutoff %d), all members' %d (%d)", s+1, k.spec.name, sumPairs, sumBy, allPairs, allBy)
	}
	if sumVP != votePairs || sumVB != voteBy {
		t.Errorf("slot %d, kind %s: the tiers' vote pairs %d (by the cutoff %d), all members' %d (%d)", s+1, k.spec.name, sumVP, sumVB, votePairs, voteBy)
	}
	smallKindOwnSends(t, w, rec, kFirst, kLast, k.spec.name)
}

// smallKindBytes prints each tier's data bytes by kind over the slot, from its start to the report
// (4b's piece 3), since the byte lines above count every kind together. Received is every
// rpc.Publish's data, duplicates included; queued is every one handed to the node's writers, a
// relay's forwards and answers included and a frame the writer later cancels too. It reads known
// answer B4: a node's data received of a kind is at least what its deliveries of this slot's
// messages [first, last) of that kind took, its own messages excluded. A delivery takes its need
// distinct frames, each at least the message's smallest frame, and every one of them was received
// after the release, so after the counters' reset at the slot's start. Duplicates, and an earlier
// slot's messages delivered in this one, only add. The kinds' received bytes sum to the recording
// tracer's data received at every node, both reset at the same instant, unless a topic is outside
// the workload.
func smallKindBytes(t *testing.T, w smallWorkload, rec *smallRecords, own []*smallTracer, tracers []*recordingTracer, first, last int) {
	t.Helper()
	n, nk := len(tracers), len(w.kinds)
	want := make([][]int64, n)
	sumOff := 0
	for i := range n {
		want[i] = make([]int64, nk)
		for k := first; k < last; k++ {
			if w.pub[k] == i || rec.arr[i][k].Load() == 0 {
				continue
			}
			m := len(w.msgs[k][0])
			for _, f := range w.msgs[k] {
				m = min(m, len(f))
			}
			want[i][w.kind[k]] += int64(w.need[k] * m)
		}
		_, _, rx, _ := tracers[i].Counts()
		var sum int64
		for c := range nk {
			sum += own[i].rxKind[c].Load()
		}
		if sum != int64(rx) {
			sumOff++
		}
	}
	t.Logf("        bytes by kind (received: every rpc.Publish's data, duplicates included; queued: handed to the writers, cancelled frames included): nodes whose kinds' received data differs from their data received %d", sumOff)
	for _, name := range w.classes {
		parts := []string{}
		for c, k := range w.kinds {
			var rx, tx, ratio []int64
			short := 0
			for i := range n {
				if w.class[i] != name {
					continue
				}
				got := own[i].rxKind[c].Load()
				rx, tx = append(rx, got), append(tx, own[i].txKind[c].Load())
				if want[i][c] > 0 {
					ratio = append(ratio, got*1000/want[i][c])
				}
				if got < want[i][c] {
					short++
				}
			}
			r50, r99 := smallMedianP99(rx)
			t50, t99 := smallMedianP99(tx)
			q50, _ := smallMedianP99(ratio)
			parts = append(parts, fmt.Sprintf("%s received %d/%d (nodes with deliveries %d, received over them p50 %.2f, nodes below them %d), queued %d/%d",
				k.spec.name, r50, r99, len(ratio), float64(q50)/1000, short, t50, t99))
		}
		t.Logf("        bytes by kind [%s] per node p50/p99: %s", name, strings.Join(parts, "; "))
	}
}

// smallKindOwnSends prints a kind's publishers' sends of their own messages, by whether the publisher
// is a member of the message's topic. A member pushes at the release to its mesh; known answer B3 is
// that the push equals the publisher's mesh at it, in every arm, where SEACAST is on the vote topics
// only. A node outside pushes to its fanout. Later sends answer IWANTs.
func smallKindOwnSends(t *testing.T, w smallWorkload, rec *smallRecords, kFirst, kLast int, name string) {
	t.Helper()
	parts := []string{}
	for _, inside := range []bool{true, false} {
		msgs, none, push, later, whole, lo, hi := 0, 0, 0, 0, 0, -1, 0
		for k := kFirst; k < kLast; k++ {
			if w.isMember(w.pub[k], k) != inside || rec.skipped[k].Load() {
				continue
			}
			msgs++
			p := int(rec.push[k].Load())
			push += p
			later += int(rec.later[k].Load())
			if p == 0 {
				none++
			} else if int(rec.meshAt[k].Load())-1 == p {
				whole++
			}
			if lo < 0 || p < lo {
				lo = p
			}
			hi = max(hi, p)
		}
		if msgs == 0 {
			continue
		}
		where := "publisher outside its topic (fanout)"
		if inside {
			where = fmt.Sprintf("publisher in its topic (mesh), of the pushed equal to its mesh at the push %d/%d,", whole, msgs-none)
		}
		parts = append(parts, fmt.Sprintf("%s %d messages, frames pushed at the release %d (%.2f a message, min %d, max %d), messages with none %d, frames sent later %d",
			where, msgs, push, float64(push)/float64(msgs), max(lo, 0), hi, none, later))
	}
	t.Logf("        kind %s, own sends: %s", name, strings.Join(parts, "; "))
}

// TestSmallCPUQueue is the verification queue's known answer: B validations arriving at once on w
// workers at c each end ceil(B/w)·c after they arrive, the last having waited (ceil(B/w)-1)·c, and
// the CPU counts B·c busy; a node's own message passes at once and is not counted.
func TestSmallCPUQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const b, w, c = 10, 4, 3 * time.Millisecond
		cpu := newSmallCPUs(1, smallConfig{verify: c, workers: w})[0]
		cpu.self = "me"
		start := time.Now()
		if r := cpu.validate(context.Background(), "me", nil); r != pubsub.ValidationAccept || time.Since(start) != 0 {
			t.Errorf("own message: %v after %v, want accepted at once", r, time.Since(start))
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		var last time.Duration
		for range b {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if r := cpu.validate(context.Background(), "other", nil); r != pubsub.ValidationAccept {
					t.Errorf("validation result %v", r)
				}
				mu.Lock()
				last = max(last, time.Since(start))
				mu.Unlock()
			}()
		}
		wg.Wait()
		rounds := (b + w - 1) / w
		if want := time.Duration(rounds) * c; last != want {
			t.Errorf("last validation ended %v after the burst, want %v", last, want)
		}
		busy, calls, waits := cpu.reset()
		if busy != b*c || calls != b {
			t.Errorf("busy %v over %d calls, want %v over %d", busy, calls, b*c, b)
		}
		sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
		if want := time.Duration(rounds-1) * c; waits[len(waits)-1] != want {
			t.Errorf("longest wait %v, want %v", waits[len(waits)-1], want)
		}
	})
}

// TestSmallSegKinds is SMSG_SEG_KINDS' known answer on topics and ids. A seg kind's
// topic carries the vote topics' prefix, so the structured ids apply to its frames; the match
// takes its topics and no other kind's; only its messages are groups. A whole vote, also under
// that prefix, keeps Prysm's id, since it has no segment prefix. The control: with no seg kind,
// the votes are the groups, as in the sc arms.
func TestSmallSegKinds(t *testing.T) {
	cfg := smallConfig{bg: []smallKindSpec{{name: "blk"}, {name: "agg"}}}
	w := smallWorkload{ownTopics: true, segFrames: 34,
		kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: cfg.bg[0]}, {spec: cfg.bg[1], seg: true}}}
	match := smallKindMatch(t, cfg, "agg", "SMSG_SEG_KINDS")
	for c, want := range []bool{false, false, true} {
		for s := range 2 {
			topic := w.kindTopic(c, s)
			if match(topic) != want || w.grouped(c) != want {
				t.Errorf("kind %d topic %s: matched %v, grouped %v, want %v", c, topic, match(topic), w.grouped(c), want)
			}
			if under := strings.HasPrefix(topic, segmentTopic()); under != (c != 1) {
				t.Errorf("kind %d topic %s: under the vote prefix %v", c, topic, under)
			}
		}
	}
	root := make([]byte, 32)
	id := structuredMsgID(root)
	topic := w.kindTopic(0, 0)
	vote := &pubsubpb.Message{Topic: &topic, Data: wholeArm(t, gossipsim.HighEntropyPayload(2548, 1)).msgs[0]}
	if got, want := id(vote), p2p.MsgID(root, vote); got != want {
		t.Errorf("a whole vote's id is %d bytes, want Prysm's %d", len(got), len(want))
	}
	// Votes among SMSG_SEG_KINDS (votes,agg): the votes and agg grouped and matched, blk neither.
	w.kinds[0].seg = true
	both := smallSegVoteMatch(match)
	for c, want := range []bool{true, false, true} {
		for s := range 2 {
			if topic := w.kindTopic(c, s); both(topic) != want || w.grouped(c) != want {
				t.Errorf("votes,agg: kind %d topic %s: matched %v, grouped %v, want %v", c, topic, both(topic), w.grouped(c), want)
			}
		}
	}
	w.ownTopics = false // one vote topic: segmentTopic itself
	if topic := w.kindTopic(0, 0); !both(topic) {
		t.Errorf("votes,agg: the single vote topic %s is not matched", topic)
	}
	w.kinds[0].seg, w.ownTopics = false, true
	w.segFrames = 0
	if !w.grouped(0) || w.grouped(2) {
		t.Errorf("no seg kind: votes grouped %v, agg grouped %v; want the votes only", w.grouped(0), w.grouped(2))
	}
}

// TestSmallExpireIDs is the expiry's ids (SMSG_EXPIRE, smallExpireIDs) on two slots of two votes
// on two subnets and one background message of two frames: a slot's messages of the kind, each
// frame's id on its message's own topic (w.kindTopic), whoever published it. The ids read no topic
// handle: under SMSG_PARTS a partition holds its own nodes' only, and reading the publisher's made
// every drop cell of sm-t0b100 panic (2026-11-28).
func TestSmallExpireIDs(t *testing.T) {
	w := smallWorkload{ownTopics: true, perSlot: 3,
		kinds:  []smallKind{{spec: smallKindSpec{name: "votes", topics: 2}}, {spec: smallKindSpec{name: "agg", topics: 1, count: 1}, first: 2}},
		kind:   []int{0, 0, 1, 0, 0, 1},
		subnet: []int{0, 1, 0, 0, 1, 0},
		pub:    []int{3, 7, 5, 6, 2, 9}, // publishers in every partition of eight: none is read
		msgs: [][][]byte{{[]byte("v0")}, {[]byte("v1")}, {[]byte("a0x"), []byte("a0y")},
			{[]byte("v2")}, {[]byte("v3")}, {[]byte("a1x"), []byte("a1y")}}}
	id := func(m *pubsubpb.Message) string { return m.GetTopic() + "|" + string(m.GetData()) }
	ids, ks := smallExpireIDs(w, 1, 1, id)
	agg := w.kindTopic(1, 0)
	if want := []string{agg + "|a1x", agg + "|a1y"}; !slices.Equal(ids, want) || !slices.Equal(ks, []int32{5}) {
		t.Errorf("slot 2 agg: ids %q, messages %v; want %q and [5]", ids, ks, want)
	}
	ids, ks = smallExpireIDs(w, 0, 0, id)
	if want := []string{w.kindTopic(0, 0) + "|v0", w.kindTopic(0, 1) + "|v1"}; !slices.Equal(ids, want) || !slices.Equal(ks, []int32{0, 1}) {
		t.Errorf("slot 1 votes: ids %q, messages %v; want %q and [0 1]", ids, ks, want)
	}
	if w.kindTopic(0, 0) == w.kindTopic(0, 1) || w.kindTopic(0, 0) == agg {
		t.Error("the control: the topics must differ, or the ids would not show which one was used")
	}
}

// TestSmallSegHeaders is SMSG_SEG_HEADER's known answer on the pairing and the ids, on
// two slots of two votes, two groups of three frames and two headers. Slot by slot, the m-th group
// gets the m-th header, which takes the group's publisher and release. Every frame of a group maps
// to its header's id and nothing else maps: no vote, no header (the control). The header topic is
// the header kind's alone.
func TestSmallSegHeaders(t *testing.T) {
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	w := smallWorkload{ownTopics: true, perSlot: 6, kinds: []smallKind{
		{spec: smallKindSpec{name: "votes"}, seg: true}, // the votes under SEACAST too (sp): not paired
		{spec: smallKindSpec{name: "agg", topics: 1, count: 2}, first: 2, seg: true},
		{spec: smallKindSpec{name: "hdr", topics: 1, count: 2}, first: 4}}}
	for k := range 2 * w.perSlot {
		c := k % w.perSlot / 2
		frames := [][]byte{fmt.Appendf(nil, "message %d frame 0", k)}
		for c == 1 && len(frames) < 3 {
			frames = append(frames, fmt.Appendf(nil, "message %d frame %d", k, len(frames)))
		}
		w.msgs, w.kind, w.subnet = append(w.msgs, frames), append(w.kind, c), append(w.subnet, 0)
		w.pub, w.offset = append(w.pub, 10+k), append(w.offset, time.Duration(k)*time.Millisecond)
	}
	w.pairHeaders("hdr", "agg")
	for k := range w.msgs {
		wantOf, wantFor := -1, -1
		switch w.kind[k] {
		case 1:
			wantOf = k + 2
		case 2:
			wantFor = k - 2
			if w.pub[k] != 10+wantFor || w.offset[k] != time.Duration(wantFor)*time.Millisecond {
				t.Errorf("header %d: publisher %d, release %v; want its group's, %d and %v", k, w.pub[k], w.offset[k], 10+wantFor, time.Duration(wantFor)*time.Millisecond)
			}
		}
		if w.hdrOf[k] != wantOf || w.hdrFor[k] != wantFor {
			t.Errorf("message %d (kind %d): header %d, heads %d; want %d, %d", k, w.kind[k], w.hdrOf[k], w.hdrFor[k], wantOf, wantFor)
		}
	}
	headerOf, hdrTopics := smallHeaderMaps(&w)
	id := structuredMsgID(make([]byte, 32))
	mapped := 0
	for k, frames := range w.msgs {
		topic := w.kindTopic(w.kind[k], 0)
		var want string
		if w.kind[k] == 1 {
			ht := w.kindTopic(2, 0)
			want = id(&pubsubpb.Message{Topic: &ht, Data: w.msgs[k+2][0]})
		}
		for _, f := range frames {
			if got := headerOf[id(&pubsubpb.Message{Topic: &topic, Data: f})]; got != want {
				t.Errorf("message %d (kind %d): a frame maps to %q, want %q", k, w.kind[k], got, want)
			}
		}
		if want != "" {
			mapped += len(frames)
		}
	}
	if len(headerOf) != mapped || mapped != 12 {
		t.Errorf("%d frames map to a header, %d of them groups' frames; want 12", len(headerOf), mapped)
	}
	if len(hdrTopics) != 1 || !hdrTopics[w.kindTopic(2, 0)] {
		t.Errorf("header topics %v, want only %s", hdrTopics, w.kindTopic(2, 0))
	}
}
