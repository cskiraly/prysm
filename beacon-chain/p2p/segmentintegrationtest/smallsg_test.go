package segmentintegrationtest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/bits"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"
	"google.golang.org/protobuf/proto"
)

// SMSG_SG_KINDS=<kind>,... puts those SMSG_BG kinds on seacast-go's Waggle binding, each kind an object type of its
// own with one Waggle topic per type (seacast-bindings.md §3). The votes and the other kinds keep their paths. Each
// message of such a kind is one group: its frames are cut as a kind of SMSG_SEG_KINDS is cut to its SMSG_SEG_SHAPES
// shape, and each frame becomes one of seacast-go's chunks. Every node runs one binding with the kinds' types, at the
// Q6 cell's Waggle arm's settings (payload_seacastgo_waggle_test.go), in its partition's bubble. A node's completion
// of a group (EvCompleted: at K, or at its own publish for the publisher) is the message's arrival there, in the
// records every line of the slot test reads. The kinds' gossipsub topics are joined and subscribed to by their
// members, and nothing is published on them. The design goes in stages: S3a
// runs the payload (type 0), and S3c adds the block (smallSGTypeBlock, on the binding's attached path).
// S4's p1 adds the payload-timeliness votes the same way (smallSGTypePTC), and
// a1 the aggregates with pq-silver's claim and rule (smallSGTypeAggregate, smallsgagg_test.go), and v1
// the votes (smallSGTypeVote).

// smallSGTypes is each kind SMSG_SG_KINDS can carry, by its SMSG_BG name, and its object type. The columns are the
// spec's type 1 (seacast.md §1.1's column row): a message of topic c is column c's group, its family c, and a node
// custodies the columns the slot test made it a member of
// (smallSGColumnType).
var smallSGTypes = map[string]seacast.TypeID{"payload": seacast.TypePayload, "block": smallSGTypeBlock,
	"columns": seacast.TypeColumn, "ptc": smallSGTypePTC, "aggregates": smallSGTypeAggregate, "votes": smallSGTypeVote}

// smallSGColumnShape is the columns' shape on seacast-go: the spec's 21 cells of 2,048 B, with no parity.
var smallSGColumnShape = groupShape{k: 21}

// smallSGTypeBlock is the block's object type, one of the simulation's own: the spec defines types 0 to 2, and
// seacast-go's tests of the binding's attached types give pq-silver's aggregates 3. Its chunks are the payload's under
// a group of this type (smallSGPayloadLike).
const smallSGTypeBlock seacast.TypeID = 16

// smallSGTypePTC is the payload-timeliness votes' object type, the simulation's own too, for stage
// "p1": a SEACAST type whose message is one chunk, the payload's chunk under a group of this type, as the block's.
const smallSGTypePTC seacast.TypeID = 17

// smallSGTypeVote is the votes' object type, the simulation's own, for stage "v1": a SEACAST type of
// one chunk with no parity, the payload's chunk under a group of this type. The votes are the slot test's kind 0, not
// one of SMSG_BG's kinds, and each is cut as one uncoded chunk, as under SMSG_SEG_KINDS with votes.
const smallSGTypeVote seacast.TypeID = 18

// smallSGPayloadLike is an object type other than the payload whose chunks are the payload's chunks (seacast-lite.md
// §2) under a group of the type. The Waggle binding carries them on its attached path, since package wire encodes the
// chunks of types 0 to 2 only: a chunk goes as the payload's chunk of the same group key, with no attachment, so it is
// as many bytes on Waggle as the payload's chunk of the same data. The payload's group has index 0 (package wire
// refuses another), so the chunk goes under index 0; the binding's frame carries the group, its index with it (the
// votes' subnet), and Read puts it back. Every other message of the type is the binding's.
type smallSGPayloadLike struct{ t seacast.TypeID }

var _ waggle.Attached = smallSGPayloadLike{}

// asPayload is c with its group renamed to the payload's type at index 0, the key kept.
func asPayload(c seacast.Chunk) seacast.Chunk {
	c.Group = seacast.NewGroupID(seacast.TypePayload, c.Group.Key(), 0)
	return c
}

// Write is c as the payload's chunk: no attachment, and the encoding after its kind byte as the pieces. newSmallSG
// encodes every chunk of the cell once, so a chunk that does not encode stops the cell before any is written.
func (smallSGPayloadLike) Write(_ peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	enc, err := wire.Encode(asPayload(c))
	if err != nil || len(enc) < 2 {
		return nil, nil, false
	}
	return nil, enc[1:], true
}

// Read is the payload's chunk in pieces, as a chunk of group g, whose index the binding's frame carried: an
// attachment, a body that does not decode, or a chunk of another group key is a violation.
func (a smallSGPayloadLike) Read(_ peer.ID, g seacast.GroupID, attachment, pieces []byte) (seacast.Chunk, bool, error) {
	if len(attachment) != 0 {
		return seacast.Chunk{}, false, fmt.Errorf("%w: type %d's chunk with an attachment", wire.ErrViolation, a.t)
	}
	m, err := wire.DecodeBody(wire.KindPayloadChunk, pieces)
	if err != nil {
		return seacast.Chunk{}, false, err
	}
	c, ok := m.(wire.Chunk)
	if !ok || c.Group != seacast.NewGroupID(seacast.TypePayload, g.Key(), 0) {
		return seacast.Chunk{}, false, fmt.Errorf("%w: type %d's chunk of another group", wire.ErrViolation, a.t)
	}
	c.Group = g
	return c, true, nil
}

// Offerable lets every offer go: the type has no rule of its own on offers.
func (smallSGPayloadLike) Offerable(seacast.GroupID) bool { return true }

// Told does nothing: the type keeps no record of who has a group.
func (smallSGPayloadLike) Told(seacast.GroupID, peer.ID) {}

// ChunkID is the payload's id of c, behind the type's byte, so that it never equals a payload chunk's, and behind the
// group's index where that is not 0 (a vote's subnet), so that it never equals the same key's at another index.
func (a smallSGPayloadLike) ChunkID(c seacast.Chunk) (string, error) {
	id, err := wire.ChunkID(asPayload(c))
	pre := []byte{byte(a.t)}
	if i := c.Group.Index(); i != 0 {
		pre = binary.LittleEndian.AppendUint16(pre, i)
	}
	return string(pre) + id, err
}

// smallSGRefused is the knobs a cell with SMSG_SG_KINDS cannot run: the Q6 cell's own seacast-go arm, which would
// claim subnet 0's topic, the votes'; and the repair trace, which reads the Q6 arm's writes. The Q6 arm's own refusals
// (seacastGoRefused) don't apply here. That arm runs seacast-go through the router's hooks, so knobs that act on every
// RPC in a node's queue, or that need HAVE options its router leaves out, would act on seacast-go's traffic or fail.
// Over Waggle, seacast-go's traffic never enters the router's queue, and the slot test's router keeps its own options
// for the fork's kinds. The node settings read none of those knobs, and smallRefuse refuses the ones about a source's
// publish. The slot timeline (SMSG_TIMELINE_MS) runs: read and wrote count the binding's messages in it, and the
// engine's hook the woof package's (smalltimeline_test.go).
var smallSGRefused = []string{"SEGMENT_SEACASTGO_PAYLOAD", "SEGMENT_SEACASTGO_WAGGLE", "SEGMENT_REPAIR_LATE"}

// smallSGCtlTypes are the binding's control types in the slot timeline, by wire message (smallSGCtlType): a HAVE
// with its offer flag is an offer, one without a holding (a claim's too).
var smallSGCtlTypes = []string{"sg_join", "sg_graft", "sg_prune", "sg_have", "sg_offer", "sg_want", "sg_other"}

// smallSGCtlType is m's index in smallSGCtlTypes; a chunk is no control, and has none.
func smallSGCtlType(m wire.Message) int {
	switch m := m.(type) {
	case wire.Join:
		return 0
	case wire.Graft:
		return 1
	case wire.Prune:
		return 2
	case wire.Have:
		if m.Offer {
			return 4
		}
		return 3
	case wire.Want:
		return 5
	}
	return 6
}

// timelineExtra is the slot timeline's control types outside gossipsub: the binding's (smallSGCtlTypes), or the woof
// engine's metadata; none without SMSG_SG_KINDS.
func (sg *smallSG) timelineExtra() smallTimelineExtra {
	switch {
	case sg == nil:
		return smallTimelineExtra{}
	case sg.sk != nil:
		return smallTimelineExtra{types: []string{"woof_meta"},
			note: "outside gossipsub: sukunrt's woof package; data is each chunk message whole (chunk, proof, id and framing), sent when the package hands it to go-waggle and received when it reaches the package; a chunk message of an aggregate outside the cell counts in no kind; woof_meta is its metadata messages of any aggregate, counted alike"}
	}
	return smallTimelineExtra{types: smallSGCtlTypes,
		note: "outside gossipsub: seacast-go's Waggle binding; data is a chunk's pieces when the node reads it, and when its write is done the bytes the binding wrote as its data, which for the aggregates include the 2800-byte claim pq-silver's rule attaches to a group's first chunk to a peer not yet told of it, so their tx_data exceeds their rx_data; a chunk of a group outside the cell counts in no kind; sg_* is each other message by its wire type, received as the node reads it; the binding has no hook for the control it sends, so sg_* tx_ctl counts each message when its receiver reads it, for the sender, in the bin of that read (not when the sender wrote it)"}
}

// smallSGTopic is a type's Waggle topic.
func smallSGTopic(t seacast.TypeID) string { return fmt.Sprintf("seacast/%d", t) }

// smallSGKindsFromEnv reads SMSG_SG_KINDS into cfg.sgKinds, and refuses a cell that cannot run it: one beside an arm
// smallSGArmCheck refuses, a knob of smallSGRefused, a kind it doesn't carry or that
// another knob acts on (SMSG_SEG_KINDS, SMSG_SEG_HEADER, SMSG_EXPIRE), or a kind whose members are not every node.
// It runs after SMSG_SEG_KINDS is read; the shapes are checked once SMSG_SEG_SHAPES is (smallSGShapes). It also reads
// the kinds' writer and binding settings, which need SMSG_SG_KINDS: SMSG_SG_FANIN=<f> is the writer's projection fan-in
// (seacast.WriterConfig.FanIn; 1 unset), SMSG_SG_SENDQ=<n> go-waggle's queue to one peer on one topic
// (waggle.Config.SendQueue; the binding's default unset), SMSG_SG_STRIPE_MBPS=<n>|off the uplink in Mbps at which a
// node's source stripes (seacast.Config.Stripe; seacast.md §4.7's candidates_for_source, card 13), the spec's
// STRIPE_UPLINK unset (seacast.StripeUplink, 1000 Mbps), none at off; SMSG_SG_GOSSIP_PACE=<k> the nodes' ticks a
// heartbeat (their paced gossip and their beat's ticks, seacastGoPath.pace) in place of SEGMENT_GOSSIP_PACE's, which
// also paces the fork's router (gossipPaceOpts) and so can't be set beside the gs arm, SEGMENT_GOSSIP_PACE's unset; and
// SMSG_SG_WOOF=1, the aggregates alone configured as WOOF, with SMSG_SG_WOOF_PUSH_PHASE_MS and
// SMSG_SG_WOOF_REQUEST_DELAY_MS its network 2 timings (smallsgwoof_test.go); and SMSG_SG_R, with SMSG_SG_R_FAST and
// SMSG_SG_FAST_MBPS, the push degrees of the SEACAST row beside the whole arm (smallsgseacast_test.go).
func smallSGKindsFromEnv(t *testing.T, cfg *smallConfig, armName string) {
	t.Helper()
	names := os.Getenv("SMSG_SG_KINDS")
	if names == "" {
		for _, k := range []string{"SMSG_SG_FANIN", "SMSG_SG_SENDQ", "SMSG_SG_STRIPE_MBPS", "SMSG_SG_GOSSIP_PACE", "SMSG_SG_WOOF",
			"SMSG_SG_WOOF_PUSH_PHASE_MS", "SMSG_SG_WOOF_REQUEST_DELAY_MS", "SMSG_WOOF_ENGINE", "SMSG_SG_R", "SMSG_SG_R_FAST",
			"SMSG_SG_FAST_MBPS", "SMSG_SG_AGG_RULE"} {
			if os.Getenv(k) != "" {
				t.Fatalf("%s is a setting of SMSG_SG_KINDS' kinds, and needs it", k)
			}
		}
		return
	}
	cfg.sgStripe = seacast.StripeUplink
	switch v := os.Getenv("SMSG_SG_STRIPE_MBPS"); v {
	case "":
	case "off":
		cfg.sgStripe = -1
	default:
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			t.Fatalf("bad SMSG_SG_STRIPE_MBPS %q (want Mbps, a whole number >= 0, or off)", v)
		}
		cfg.sgStripe = n * simlibp2p.OneMbps
	}
	cfg.sgFanIn = 1
	for _, s := range []struct {
		name string
		to   *int
	}{{"SMSG_SG_FANIN", &cfg.sgFanIn}, {"SMSG_SG_SENDQ", &cfg.sgSendQ}, {"SMSG_SG_GOSSIP_PACE", &cfg.sgPace}} {
		if v := os.Getenv(s.name); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				t.Fatalf("bad %s %q (want a whole number >= 1)", s.name, v)
			}
			*s.to = n
		}
	}
	if err := smallSGPaceCheck(cfg.sgPace, meshParams().HeartbeatInterval); err != nil {
		t.Fatal(err)
	}
	// SMSG_SG_AGG_RULE=off: pq-silver's rule keeps its records and the claim, and holds no aggregate (smallSGAggRule.noHold),
	// so a cell measures the rule's holding alone. It needs the aggregates on the binding, and not on EIP-8529's package,
	// which has no rule.
	switch v := os.Getenv("SMSG_SG_AGG_RULE"); v {
	case "":
	case "off":
		if !slices.Contains(strings.Split(names, ","), "aggregates") || os.Getenv("SMSG_WOOF_ENGINE") == "sukunrt" {
			t.Fatal("SMSG_SG_AGG_RULE=off needs the aggregates in SMSG_SG_KINDS, not on sukunrt's package")
		}
		cfg.sgAggRuleOff = true
	default:
		t.Fatalf("bad SMSG_SG_AGG_RULE %q (want off)", v)
	}
	for _, k := range smallSGRefused {
		if os.Getenv(k) != "" {
			t.Fatalf("SMSG_SG_KINDS cannot run with %s", k)
		}
	}
	// The votes are no kind of SMSG_BG's: every other name is one, once. Their members are SMSG_MEMBERS's, as the
	// fork's: on seacast-go a vote subnet is one of type 18's families (smallSGVoteType), since every node subscribes
	// to every topic of its binding (Addendum 4b's part 3).
	var bgNames []string
	votes := 0
	for _, name := range strings.Split(names, ",") {
		if name != "votes" {
			bgNames = append(bgNames, name)
			continue
		}
		votes++
		if cfg.segVotes {
			t.Fatal("SMSG_SG_KINDS and SMSG_SEG_KINDS both name votes")
		}
	}
	if votes > 1 {
		t.Fatal("SMSG_SG_KINDS names votes twice")
	}
	if len(bgNames) > 0 {
		smallKindMatch(t, *cfg, strings.Join(bgNames, ","), "SMSG_SG_KINDS") // each one of SMSG_BG's kinds, once
	}
	hdr, _, _ := strings.Cut(os.Getenv("SMSG_SEG_HEADER"), ":")
	cfg.sgKinds = map[string]bool{}
	for _, name := range strings.Split(names, ",") {
		if _, ok := smallSGTypes[name]; !ok {
			t.Fatalf("SMSG_SG_KINDS: %s is not a kind it carries yet (%v)", name, slices.Sorted(maps.Keys(smallSGTypes)))
		}
		if cfg.segKinds[name] {
			t.Fatalf("SMSG_SG_KINDS and SMSG_SEG_KINDS both name %s", name)
		}
		if hdr == name {
			t.Fatalf("SMSG_SEG_HEADER names %s, a kind of SMSG_SG_KINDS", name)
		}
		if name == "aggregates" && os.Getenv("SMSG_SEG_IGNORE") != "" {
			t.Fatal("SMSG_SG_KINDS: the aggregates on seacast-go run pq-silver's rule, which replaces SMSG_SEG_IGNORE's subset " +
				"rule at decode and its hold")
		}
		for c, b := range cfg.bg {
			if b.name != name {
				continue
			}
			if name != "columns" && b.members != "" && b.members != "all" {
				t.Fatalf("SMSG_SG_KINDS: %s's members are %q; every node only, but for the columns", name, b.members)
			}
			if cfg.expire != nil && cfg.expire[c+1] > 0 {
				t.Fatalf("SMSG_EXPIRE names %s, a kind of SMSG_SG_KINDS", name)
			}
		}
		cfg.sgKinds[name] = true
	}
	smallSGWoofFromEnv(t, cfg, names)
	sc, err := smallSGSeacastFromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if err := smallSGSeacastCheck(sc, armName, cfg.sgWoof, cfg.sgKinds, os.Getenv); err != nil {
		t.Fatal(err)
	}
	cfg.sgSeacast = sc
	if err := smallSGArmCheck(os.Getenv, armName, cfg.sgWoof); err != nil {
		t.Fatal(err)
	}
	if len(cfg.sgKinds) == 1 && !cfg.sgKinds["payload"] && !cfg.sgWoof && sc == nil {
		// A lone type runs only without relations (seacast.Config.LoneType), which the WOOF arm and the SEACAST row set.
		t.Fatalf("SMSG_SG_KINDS: %s alone; the Waggle binding runs a type other than the payload alone only without relations "+
			"(SMSG_SG_WOOF, or SMSG_SG_R beside the whole arm)", names)
	}
}

// smallSGArmCheck says why SMSG_SG_KINDS can't run beside the cell's arm (armName), with getenv the environment and
// woof SMSG_SG_WOOF's value; nil if it can. It runs beside two arms:
//   - the phase arm with structured ids (SEGMENT_STRUCTURED_IDS), as its cells have always run. The kinds' prefix no
//     longer needs them; the requirement stays so that no phase cell changes;
//   - the whole arm as stock gossipsub (the kit's gs arm), with Prysm's message ids and the WOOF arm (dn2's networks 2
//     and 3, whose every other kind runs as in stage 1) or the SEACAST
//     row (SMSG_SG_R, smallsgseacast_test.go).
//
// Either way the kinds' frames carry the structured prefix their groups come from (putStructuredPrefixes). Beside the
// whole arm only those two run, since every other seacast-go setting takes the node's push degree, and the whole arm
// gives none (q6Variant.pushDegree: 0): the WOOF arm sets its own, the SEACAST row takes SMSG_SG_R's.
// SEGMENT_WHOLE_PHASE_R and SMSG_T0_KINDS would make it one of the t0 arms.
func smallSGArmCheck(getenv func(string) string, armName string, woof bool) error {
	ids := getenv("SEGMENT_STRUCTURED_IDS") != ""
	switch armName {
	case "phase":
		if !ids {
			return errors.New("SMSG_SG_KINDS beside the phase arm needs SEGMENT_STRUCTURED_IDS, with which its cells have always run")
		}
	case "whole":
		if ids {
			return errors.New("SMSG_SG_KINDS beside the whole arm keeps Prysm's message ids: unset SEGMENT_STRUCTURED_IDS")
		}
		if !woof && getenv("SMSG_SG_R") == "" {
			return errors.New("SMSG_SG_KINDS beside the whole arm runs the WOOF arm (SMSG_SG_WOOF=1) or the SEACAST row " +
				"(SMSG_SG_R): the other seacast-go settings take the node's push degree, which the whole arm doesn't give")
		}
		for _, k := range []string{"SEGMENT_WHOLE_PHASE_R", "SMSG_T0_KINDS"} {
			if getenv(k) != "" {
				return fmt.Errorf("SMSG_SG_KINDS beside the whole arm runs beside stock gossipsub (the gs arm), not with %s", k)
			}
		}
	default:
		return fmt.Errorf("SMSG_SG_KINDS runs beside SEGMENT_ARMS=phase or whole, not %s", armName)
	}
	return nil
}

// smallSGShapes checks that every kind of SMSG_SG_KINDS has its shape in SMSG_SEG_SHAPES, that the columns' is
// smallSGColumnShape, and that the aggregates' under SMSG_SG_WOOF is smallSGWoofShape. The votes have theirs by their
// cut, one uncoded chunk, and need none.
func smallSGShapes(t *testing.T, cfg smallConfig) {
	t.Helper()
	for name := range cfg.sgKinds {
		if name == "votes" {
			continue
		}
		if cfg.segShapes[name].k == 0 {
			t.Fatalf("SMSG_SG_KINDS: %s needs its shape in SMSG_SEG_SHAPES", name)
		}
		if name == "columns" && cfg.segShapes[name] != smallSGColumnShape {
			t.Fatalf("SMSG_SG_KINDS: the columns' shape is %s; on seacast-go a column is the spec's %s, 21 cells and no parity",
				cfg.segShapes[name], smallSGColumnShape)
		}
		if name == "aggregates" && cfg.sgWoof && cfg.segShapes[name] != smallSGWoofShape {
			t.Fatalf("SMSG_SG_WOOF: the aggregates' shape is %s; WOOF's is %s, EIP-8529's TOTAL_PROOF_CHUNKS and no parity",
				cfg.segShapes[name], smallSGWoofShape)
		}
	}
}

// smallSG is the cell's state for SMSG_SG_KINDS: each message's group, every node's binding, and what the bindings'
// observers counted. It is made outside the bubbles and shared by every partition's: a partition starts, drives, reads
// and stops only its own nodes.
type smallSG struct {
	// cp is the Q6 arm's path, for its node settings (nodeConfig), its rules' counters (ctrs, total, pullLine) and
	// its beat (waggleBeat) only; it carries no message.
	cp      *seacastGoPath
	w       *smallWorkload
	rec     *smallRecords
	own     []*smallTracer
	tracers []*recordingTracer
	n       int
	seed    uint64
	types   []seacast.TypeID
	// fanIn and sendQ are the writer's projection fan-in and go-waggle's queue to one peer on one topic (0: the
	// binding's default), from SMSG_SG_FANIN and SMSG_SG_SENDQ; stripe the uplink at which a node's source stripes, in
	// bits per second (-1: none does), from SMSG_SG_STRIPE_MBPS.
	fanIn, sendQ, stripe int
	// paceFrom is the knob the nodes' pace (cp.pace) comes from: SMSG_SG_GOSSIP_PACE, SEGMENT_GOSSIP_PACE, or "" for
	// none.
	paceFrom string
	// first is each (node, message) pair's first chunk read, virtual UnixNano, 0 = none; a node's row is written by its
	// binding's reads only.
	first [][]atomic.Int64
	// order is SMSG_ORDER's record, shared with the fork's tracers; nil without it. Set before any node starts.
	order *smallOrder
	// chunks is each message's group as the binding's publish takes it (nil for a message of another kind), and
	// groupOf each group's message. Both are read only once made.
	chunks  [][]seacast.Chunk
	groupOf map[seacast.GroupID]int

	// The columns, when SMSG_SG_KINDS names them (colKind 0: not): their kind and topic count, each node's custody (the
	// topics the slot test made it a member of, in order), and each node id's node, the binding's default id of each
	// host, filled by setup before any binding starts. cellFrom is the column frames' data bytes the cells were filled
	// from; cellCut and cellPadded count the frames longer and shorter than a cell.
	colKind, colTopics            int
	custody                       [][]seacast.FamilyID
	nodeOf                        map[seacast.NodeID]int
	cellFrom, cellCut, cellPadded int
	colReadMember, colReadOther   atomic.Int64
	colOfferMember, colOfferOther atomic.Int64
	// At each slot's end (take), each node's column families with duty and its push_out size in each of them, and each
	// node's column JOIN as its peers keep it.
	duty    [][]seacast.FamilyID
	famOut  [][]int
	joinsOf []smallSGJoins
	// The diagnostics of the columns' misses: each column message's
	// publish's PeersAdmitted, its cutoff (virtual UnixNano: its release less its offset plus its kind's cutoff, as the
	// kind line has it; 0 = not published), and each (node, message) pair's column reads before that cutoff. All nil
	// without the columns.
	colAdmitted []atomic.Int64
	colCut      []atomic.Int64
	colReads    [][]smallSGColReads

	// The votes, when SMSG_SG_KINDS names them (voteFams 0: not): their families, the vote subnets, and each node's
	// custody, the subnets SMSG_MEMBERS made it a member of, in order
	// (smallSGVoteType). A node in none JOINs as DERIVED 0, by seacast-go's ZeroCustody. At each slot's end (take),
	// each node's vote families with duty, and each node's vote JOIN as its peers keep it.
	voteFams    int
	voteCustody [][]seacast.FamilyID
	voteDuty    [][]seacast.FamilyID
	voteJoinsOf []smallSGJoins

	// The aggregates, when SMSG_SG_KINDS names them (nil: not): each node's type with its rule (smallsgagg_test.go),
	// and the rules' counts over every node.
	aggs      []*smallSGAggregate
	aggNoHold bool // SMSG_SG_AGG_RULE=off: every node's rule holds nothing (smallSGAggRule.noHold)
	aggStats  smallSGAggStats
	// woof is the WOOF arm's checks, with its ask window, under SMSG_SG_WOOF (nil: not; smallsgwoof_test.go), and
	// woofChunkBytes the aggregates' largest chunk's data bytes, which the setup line names beside the window's.
	woof           *smallSGWoofDiag
	woofChunkBytes int
	// sk is sukunrt's woof package carrying the aggregates in place of the binding, under SMSG_WOOF_ENGINE=sukunrt (nil:
	// not; smallsgsukun_test.go). With it no binding starts, and woof and aggs stay nil.
	sk *smallSGSukun
	// seacast is the SEACAST row's push degrees beside the whole arm, under SMSG_SG_R (nil: not; smallsgseacast_test.go).
	seacast *smallSGSeacast

	// Each node's settings (opts), and from setup its Waggle, binding and their stops, written by its partition.
	cfgs       []waggle.Config
	born       []time.Time
	offersOnly []bool
	ws         []*gw.Waggle
	bindings   []*waggle.Binding
	stops      []func()
	idxOnce    sync.Once
	idx        map[peer.ID]int
	parts      []*smallSGPart

	// At each slot's end (take), each partition's links up and expected, and each node's relation sizes by type.
	linksUp, links []int
	relOut, relIn  [][]int

	mu                                                         sync.Mutex
	seen                                                       []map[seacastGoChunkKey]bool
	violations, chunksRead, dups, bytesRead, ctrl, ctrlBytes   atomic.Int64
	sentChunks, sent, routerPath, published, admitted, refused atomic.Int64
}

// smallSGJoins is one node's column JOIN as its peers keep it: how many peers keep one, the first's interest and count,
// and whether another peer keeps a different one.
type smallSGJoins struct {
	views    int
	interest wire.Interest
	count    uint64
	differ   bool
}

// smallSGColReads is one (node, column message) pair's reads before the message's cutoff: its chunks and its offers
// (HAVEs with the offer flag) from the message's publisher and from other nodes, duplicates included, and its distinct
// chunks. The masks (bit x for chunk index x, the column's 21 fitting in 32) are Addendum 3k's (KA-S3k-2): the
// indices the node read, those it read from the source, those named in the offers it read from the source and from
// others, and those of its asks (WANTs) the source read and other nodes read.
type smallSGColReads struct {
	chunksSrc, chunksOther, offersSrc, offersOther, distinct atomic.Int32

	held, fromSrc, namedSrc, namedOther, askedSrc, askedOther atomic.Uint32
}

// smallSGColBits is the mask of b's indices below 32.
func smallSGColBits(b wire.Bits) uint32 {
	var m uint32
	for x := range uint32(32) {
		if b.Has(x) {
			m |= 1 << x
		}
	}
	return m
}

// smallSGPart is one partition's context for its nodes' bindings and beats, made in its bubble.
type smallSGPart struct {
	ctx    context.Context
	cancel context.CancelFunc
	runs   sync.WaitGroup
}

// newSmallSG makes the cell's SMSG_SG_KINDS state, and each of its messages' groups from their frames; nil without
// the knob. parts is the cell's partitions (0: one bubble).
func newSmallSG(t *testing.T, cfg smallConfig, w *smallWorkload, rec *smallRecords, own []*smallTracer, tracers []*recordingTracer,
	n, parts int, seed uint64) *smallSG {
	t.Helper()
	if len(cfg.sgKinds) == 0 {
		return nil
	}
	sg := &smallSG{cp: newSeacastGoPath(t, n), w: w, rec: rec, own: own, tracers: tracers, n: n, seed: seed,
		fanIn: cfg.sgFanIn, sendQ: cfg.sgSendQ, stripe: cfg.sgStripe, seacast: cfg.sgSeacast, first: make([][]atomic.Int64, n),
		chunks: make([][]seacast.Chunk, len(w.msgs)), groupOf: map[seacast.GroupID]int{},
		cfgs: make([]waggle.Config, n), born: make([]time.Time, n), offersOnly: make([]bool, n), ws: make([]*gw.Waggle, n),
		bindings: make([]*waggle.Binding, n), stops: make([]func(), n), parts: make([]*smallSGPart, max(parts, 1)),
		linksUp: make([]int, max(parts, 1)), links: make([]int, max(parts, 1)), relOut: make([][]int, n), relIn: make([][]int, n),
		seen: make([]map[seacastGoChunkKey]bool, n)}
	sg.setPace(cfg.sgPace) // before any node's settings (opts) and beat (setup) read it
	for name := range cfg.sgKinds {
		if !slices.Contains(sg.types, smallSGTypes[name]) {
			sg.types = append(sg.types, smallSGTypes[name])
		}
	}
	slices.Sort(sg.types)
	if slices.Contains(sg.types, smallSGTypeAggregate) && !cfg.sgSukun { // EIP-8529 has no aggregate rule
		sg.aggs = make([]*smallSGAggregate, n)
		aggSet := func(k int) *[]uint64 { return rec.aggSet[k].Load() }
		for i := range n {
			rule := newSmallSGAggRule(smallSGAggCommittee(w), &sg.aggStats)
			rule.noHold = cfg.sgAggRuleOff
			sg.aggNoHold = cfg.sgAggRuleOff
			sg.aggs[i] = newSmallSGAggregate(rule, sg.groupOf, aggSet)
		}
	}
	for i := range n {
		sg.first[i] = make([]atomic.Int64, len(w.msgs))
		sg.seen[i] = map[seacastGoChunkKey]bool{}
		sg.relOut[i], sg.relIn[i] = make([]int, len(sg.types)), make([]int, len(sg.types))
	}
	for c, kd := range w.kinds {
		if c == 0 || !kd.sg || kd.spec.name != "columns" {
			continue
		}
		// Each node's custody is the topics it is a member of; a node in none could not JOIN as DERIVED (its count
		// would be 0) and is refused.
		sg.colKind, sg.colTopics = c, kd.spec.topics
		sg.custody, sg.duty, sg.famOut, sg.joinsOf = make([][]seacast.FamilyID, n), make([][]seacast.FamilyID, n), make([][]int, n), make([]smallSGJoins, n)
		sg.colAdmitted, sg.colCut, sg.colReads = make([]atomic.Int64, len(w.msgs)), make([]atomic.Int64, len(w.msgs)), make([][]smallSGColReads, n)
		for i := range n {
			sg.colReads[i] = make([]smallSGColReads, len(w.msgs))
		}
		for i := range n {
			for topic := range kd.spec.topics {
				if kd.member[topic][i] {
					sg.custody[i] = append(sg.custody[i], seacast.FamilyID(topic)) // lint:ignore uintcast -- a topic below 128.
				}
			}
			if len(sg.custody[i]) == 0 {
				t.Fatalf("SMSG_SG_KINDS: node %d is a member of no column; a custodian's count must be above 0", i)
			}
		}
	}
	if w.kinds[0].sg {
		// Each node's vote custody is the subnets it is a member of. A node in none has count 0, which JOINs as
		// DERIVED 0 with ZeroCustody (opts); one in every subnet JOINs ALL.
		sg.voteFams = len(w.member)
		if sg.voteFams > 1<<16 {
			t.Fatalf("SMSG_SG_KINDS: %d vote subnets; a family and a group's index take at most 65,536", sg.voteFams)
		}
		sg.voteCustody, sg.voteDuty, sg.voteJoinsOf = make([][]seacast.FamilyID, n), make([][]seacast.FamilyID, n), make([]smallSGJoins, n)
		for i := range n {
			for s := range sg.voteFams {
				if w.member[s][i] {
					sg.voteCustody[i] = append(sg.voteCustody[i], seacast.FamilyID(s)) // lint:ignore uintcast -- a subnet below 65,536 (refused above).
				}
			}
		}
	}
	for k := range w.msgs {
		c := w.kind[k]
		if !w.kinds[c].sg {
			continue
		}
		ty := smallSGTypes[w.kinds[c].spec.name]
		cs := make([]seacast.Chunk, 0, len(w.msgs[k]))
		for i, f := range w.msgs[k] {
			ch, err := seacastGoChunk(f, sg.cp.encoding)
			if err != nil {
				t.Fatalf("SMSG_SG_KINDS: message %d's frame %d: %v", k, i, err)
			}
			switch ty {
			case seacast.TypePayload:
			case seacast.TypeColumn:
				// The spec's cell chunk of column w.subnet[k]: the group is the message's key at the column's index, the
				// cell 2,048 B filled from the frame's data (cut or zero-padded to the cell), the proof 48 B of zeros.
				cell := make([]byte, wire.BytesPerCell)
				copy(cell, ch.Data)
				sg.cellFrom += len(ch.Data)
				switch {
				case len(ch.Data) > wire.BytesPerCell:
					sg.cellCut++
				case len(ch.Data) < wire.BytesPerCell:
					sg.cellPadded++
				}
				col := uint16(w.subnet[k]) // lint:ignore uintcast -- a topic below 128.
				ch = seacast.Chunk{Group: seacast.NewGroupID(ty, ch.Group.Key(), col), Index: ch.Index, Data: cell,
					Proof: make([]byte, wire.KZGProofLen)}
				if _, err := wire.Encode(ch); err != nil {
					t.Fatalf("SMSG_SG_KINDS: message %d's frame %d does not encode as a cell chunk: %v", k, i, err)
				}
			default: // a payload-like type: the payload's chunk under a group of its own type
				idx := ch.Group.Index()
				if ty == smallSGTypeVote {
					idx = uint16(w.subnet[k]) // lint:ignore uintcast -- a subnet below 65,536. The vote's family (smallSGVoteType).
				}
				ch.Group = seacast.NewGroupID(ty, ch.Group.Key(), idx)
				if _, _, ok := (smallSGPayloadLike{ty}).Write("", ch); !ok {
					t.Fatalf("SMSG_SG_KINDS: message %d's frame %d does not encode as the payload's chunk", k, i)
				}
			}
			if ch.Index != uint32(i) || (i > 0 && ch.Group != cs[0].Group) { // lint:ignore uintcast -- an index below 256.
				t.Fatalf("SMSG_SG_KINDS: message %d's frame %d is chunk %d of another group", k, i, ch.Index)
			}
			if ch.Group.Type() != ty {
				t.Fatalf("SMSG_SG_KINDS: message %d of %s made a chunk of type %d", k, w.kinds[c].spec.name, ch.Group.Type())
			}
			cs = append(cs, ch)
		}
		if len(cs) == 0 {
			t.Fatalf("SMSG_SG_KINDS: message %d has no frames", k)
		}
		if prev, dup := sg.groupOf[cs[0].Group]; dup {
			t.Fatalf("SMSG_SG_KINDS: messages %d and %d share a group", prev, k)
		}
		sg.chunks[k], sg.groupOf[cs[0].Group] = cs, k
	}
	if cfg.sgSukun {
		// sukunrt's woof package carries the aggregates (smallsgsukun_test.go), each one's proof the cut's chunks in order:
		// no binding, so neither the WOOF arm's checks of its writes nor a seacast-go source that stripes.
		data := make([][][]byte, len(sg.chunks))
		for k, cs := range sg.chunks {
			for _, ch := range cs {
				data[k] = append(data[k], ch.Data)
			}
		}
		sg.sk, sg.stripe = newSmallSGSukun(data, n, w.perSlot, smallSGWoofTimes{cfg.sgWoofPush, cfg.sgWoofDelay}, cfg.slot), -1
	} else if cfg.sgWoof {
		// The window comes from the chunk ceiling pq-silver gives seacast-rs's woof(chunk_bytes), not from these chunks,
		// whose largest the setup line names; the source doesn't stripe (SMSG_SG_STRIPE_MBPS is refused).
		for k := range sg.chunks {
			for _, ch := range sg.chunks[k] {
				if ch.Group.Type() == smallSGTypeAggregate {
					sg.woofChunkBytes = max(sg.woofChunkBytes, len(ch.Data))
				}
			}
		}
		sg.woof, sg.stripe = newSmallSGWoofDiag(n, len(sg.chunks)), -1
		sg.woof.times = smallSGWoofTimes{cfg.sgWoofPush, cfg.sgWoofDelay} // network 2's timings, zero for network 3
	}
	for i := range own {
		own[i].sgRouted = &sg.routerPath
	}
	return sg
}

// smallSGPaceCheck refuses an SMSG_SG_GOSSIP_PACE of k ticks a heartbeat hb whose tick, hb / k, rounds to zero:
// waggleBeat's ticker can't take it.
func smallSGPaceCheck(k int, hb time.Duration) error {
	if k > 0 && hb/time.Duration(k) == 0 {
		return fmt.Errorf("bad SMSG_SG_GOSSIP_PACE %d: its tick, the %v heartbeat over %d, rounds to zero", k, hb, k)
	}
	return nil
}

// setPace gives the nodes SMSG_SG_GOSSIP_PACE's pace k if above 0, else keeps SEGMENT_GOSSIP_PACE's (newSeacastGoPath),
// and records which knob it came from.
func (sg *smallSG) setPace(k int) {
	switch {
	case k > 0:
		sg.cp.pace, sg.paceFrom = k, "SMSG_SG_GOSSIP_PACE"
	case sg.cp.pace > 0:
		sg.paceFrom = "SEGMENT_GOSSIP_PACE"
	}
}

// kindsLine says which kinds go on seacast-go, their types, shapes and topics, and the nodes' settings.
func (sg *smallSG) kindsLine() string {
	if sg.sk != nil {
		return sg.sk.kindsLine()
	}
	var kinds []string
	for c, kd := range sg.w.kinds {
		if !kd.sg {
			continue
		}
		msgs, chunks, data := 0, 0, 0
		for k := range sg.chunks {
			if sg.w.kind[k] == c && sg.chunks[k] != nil {
				msgs++
				chunks += len(sg.chunks[k])
				for _, ch := range sg.chunks[k] {
					data += len(ch.Data)
				}
			}
		}
		ty := smallSGTypes[kd.spec.name]
		s := fmt.Sprintf("%s as type %d on Waggle topic %q, %s (%d groups, %.1f chunks of %.0f B data mean a group, arriving at %d)",
			kd.spec.name, ty, smallSGTopic(ty), kd.shape, msgs, float64(chunks)/float64(max(msgs, 1)), float64(data)/float64(max(chunks, 1)), kd.shape.k)
		if ty == seacast.TypeColumn {
			s += fmt.Sprintf(" as the spec's cell chunks, %d families, filled from frames of %.1f B data mean (%d cut to the cell, %d padded)",
				sg.colTopics, float64(sg.cellFrom)/float64(max(chunks, 1)), sg.cellCut, sg.cellPadded)
		}
		if ty == smallSGTypeVote {
			s += fmt.Sprintf(", %d families (the subnets), each node custodying the subnets it is a member of", sg.voteFams)
		}
		kinds = append(kinds, s)
	}
	nodes := "each node one binding with its own relations at the mesh's sizes, the Q6 arm's node settings at the node's push degree"
	if sg.woof != nil {
		nodes = "each node one binding without relations, the Q6 arm's node settings as WOOF sets them (the next line)"
	}
	if sg.seacast != nil {
		nodes = "each node one binding without relations, the Q6 arm's node settings at the SEACAST row's push degrees (the next line)"
	}
	pace := "gossip unpaced, a beat a heartbeat (no SMSG_SG_GOSSIP_PACE or SEGMENT_GOSSIP_PACE)"
	if sg.cp.pace > 0 {
		pace = fmt.Sprintf("gossip paced at %d ticks a heartbeat (%s)", sg.cp.pace, sg.paceFrom)
	}
	ids := "the cell's structured ids"
	if !structuredIDsEnabled() {
		ids = "the prefix alone: the cell's message ids are Prysm's"
	}
	return fmt.Sprintf("seacast-go on Waggle (SMSG_SG_KINDS): %s; %s, its writer room for its uplink, %s, %s; "+
		"each frame's group from its structured prefix (%s); the kinds' gossipsub topics carry no messages, only their subscriptions and mesh control",
		strings.Join(kinds, "; "), nodes, smallSGBeatWords(), pace, ids)
}

// smallSGBeatWords says when a node's seacast-go heartbeat falls against its router's, by SEGMENT_HEARTBEAT_PHASE
// (firstBeat).
func smallSGBeatWords() string {
	switch os.Getenv("SEGMENT_HEARTBEAT_PHASE") {
	case "lockstep":
		return "its heartbeat on its router's grid, every node's at one phase (SEGMENT_HEARTBEAT_PHASE=lockstep)"
	case "random-last":
		return "its heartbeat at the phase drawn for its node, while the routers beat in lockstep (the cell applies no " +
			"draw to them under SEGMENT_HEARTBEAT_PHASE=random-last)"
	default:
		return "its heartbeat in lockstep with every other seacast-go node (the library's initial delay after its router " +
			"was made), while each router beats at the phase drawn for its node (SEGMENT_HEARTBEAT_PHASE=random)"
	}
}

// stripes says whether a node at uplink bps stripes its source's pushes (seacast.Config.Stripe).
func (sg *smallSG) stripes(bps int) bool { return sg.stripe >= 0 && bps >= sg.stripe }

// stripeLine says at which uplink a node's source stripes, and which nodes do, by their uplinks.
func (sg *smallSG) stripeLine(uplinks []int) string {
	if sg.sk != nil {
		return "" // no seacast-go source
	}
	from := "the spec's STRIPE_UPLINK, SMSG_SG_STRIPE_MBPS unset"
	if v := os.Getenv("SMSG_SG_STRIPE_MBPS"); v != "" {
		from = "SMSG_SG_STRIPE_MBPS=" + v
	}
	if sg.stripe < 0 {
		return fmt.Sprintf("seacast-go's sources stripe (seacast.md §4.7, card 13) at no uplink (%s): 0 nodes", from)
	}
	var nodes []int
	at := map[int]int{}
	for i, bps := range uplinks {
		if sg.stripes(bps) {
			nodes = append(nodes, i)
			at[bps/simlibp2p.OneMbps]++
		}
	}
	var runs, ups []string
	for k := 0; k < len(nodes); {
		j := k
		for j+1 < len(nodes) && nodes[j+1] == nodes[j]+1 {
			j++
		}
		if j > k {
			runs = append(runs, fmt.Sprintf("%d-%d", nodes[k], nodes[j]))
		} else {
			runs = append(runs, fmt.Sprintf("%d", nodes[k]))
		}
		k = j + 1
	}
	for _, mbps := range slices.Sorted(maps.Keys(at)) {
		ups = append(ups, fmt.Sprintf("%d at %d Mbps", at[mbps], mbps))
	}
	return fmt.Sprintf("seacast-go's sources stripe (seacast.md §4.7, card 13) at an uplink of at least %d Mbps (%s): %d nodes (%s; nodes %s)",
		sg.stripe/simlibp2p.OneMbps, from, len(nodes), strings.Join(ups, ", "), strings.Join(runs, ","))
}

// opts keeps node i's binding settings at push degree r and uplink bps, at its router's making (perNodeOpts, in its
// partition's bubble): the router runs no hooks, and its heartbeat's grid starts now. Under SMSG_SG_WOOF the node
// settings are then the WOOF arm's (smallSGWoofConfig), and the writer's SendOnce is on. Under SMSG_SG_R (the SEACAST
// row) r is the row's degree at bps in place of the arm's, and the node runs without relations.
func (sg *smallSG) opts(i, r, bps int) {
	sg.born[i] = time.Now()
	if sg.sk != nil {
		return // no binding: the node's woof settings are the engine's (smallSGSukunConfig), made at setup
	}
	if sg.seacast != nil {
		r = sg.seacast.degree(bps) // the whole arm gives none
	}
	cfg := sg.cp.nodeConfig(i, r, bps)
	cfg.Stripe = sg.stripes(bps)
	reg := smallSGRegistry{sg}
	ctrs := &sg.cp.ctrs[i]
	// The projection's fan-in is SMSG_SG_FANIN's, 1 unset. 1 is the Q6 arm's (payload_seacastgo_test.go), which matched
	// payload-repair's comparison, whose fork reads a type's fan-in of zero as one. The slot cells run their fork arm
	// with SEGMENT_HAVE_PROJECT=2, so 2 is that arm's match here.
	wc := seacast.WriterConfig{Cancel: true, Rarest: true, Project: true, FanIn: sg.fanIn, Need: sg.threshold,
		Counted: func(c seacast.Counter) { ctrs[c].Add(1) }}
	nc := waggleNodeConfig(cfg)
	if sg.woof != nil {
		smallSGWoofConfig(&nc, &wc, sg.woof.window, sg.woof.times)
		wc.Popped = sg.woof.popHook(i, sg.messageOf, func(k int) int { return sg.w.pub[k] })
	}
	if sg.seacast != nil {
		nc.Relations = false // the lone type: every link joined, a relation both ways (seacast.Config.LoneType)
	}
	sg.offersOnly[i] = nc.SourceOffersPublish && nc.SourceR == 0 && nc.RNode == 0 // Publish's r: SourceR, else RNode
	if sg.colKind > 0 {
		// The node's custody count: its column count. A node in every column JOINs ALL (the core reads a count of
		// every family so); any other JOINs (DERIVED, FORWARD) with it.
		nc.CustodyCounts = map[seacast.TypeID]uint64{seacast.TypeColumn: uint64(len(sg.custody[i]))}
	}
	sg.voteConfig(&nc, i)
	sg.cfgs[i] = waggle.Config{
		Driver: driver.Config{
			Node:        nc,
			Writer:      wc,
			Registry:    reg,
			RoomBytes:   windowChunks(bps) * seacastGoChunkBytes,
			RoomTimeout: seacastGoRoomTimeout,
			Events:      func(e seacast.NodeEvent) { sg.event(i, e) },
			Decode:      true,
		},
		Types:     slices.Clone(sg.types),
		SendQueue: sg.sendQ,
		Attached:  sg.attached(i),
		TopicName: smallSGTopic,
		Read:      func(p peer.ID, m wire.Message, op *pb.ObjectPieces) { sg.read(i, p, m, op) },
		Written:   func(p peer.ID, cs []driver.WrittenChunk) { sg.wrote(i, p, cs) },
		Violation: func(peer.ID, error) { sg.violations.Add(1) },
	}
}

// voteConfig sets node i's vote custody in nc, with the votes on seacast-go: its count is its subnet count, and the
// votes' type is in ZeroCustody (seacast-go 71fa412). So a node in every subnet JOINs ALL, one in some (DERIVED,
// FORWARD) with its count, and one in none (DERIVED, FORWARD) with 0. Without the votes it leaves nc as it is.
func (sg *smallSG) voteConfig(nc *seacast.Config, i int) {
	if sg.voteFams == 0 {
		return
	}
	if nc.CustodyCounts == nil {
		nc.CustodyCounts = map[seacast.TypeID]uint64{}
	}
	nc.CustodyCounts[smallSGTypeVote] = uint64(len(sg.voteCustody[i]))
	nc.ZeroCustody = map[seacast.TypeID]bool{smallSGTypeVote: true}
}

// attached is node i's binding's attached types: every type of the cell but the payload and the columns (whose cell
// chunks package wire encodes), each payload-like, the aggregates node i's own type with its rule; nil without one.
func (sg *smallSG) attached(i int) map[seacast.TypeID]waggle.Attached {
	var m map[seacast.TypeID]waggle.Attached
	for _, ty := range sg.types {
		if ty == seacast.TypePayload || ty == seacast.TypeColumn {
			continue
		}
		if m == nil {
			m = map[seacast.TypeID]waggle.Attached{}
		}
		if ty == smallSGTypeAggregate {
			m[ty] = sg.aggs[i]
			continue
		}
		m[ty] = smallSGPayloadLike{ty}
	}
	return m
}

// event writes node i's completion of a message's group as the message's arrival there, as the slot test's tracer
// writes a message held to its need. An aggregate's completion is its level 2 for node i's rule.
func (sg *smallSG) event(i int, e seacast.NodeEvent) {
	if e.Kind != seacast.EventGroup || e.Event != seacast.EvCompleted {
		return
	}
	if sg.aggs != nil && e.Group.Type() == smallSGTypeAggregate {
		sg.aggs[i].rule.settle(e.Group)
	}
	if k, ok := sg.groupOf[e.Group]; ok {
		sg.rec.arr[i][k].CompareAndSwap(0, time.Now().UnixNano())
	}
}

// read counts one message node i read from peer p: a chunk's data as its kind's bytes received and as a frame received
// (a duplicate when the node read the chunk before), anything else as control. Under SMSG_ORDER a chunk of a kind it
// names is also an arrival, whose write the slot's line resolves. The slot timeline counts a chunk of the cell's groups
// as its kind's bytes received (a chunk of another group in no kind), and the control by its wire type, also as sent
// by p at this read: the binding has no hook for the control a node writes.
func (sg *smallSG) read(i int, p peer.ID, m wire.Message, op *pb.ObjectPieces) {
	c, isChunk := m.(wire.Chunk)
	if sg.woof != nil {
		sg.woof.read(m, sg.groupOf)
	}
	sg.colRead(i, m)
	tl := sg.own[i].tl
	if !isChunk {
		sg.colDiag(i, p, m, false)
		n := proto.Size(op)
		sg.ctrl.Add(1)
		sg.ctrlBytes.Add(int64(n))
		sg.tracers[i].ExternalRecv(n, false, false)
		if tl != nil {
			typ := smallSGCtlType(m)
			tl.externalCtl(i, typ, int64(n), false)
			if j := sg.peerIdx(p); j >= 0 {
				tl.externalCtl(j, typ, int64(n), true)
			}
		}
		return
	}
	n := len(op.GetPieces())
	key := seacastGoChunkKey{c.Group, c.Index}
	sg.mu.Lock()
	dup := sg.seen[i][key]
	sg.seen[i][key] = true
	sg.mu.Unlock()
	sg.colDiag(i, p, m, dup)
	sg.chunksRead.Add(1)
	sg.bytesRead.Add(int64(n))
	if dup {
		sg.dups.Add(1)
	}
	if k, ok := sg.groupOf[c.Group]; ok {
		sg.own[i].rxKind[sg.w.kind[k]].Add(int64(n))
		tl.externalData(i, sg.w.kind[k], int64(n), false)
		sg.first[i][k].CompareAndSwap(0, time.Now().UnixNano())
		if sg.order != nil && sg.order.on[sg.w.kind[k]] {
			sg.order.add(i, int32(k), int32(c.Index), p, orderPending) // lint:ignore uintcast -- k is below the cell's message count, an index below 256.
		}
	}
	sg.tracers[i].ExternalRecv(n, true, dup)
}

// colRead counts a column chunk or offer (a HAVE with its offer flag) node i read, by whether node i is a member of the
// column: a non-member is outside the column's interest, and reads neither.
func (sg *smallSG) colRead(i int, m wire.Message) {
	var g seacast.GroupID
	var offer bool
	switch m := m.(type) {
	case wire.Chunk:
		g = m.Group
	case wire.Have:
		if !m.Offer {
			return
		}
		g, offer = m.Group, true
	default:
		return
	}
	if sg.colKind == 0 || g.Type() != seacast.TypeColumn {
		return
	}
	member := int(g.Index()) < sg.colTopics && sg.w.kinds[sg.colKind].member[g.Index()][i]
	switch {
	case member && offer:
		sg.colOfferMember.Add(1)
	case member:
		sg.colReadMember.Add(1)
	case offer:
		sg.colOfferOther.Add(1)
	default:
		sg.colReadOther.Add(1)
	}
}

// colDiag records a column chunk or offer node i read from peer p before its message's cutoff (Addendum 3j): by
// whether p is the message's publisher, and a chunk read for the first time (dup false) as distinct too.
func (sg *smallSG) colDiag(i int, p peer.ID, m wire.Message, dup bool) {
	if sg.colReads == nil {
		return
	}
	var g seacast.GroupID
	offer, ask := false, false
	var mask uint32
	switch m := m.(type) {
	case wire.Chunk:
		g = m.Group
		if m.Index < 32 {
			mask = 1 << m.Index
		}
	case wire.Have:
		if !m.Offer {
			return
		}
		g, offer, mask = m.Group, true, smallSGColBits(m.Bits)
	case wire.Want:
		g, ask, mask = m.Group, true, smallSGColBits(m.Bits)
	default:
		return
	}
	if g.Type() != seacast.TypeColumn {
		return
	}
	k, ok := sg.groupOf[g]
	if !ok {
		return
	}
	if cut := sg.colCut[k].Load(); cut == 0 || time.Now().UnixNano() > cut {
		return
	}
	if ask { // node i read peer p's ask: the asker's record, by whom it asked
		a := sg.peerIdx(p)
		if a < 0 {
			return
		}
		if i == sg.w.pub[k] {
			sg.colReads[a][k].askedSrc.Or(mask)
		} else {
			sg.colReads[a][k].askedOther.Or(mask)
		}
		return
	}
	r := &sg.colReads[i][k]
	src := sg.peerIdx(p) == sg.w.pub[k]
	switch {
	case offer && src:
		r.offersSrc.Add(1)
		r.namedSrc.Or(mask)
	case offer:
		r.offersOther.Add(1)
		r.namedOther.Or(mask)
	case src:
		r.chunksSrc.Add(1)
		r.fromSrc.Or(mask)
	default:
		r.chunksOther.Add(1)
	}
	if !offer {
		r.held.Or(mask)
	}
	if !offer && !dup {
		r.distinct.Add(1)
	}
}

// peerIdx is a peer's node number, -1 for a peer not in the network (or before setup made the map).
func (sg *smallSG) peerIdx(p peer.ID) int {
	if j, ok := sg.idx[p]; ok {
		return j
	}
	return -1
}

// wrote counts the chunks node i wrote to peer p: their data as their kind's bytes queued and as sent, and a
// publisher's writes of its own group as its own sends (pushes and answers by their write marks). Under SMSG_ORDER it
// records each chunk of a kind it names, with its kind of write. The slot timeline counts a chunk of the cell's
// groups as its kind's bytes queued: the bytes the binding wrote as its data, an attachment (a claim) included.
func (sg *smallSG) wrote(i int, p peer.ID, cs []driver.WrittenChunk) {
	if sg.woof != nil {
		sg.woof.wrote(i, p, cs, sg.messageOf, func(k int) int { return sg.w.pub[k] })
	}
	n := 0
	for _, c := range cs {
		n += c.Bytes
		k, ok := sg.groupOf[c.Group]
		if !ok {
			continue
		}
		sg.own[i].txKind[sg.w.kind[k]].Add(int64(c.Bytes))
		sg.own[i].tl.externalData(i, sg.w.kind[k], int64(c.Bytes), true)
		if sg.order != nil && sg.order.on[sg.w.kind[k]] {
			// lint:ignore uintcast -- k is below the cell's message count, an index below 256.
			sg.order.wrote(i, sg.peerIdx(p), int32(k), int32(c.Index), int8(seacastGoWriteKind(c.Marks)))
		}
		if i == sg.w.pub[k] {
			switch seacastGoWriteKind(c.Marks) {
			case seacastGoWritePush:
				sg.rec.push[k].Add(1)
			case seacastGoWriteAnswer:
				sg.rec.later[k].Add(1)
			}
		}
	}
	sg.sentChunks.Add(int64(len(cs)))
	sg.sent.Add(int64(n))
	sg.tracers[i].ExternalSent(n)
}

// part is nw's partition number, 0 in one bubble.
func smallSGPartOf(nw *simNetwork) int {
	if nw.Part == nil {
		return 0
	}
	return nw.Part.Index()
}

// setup starts go-waggle and the binding on each of the partition's nodes, once identify has finished on every
// connection, and waits until each node's binding has a link to every peer its host is connected to. Every partition
// runs the same waits, so that each reaches the slots at the same virtual instant; a link that is not up by then
// fails the cell. The waits are padded to a whole number of router heartbeats (smallSGBeatPad), which keeps each
// router's phase against the slots as in the same cell without SMSG_SG_KINDS, which runs the same steps before setup.
func (sg *smallSG) setup(t *testing.T, nw *simNetwork) {
	t.Helper()
	start := time.Now()
	part := smallSGPartOf(nw)
	pp := &smallSGPart{}
	pp.ctx, pp.cancel = context.WithCancel(context.Background())
	sg.parts[part] = pp
	// The first slot's start, setup's end: the slots of sukunrt's woof package count from it.
	genesis := start.Add(smallSGSetupWaits + smallSGBeatPad(smallSGSetupWaits, sg.cp.hb))
	time.Sleep(seacastGoWaggleIdentify)
	sg.idxOnce.Do(func() {
		sg.idx = make(map[peer.ID]int, nw.Len())
		sg.nodeOf = make(map[seacast.NodeID]int, nw.Len())
		for i, h := range nw.Hosts {
			sg.idx[h.ID()] = i
			sg.nodeOf[waggle.DefaultNodeID(h.ID())] = i // the binding's node id of each host, as cfgs leave it
		}
	})
	wp := protocol.ID("/waggle/1.0")
	want := map[int][]peer.ID{}
	for i, h := range nw.Hosts {
		if !nw.Owns(i) {
			continue
		}
		for _, pid := range h.Network().Peers() {
			if _, ok := sg.idx[pid]; !ok {
				continue
			}
			if err := h.Peerstore().AddProtocols(pid, wp); err != nil { // what identify records
				t.Fatal(err)
			}
			want[i] = append(want[i], pid)
			sg.links[part]++
		}
	}
	for i, h := range nw.Hosts {
		if !nw.Owns(i) {
			continue
		}
		gwi := smallSGWaggle(sg.sk != nil) // the stream mode: the engine's is go-waggle's default (smallSGWaggle)
		stop, err := wlibp2p.ConfigureHost(gwi, h)
		if err != nil {
			t.Fatalf("SMSG_SG_KINDS: node %d: setting Waggle up: %v", i, err)
		}
		sg.ws[i], sg.stops[i] = gwi, stop
	}
	time.Sleep(seacastGoWaggleAdd)
	for i, h := range nw.Hosts {
		if !nw.Owns(i) {
			continue
		}
		if sg.sk != nil {
			// sukunrt's woof package on the node's go-waggle in place of the binding, started after the links' check.
			tap := smallSGSukunTap{first: sg.first[i], own: sg.own[i], tracer: sg.tracers[i], kind: sg.w.kind, pub: sg.w.pub,
				later: sg.rec.later}
			if err := sg.sk.add(i, sg.ws[i], genesis, sg.rec, tap); err != nil {
				t.Fatalf("SMSG_WOOF_ENGINE: node %d's topic: %v", i, err)
			}
			continue
		}
		b, err := waggle.New(h, sg.ws[i], sg.cfgs[i])
		if err != nil {
			t.Fatalf("SMSG_SG_KINDS: node %d's binding: %v", i, err)
		}
		sg.bindings[i] = b
		pp.runs.Go(func() { _ = b.Run(pp.ctx) })
		first := sg.firstBeat(i)
		pp.runs.Go(func() { sg.cp.waggleBeat(pp.ctx, b.Driver(), first) })
	}
	// A fixed wait, the same in every partition, then the check.
	time.Sleep(seacastGoWaggleLinks)
	up := 0
	for i := range want {
		have := map[peer.ID]bool{}
		var peers []peer.ID
		if sg.sk != nil {
			peers = sg.sk.peers(i) // the topic's peers with a stream to send on, read before the node starts
		} else {
			peers = sg.bindings[i].Peers()
		}
		for _, q := range peers {
			have[q] = true
		}
		for _, q := range want[i] {
			if have[q] {
				up++
			} else {
				t.Errorf("SMSG_SG_KINDS: node %d has no link to node %d", i, sg.idx[q])
			}
		}
	}
	if up != sg.links[part] {
		t.Fatalf("SMSG_SG_KINDS: partition %d: %d of %d links up after %v", part, up, sg.links[part], seacastGoWaggleLinks)
	}
	if sg.sk != nil {
		// Every link is up before a woof node starts: its first look at the topic's peers finds them all, so none is a peer
		// it adds after the peer's announcement.
		sg.linksUp[part] = up
		sg.sk.start(nw.Owns)
	}
	time.Sleep(seacastGoWaggleRelations)
	if d := time.Since(start); d != smallSGSetupWaits {
		t.Fatalf("SMSG_SG_KINDS: the setup took %v, not its waits' %v, so its pad would not keep each router's phase", d, smallSGSetupWaits)
	}
	pad := smallSGBeatPad(smallSGSetupWaits, sg.cp.hb)
	time.Sleep(pad)
	if nw.Leads() {
		t.Logf("      seacast-go's setup (SMSG_SG_KINDS): from %v on the bubble's virtual clock, its waits of %v and %v more, "+
			"%d router heartbeats of %v, so that every router meets the slots at the phase it has without SMSG_SG_KINDS",
			bubbleClock(start), smallSGSetupWaits, pad, (smallSGSetupWaits+pad)/sg.cp.hb, sg.cp.hb)
	}
}

// smallSGSetupWaits is setup's waits before its pad: identify's, go-waggle's adapters', the links' and the relations'.
const smallSGSetupWaits = seacastGoWaggleIdentify + seacastGoWaggleAdd + seacastGoWaggleLinks + seacastGoWaggleRelations

// smallSGBeatPad is the wait that takes d to a whole number of heartbeats hb, 0 if it is one already: 500 ms for
// setup's 17 s, which is 24 heartbeats of 700 ms and 200 ms.
func smallSGBeatPad(d, hb time.Duration) time.Duration { return (hb - d%hb) % hb }

// firstBeat is node i's first heartbeat: the first instant from now on a grid that starts at the library's initial
// delay after its router was made (the phase drawn for the node under SEGMENT_HEARTBEAT_PHASE=random-last), as the Q6
// arm's waggleFirstBeat. In TestSmallMessages that is the router's grid under lockstep only. Under the default
// (random) each router beats at the phase drawn for its node, which gossipPaceOpts applies after the arm's options,
// while every seacast-go node beats in lockstep; under random-last the cell applies no draw to the routers
// (smallSGBeatWords). Kept as it is for dn2's networks 2 and 3, so that they compare with network 4, which ran it;
// putting the nodes on their routers' grids is a step of its own after them.
func (sg *smallSG) firstBeat(i int) time.Time {
	hb := sg.cp.hb
	delay := meshParams().HeartbeatInitialDelay
	if os.Getenv("SEGMENT_HEARTBEAT_PHASE") == "random-last" {
		delay = heartbeatPhase(i, sg.seed, hb)
	}
	first := sg.born[i].Add(delay)
	for now := time.Now(); first.Before(now); {
		first = first.Add(hb)
	}
	return first
}

// advance moves each of the partition's nodes to slot s (one-based in the node: s+1), at the slot's start.
func (sg *smallSG) advance(t *testing.T, nw *simNetwork, s int) {
	t.Helper()
	pp := sg.parts[smallSGPartOf(nw)]
	for i, b := range sg.bindings {
		if b == nil || !nw.Owns(i) {
			continue
		}
		err := b.Driver().Do(pp.ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.AdvanceSlot(now, uint64(s+1)) }) // lint:ignore uintcast -- a small slot number.
		if err != nil {
			t.Errorf("SMSG_SG_KINDS: node %d's slot %d: %v", i, s+1, err)
		}
	}
}

// publish publishes message k's group at node pub through its binding's driver.
func (sg *smallSG) publish(ctx context.Context, k, pub int) error {
	if sg.sk != nil {
		sg.published.Add(1)
		if err := sg.sk.publish(k, pub); err != nil {
			sg.refused.Add(1)
			return fmt.Errorf("SMSG_WOOF_ENGINE: message %d's publish at node %d: %w", k, pub, err)
		}
		sg.admitted.Add(1)
		return nil
	}
	col := sg.colReads != nil && sg.w.kind[k] == sg.colKind
	if col { // the cutoff before any chunk leaves, so that every read of the column finds it
		sg.colCut[k].Store(sg.rec.pub[k].Load() - int64(sg.w.offset[k]) + int64(sg.w.kinds[sg.colKind].spec.cutoff))
	}
	if g := sg.chunks[k][0].Group; sg.aggs != nil && g.Type() == smallSGTypeAggregate { // the node's own: passed, never held
		var set []uint64
		if s := sg.rec.aggSet[k].Load(); s != nil {
			set = *s
		}
		sg.aggs[pub].rule.own(g, k, set)
	}
	res, err := sg.bindings[pub].Driver().Publish(ctx, seacast.PublishInput{Shards: sg.chunks[k]})
	if err != nil {
		return fmt.Errorf("SMSG_SG_KINDS: message %d's publish at node %d: %w", k, pub, err)
	}
	if col {
		sg.colAdmitted[k].Store(int64(res.PeersAdmitted))
	}
	return sg.publishResult(k, pub, res)
}

// publishResult counts node pub's publish of message k by its result, marks the message published for the WOOF arm's
// checks once it isn't refused, and returns the release's error: a refused publish, or one admitted to no peer by a
// node that pushes. The release reports it (t.Errorf) and ends; the cell goes on.
func (sg *smallSG) publishResult(k, pub int, res seacast.PublishResult) error {
	sg.published.Add(1)
	if res.Refused {
		sg.refused.Add(1)
		return fmt.Errorf("SMSG_SG_KINDS: message %d's publish refused (not one group's chunks by index)", k)
	}
	if sg.woof != nil {
		sg.woof.published[k].Store(true)
	}
	if res.PeersAdmitted == 0 && !sg.offersOnly[pub] {
		return fmt.Errorf("SMSG_SG_KINDS: message %d's publish admitted to no peer", k)
	}
	sg.admitted.Add(1)
	return nil
}

// take reads the partition's links up and each of its nodes' relations by type, at a slot's end, before the slot's
// report.
func (sg *smallSG) take(t *testing.T, nw *simNetwork) {
	t.Helper()
	if sg.sk != nil {
		return // no binding: the links are setup's, and the woof nodes keep no relations
	}
	part := smallSGPartOf(nw)
	pp := sg.parts[part]
	up := 0
	for i, b := range sg.bindings {
		if b == nil || !nw.Owns(i) {
			continue
		}
		up += len(b.Peers())
		for ti, ty := range sg.types {
			err := b.Driver().Do(pp.ctx, func(n *seacast.Node[peer.ID], _ time.Time) {
				out, in := n.Relation(ty, 0, 0)
				sg.relOut[i][ti], sg.relIn[i][ti] = len(out), len(in)
			})
			if err != nil {
				t.Errorf("SMSG_SG_KINDS: node %d's relation of type %d: %v", i, ty, err)
			}
		}
		if sg.colKind > 0 {
			sg.takeColumns(t, pp.ctx, i, b)
		}
		if sg.voteFams > 0 {
			sg.takeVotes(t, pp.ctx, i, b)
		}
	}
	sg.linksUp[part] = up
}

// takeVotes reads node i's vote families with duty, and the vote JOIN it keeps of each peer, into that peer's
// smallSGJoins.
func (sg *smallSG) takeVotes(t *testing.T, ctx context.Context, i int, b *waggle.Binding) {
	t.Helper()
	peers := b.Peers()
	err := b.Driver().Do(ctx, func(n *seacast.Node[peer.ID], _ time.Time) {
		sg.voteDuty[i] = n.FamiliesWithDuty(smallSGTypeVote)
		sg.keepJoins(n, peers, smallSGTypeVote, sg.voteJoinsOf)
	})
	if err != nil {
		t.Errorf("SMSG_SG_KINDS: node %d's vote families: %v", i, err)
	}
}

// keepJoins records the JOIN of type ty that n keeps of each of peers in that peer's entry of joinsOf. It runs in
// n's driver.
func (sg *smallSG) keepJoins(n *seacast.Node[peer.ID], peers []peer.ID, ty seacast.TypeID, joinsOf []smallSGJoins) {
	sg.mu.Lock()
	defer sg.mu.Unlock()
	for _, q := range peers {
		j := sg.peerIdx(q)
		jn, ok := n.JoinOf(q, ty)
		if j < 0 || !ok {
			continue
		}
		v := &joinsOf[j]
		if v.views == 0 {
			v.interest, v.count = jn.Interest, jn.CustodyCount
		} else if v.interest != jn.Interest || v.count != jn.CustodyCount {
			v.differ = true
		}
		v.views++
	}
}

// takeColumns reads node i's column families with duty, its push_out size in each, and the column JOIN it keeps of
// each peer, into that peer's smallSGJoins.
func (sg *smallSG) takeColumns(t *testing.T, ctx context.Context, i int, b *waggle.Binding) {
	t.Helper()
	peers := b.Peers()
	err := b.Driver().Do(ctx, func(n *seacast.Node[peer.ID], _ time.Time) {
		sg.duty[i] = n.FamiliesWithDuty(seacast.TypeColumn)
		sg.famOut[i] = sg.famOut[i][:0]
		for _, fam := range sg.duty[i] {
			out, _ := n.Relation(seacast.TypeColumn, fam, 0)
			sg.famOut[i] = append(sg.famOut[i], len(out))
		}
		sg.keepJoins(n, peers, seacast.TypeColumn, sg.joinsOf)
	})
	if err != nil {
		t.Errorf("SMSG_SG_KINDS: node %d's column families: %v", i, err)
	}
}

// line is the cell's seacast-go counts at slot s's end, over every partition: read in the slot's global step, after
// every partition's take.
func (sg *smallSG) line(t *testing.T, s int) string {
	t.Helper()
	if sg.sk != nil {
		return sg.sukunLine(s)
	}
	up, links := 0, 0
	for p := range sg.links {
		up, links = up+sg.linksUp[p], links+sg.links[p]
	}
	var rels []string
	for ti, ty := range sg.types {
		if ty == seacast.TypeColumn {
			rels = append(rels, fmt.Sprintf("type %d by family in the columns line", ty))
			continue
		}
		lo, hi, sum, loIn, hiIn, sumIn := -1, 0, 0, -1, 0, 0
		for i := range sg.n {
			o, in := sg.relOut[i][ti], sg.relIn[i][ti]
			if lo < 0 || o < lo {
				lo = o
			}
			if loIn < 0 || in < loIn {
				loIn = in
			}
			hi, hiIn, sum, sumIn = max(hi, o), max(hiIn, in), sum+o, sumIn+in
		}
		rels = append(rels, fmt.Sprintf("type %d push_out %d/%.1f/%d push_in %d/%.1f/%d", ty, lo, float64(sum)/float64(sg.n), hi,
			loIn, float64(sumIn)/float64(sg.n), hiIn))
	}
	sendQ := fmt.Sprintf("%d", sg.sendQ)
	if sg.sendQ == 0 {
		sendQ = fmt.Sprintf("the binding's %d", waggle.DefaultSendQueue)
	}
	// The Q6 arm's pull rules, from their variables, and their counts; a WOOF cell's rules are its own.
	pull := sg.cp.pullLine(t)
	if sg.woof != nil {
		pull = sg.woofCounts(t)
	}
	return fmt.Sprintf("seacast-go on Waggle, slot %d (counts since setup): links %d of %d up; relations min/mean/max: %s; violations %d; "+
		"publishes %d, admitted %d, refused %d; chunks written %d (%d data bytes), read %d (%d data bytes), read again %d; control read %d (%d B); "+
		"delivered on the kinds' gossipsub topics %d; writer fan-in %d, go-waggle queue to a peer on a topic %s; "+
		"source sends by the stripe %d, by the plan %d; %s",
		s+1, up, links, strings.Join(rels, "; "), sg.violations.Load(), sg.published.Load(), sg.admitted.Load(), sg.refused.Load(),
		sg.sentChunks.Load(), sg.sent.Load(), sg.chunksRead.Load(), sg.bytesRead.Load(), sg.dups.Load(), sg.ctrl.Load(), sg.ctrlBytes.Load(),
		sg.routerPath.Load(), sg.fanIn, sendQ, sg.cp.total(t, "SourceStripe"), sg.cp.total(t, "SourcePlan"), pull)
}

// custodyLine is the columns' custody at slot s's end, over every partition: each node's column JOIN as its peers keep
// it, by interest and count, with the nodes' classes; and each node's families with duty against its custody (the
// member table's). Read in the slot's global step, after every partition's take; "" without the columns.
func (sg *smallSG) custodyLine(s int) string {
	if sg.colKind == 0 {
		return ""
	}
	return sg.custodyLineOf(fmt.Sprintf("seacast-go custody, slot %d (type 1, the columns; ", s+1), sg.joinsOf, sg.duty, sg.custody)
}

// voteCustodyLine is the votes' custody at slot s's end, as custodyLine has the columns': each node's vote JOIN as its
// peers keep it, and each node's vote families with duty against its custody (SMSG_MEMBERS's subnets). "" without
// the votes on seacast-go.
func (sg *smallSG) voteCustodyLine(s int) string {
	if sg.voteFams == 0 {
		return ""
	}
	return sg.custodyLineOf(fmt.Sprintf("seacast-go vote custody, slot %d (type %d, the votes, %d families, ZeroCustody on; ",
		s+1, smallSGTypeVote, sg.voteFams), sg.voteJoinsOf, sg.voteDuty, sg.voteCustody)
}

// custodyLineOf is one type's custody line, after head: each node's JOIN as its peers keep it (joinsOf), by interest
// and count, with the nodes' classes; and each node's families with duty (duty) against its custody (custody).
func (sg *smallSG) custodyLineOf(head string, joinsOf []smallSGJoins, dutyOf, custody [][]seacast.FamilyID) string {
	type joinKey struct {
		interest wire.Interest
		count    uint64
	}
	byJoin := map[joinKey]map[string]int{}
	unseen, differ, duty, members, equal := 0, 0, 0, 0, 0
	lo, hi := -1, 0
	for i := range sg.n {
		v := joinsOf[i]
		switch {
		case v.views == 0:
			unseen++
		case v.differ:
			differ++
		default:
			k := joinKey{v.interest, v.count}
			if byJoin[k] == nil {
				byJoin[k] = map[string]int{}
			}
			byJoin[k][sg.w.class[i]]++
		}
		d := len(dutyOf[i])
		duty, members = duty+d, members+len(custody[i])
		if lo < 0 || d < lo {
			lo = d
		}
		hi = max(hi, d)
		if slices.Equal(dutyOf[i], custody[i]) {
			equal++
		}
	}
	keys := slices.SortedFunc(maps.Keys(byJoin), func(a, b joinKey) int {
		if a.interest != b.interest {
			return int(a.interest) - int(b.interest)
		}
		return int(b.count) - int(a.count) // lint:ignore uintcast -- counts below 128.
	})
	var joins []string
	for _, k := range keys {
		name := "ALL"
		if k.interest == seacast.InterestDerived {
			name = fmt.Sprintf("DERIVED with count %d", k.count)
		} else if k.interest != seacast.InterestAll {
			name = fmt.Sprintf("interest %d with count %d", k.interest, k.count)
		}
		nodes, by := 0, []string{}
		for _, cl := range sg.w.classes {
			if m := byJoin[k][cl]; m > 0 {
				nodes += m
				by = append(by, fmt.Sprintf("%s %d", cl, m))
			}
		}
		joins = append(joins, fmt.Sprintf("%s %d nodes (%s)", name, nodes, strings.Join(by, ", ")))
	}
	return fmt.Sprintf("%sJOINs as peers keep them, since setup): %s; "+
		"no peer keeps one of %d nodes, two peers keep different ones of %d; families with duty %d in all (the member table's "+
		"%d memberships), %d/%.1f/%d a node, equal to the node's custody at %d of %d nodes",
		head, strings.Join(joins, "; "), unseen, differ, duty, members, lo, float64(duty)/float64(sg.n), hi, equal, sg.n)
}

// columnsLine is the columns' relations and reads at slot s's end, over every partition: push_out in each (node,
// family with duty), and the column chunks and offers read by members and by non-members of their column (counts
// since setup). Read in the slot's global step; "" without the columns.
func (sg *smallSG) columnsLine(s int) string {
	if sg.colKind == 0 {
		return ""
	}
	lo, hi, sum, pairs, none := -1, 0, 0, 0, 0
	for i := range sg.n {
		for _, o := range sg.famOut[i] {
			if lo < 0 || o < lo {
				lo = o
			}
			hi, sum, pairs = max(hi, o), sum+o, pairs+1
			if o == 0 {
				none++
			}
		}
	}
	return fmt.Sprintf("seacast-go columns, slot %d: push_out in a family with duty %d/%.1f/%d over %d (node, family) pairs, "+
		"%d with none; column chunks read by members %d, by non-members %d; column offers read by members %d, by non-members %d",
		s+1, max(lo, 0), float64(sum)/float64(max(pairs, 1)), hi, pairs, none, sg.colReadMember.Load(), sg.colReadOther.Load(),
		sg.colOfferMember.Load(), sg.colOfferOther.Load())
}

// smallSGDiagCounts is the counts diagLines gives, by seacast-go's counter names: the writer's refusals and what it
// owed and sent, the promises, parks and last resorts of the asks, and the offers ignored past a peer's group bound
// (OfferUnadmitted, Addendum 3k2).
var smallSGDiagCounts = []string{"Unpushed", "OfferOwed", "OwedSent", "AnswerOwed", "PromiseBroken", "Parked",
	"LastResortArmed", "LastResortAsk", "OfferUnadmitted"}

// diagLines is Addendum 3j's diagnostics of slot s (KA-S3j-2), whose messages start at first, read in the slot's
// global step; nil without the columns.
//   - The first line gives smallSGDiagCounts at the column sources and over every node (counts since setup), and the
//     column publishes admitted to no peer.
//   - The second gives each column that misses a member by the cutoff (the slot's start plus the kind's cutoff, as
//     the kind line has it), with its publish's PeersAdmitted and, for each member that misses it, what that member
//     read of the column before the cutoff: chunks from the source and from others, its distinct chunks, and offers
//     from the source and from others; then the member's own PromiseBroken and Parked, over every group since setup.
//     It classes the missed pairs: (i) no chunk and no offer, (ii) some offer, (iii) chunks and no offer.
func (sg *smallSG) diagLines(s, first int, slotStart time.Time) []string {
	if sg.colReads == nil {
		return nil
	}
	kd := sg.w.kinds[sg.colKind]
	kFirst := first + kd.first
	kLast := kFirst + kd.spec.topics*kd.spec.count
	cutoff := slotStart.Add(kd.spec.cutoff).UnixNano()
	idx := seacastGoCounterIndex()
	srcs := map[int]bool{}
	var none []int
	for k := kFirst; k < kLast; k++ {
		srcs[sg.w.pub[k]] = true
		if sg.rec.pub[k].Load() != 0 && sg.colAdmitted[k].Load() == 0 {
			none = append(none, k)
		}
	}
	counts := func(in func(int) bool) string {
		parts := make([]string, 0, len(smallSGDiagCounts))
		for _, name := range smallSGDiagCounts {
			c, ok := idx[name]
			if !ok {
				parts = append(parts, name+" (not counted)")
				continue
			}
			var sum int64
			for i := range sg.n {
				if in(i) {
					sum += sg.cp.ctrs[i][c].Load()
				}
			}
			parts = append(parts, fmt.Sprintf("%s %d", name, sum))
		}
		return strings.Join(parts, ", ")
	}
	l1 := fmt.Sprintf("seacast-go refusals, slot %d (counts since setup): the column sources %v: %s; every node: %s; "+
		"column publishes admitted to no peer %d %v", s+1, slices.Sorted(maps.Keys(srcs)),
		counts(func(i int) bool { return srcs[i] }), counts(func(int) bool { return true }), len(none), none)
	own := func(i int, name string) string { // node i's own count, over every group since setup
		if c, ok := idx[name]; ok {
			return strconv.FormatInt(sg.cp.ctrs[i][c].Load(), 10)
		}
		return "(not counted)"
	}
	cols, pairs := 0, 0
	var class [3]int
	var each []string
	for k := kFirst; k < kLast; k++ {
		rel := sg.rec.pub[k].Load()
		var miss []string
		for i := range sg.n {
			if i == sg.w.pub[k] || !sg.w.isMember(i, k) {
				continue
			}
			if at := sg.rec.arr[i][k].Load(); rel != 0 && at != 0 && at <= cutoff {
				continue
			}
			r := &sg.colReads[i][k]
			cs, co, d := r.chunksSrc.Load(), r.chunksOther.Load(), r.distinct.Load()
			fs, fo := r.offersSrc.Load(), r.offersOther.Load()
			switch {
			case cs+co == 0 && fs+fo == 0:
				class[0]++
			case fs+fo > 0:
				class[1]++
			default:
				class[2]++
			}
			miss = append(miss, fmt.Sprintf("node %d (%s) chunks %d/%d, distinct %d, offers %d/%d, promises broken %s, parked %s",
				i, sg.w.class[i], cs, co, d, fs, fo, own(i, "PromiseBroken"), own(i, "Parked")))
		}
		if len(miss) == 0 {
			continue
		}
		cols++
		pairs += len(miss)
		each = append(each, fmt.Sprintf("message %d (column %d, source node %d, its publish admitted to %d peers): %s",
			k, sg.w.subnet[k], sg.w.pub[k], sg.colAdmitted[k].Load(), strings.Join(miss, ", ")))
	}
	l2 := fmt.Sprintf("seacast-go missed columns, slot %d: %d of %d columns miss a member by the cutoff, %d pairs; by what "+
		"the member read before the cutoff (chunks and offers from the source/from others): (i) no chunk and no offer %d, "+
		"(ii) some offer %d, (iii) chunks and no offer %d", s+1, cols, kLast-kFirst, pairs, class[0], class[1], class[2])
	if len(each) > 0 {
		l2 += "; " + strings.Join(each, "; ")
	}
	return []string{l1, l2, sg.indexLine(s, kFirst, kLast, cutoff)}
}

// indexLine is Addendum 3k's line of chunk indices (KA-S3k-2): for each column that misses a member by the cutoff,
// the indices some member read, those the source named in offers to any member, and those any member asked of the
// source; then, for each member that misses it, the indices it read (and those it lacks), those the source and others
// named to it, those it asked of the source and of others, and those it got from the source. Every count is of reads
// before the cutoff. Each (member, index) it lacks is classed: H1, named by the source to no member and read by none;
// answer, asked of the source and not got from it; ask, named to the member and asked of no one; other, the rest.
// A member lacks the indices below the message's need it did not read: the columns are 21+0, every chunk needed.
func (sg *smallSG) indexLine(s, kFirst, kLast int, cutoff int64) string {
	var class [4]int // H1, answer, ask, other
	var each []string
	for k := kFirst; k < kLast; k++ {
		rel := sg.rec.pub[k].Load()
		full := uint32(1)<<sg.w.need[k] - 1
		var heldAny, namedAny, askedAny uint32
		var missing []int
		for i := range sg.n {
			if i == sg.w.pub[k] || !sg.w.isMember(i, k) {
				continue
			}
			r := &sg.colReads[i][k]
			heldAny |= r.held.Load()
			namedAny |= r.namedSrc.Load()
			askedAny |= r.askedSrc.Load()
			if at := sg.rec.arr[i][k].Load(); rel != 0 && at != 0 && at <= cutoff {
				continue
			}
			missing = append(missing, i)
		}
		if len(missing) == 0 {
			continue
		}
		var members []string
		for _, i := range missing {
			r := &sg.colReads[i][k]
			held, ns, no := r.held.Load(), r.namedSrc.Load(), r.namedOther.Load()
			as, ao, fs := r.askedSrc.Load(), r.askedOther.Load(), r.fromSrc.Load()
			lacks := full &^ held
			for x := range uint32(32) {
				b := uint32(1) << x
				switch {
				case lacks&b == 0:
				case namedAny&b == 0 && heldAny&b == 0:
					class[0]++
				case as&b != 0 && fs&b == 0:
					class[1]++
				case (ns|no)&b != 0 && (as|ao)&b == 0:
					class[2]++
				default:
					class[3]++
				}
			}
			members = append(members, fmt.Sprintf("node %d holds %d (lacks %s), named by the source %s, by others %s, "+
				"asked of the source %s, of others %s, got from the source %s", i, bits.OnesCount32(held),
				smallSGIdx(lacks), smallSGIdx(ns), smallSGIdx(no), smallSGIdx(as), smallSGIdx(ao), smallSGIdx(fs)))
		}
		each = append(each, fmt.Sprintf("message %d (column %d, %d chunks): read by some member %s, named by the source %s, "+
			"asked of the source %s; %s", k, sg.w.subnet[k], sg.w.need[k], smallSGIdx(heldAny), smallSGIdx(namedAny),
			smallSGIdx(askedAny), strings.Join(members, ", ")))
	}
	l := fmt.Sprintf("seacast-go missed columns' indices, slot %d: the (member, index) pairs lacked by the cutoff: "+
		"H1 %d, answer %d, ask %d, other %d", s+1, class[0], class[1], class[2], class[3])
	if len(each) > 0 {
		l += "; " + strings.Join(each, "; ")
	}
	return l
}

// smallSGIdx writes a mask's indices as runs ("0-3 5 7-9"), "none" for none, in brackets.
func smallSGIdx(m uint32) string {
	if m == 0 {
		return "[none]"
	}
	var parts []string
	for x := 0; x < 32; {
		if m&(1<<x) == 0 {
			x++
			continue
		}
		y := x
		for y+1 < 32 && m&(1<<(y+1)) != 0 {
			y++
		}
		if y == x {
			parts = append(parts, strconv.Itoa(x))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", x, y))
		}
		x = y + 1
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// smallSGFirstFill is, over the (node, message) pairs of msgs at the nodes in, each pair's first chunk from its
// message's release (firsts) and its completion from its first chunk (fills): the pairs whose node read a chunk, and
// for fills those that completed too. A message's publisher and a message not released are left out. first and arr
// are virtual UnixNano by node and message, pub each message's release and pubOf its publisher.
func smallSGFirstFill(first, arr [][]atomic.Int64, pub []atomic.Int64, pubOf []int, msgs []int, in func(int) bool) (firsts, fills []time.Duration) {
	for _, k := range msgs {
		rel := pub[k].Load()
		if rel == 0 {
			continue
		}
		for i := range first {
			if i == pubOf[k] || !in(i) {
				continue
			}
			f := first[i][k].Load()
			if f == 0 {
				continue
			}
			firsts = append(firsts, time.Duration(f-rel))
			if a := arr[i][k].Load(); a != 0 {
				fills = append(fills, time.Duration(a-f))
			}
		}
	}
	return firsts, fills
}

// firstLine is slot s's first chunks and fills of each seacast-go kind (smallSGFirstFill), over every node and by tier:
// where a kind's latency goes, before a node's first chunk (the path to it) or between it and the K-th (the fill).
// Read in the slot's global step.
func (sg *smallSG) firstLine(s int) string {
	q := func(ds []time.Duration) string {
		if len(ds) == 0 {
			return "none"
		}
		p50, p90, p99, _ := smallQuantiles(ds, 0)
		return fmt.Sprintf("p50 %s p90 %s p99 %s", smallMs(p50), smallMs(p90), smallMs(p99))
	}
	var parts []string
	for c, kd := range sg.w.kinds {
		if !kd.sg {
			continue
		}
		var msgs []int
		for k := s * sg.w.perSlot; k < (s+1)*sg.w.perSlot && k < len(sg.w.msgs); k++ {
			if sg.w.kind[k] == c && sg.chunks[k] != nil && !sg.rec.skipped[k].Load() {
				msgs = append(msgs, k)
			}
		}
		one := func(name string, in func(int) bool) string {
			firsts, fills := smallSGFirstFill(sg.first, sg.rec.arr, sg.rec.pub, sg.w.pub, msgs, in)
			return fmt.Sprintf("%s %d pairs, first chunk from release %s, completion from the first chunk %s (%d pairs)",
				name, len(firsts), q(firsts), q(fills), len(fills))
		}
		tiers := []string{one("all", func(int) bool { return true })}
		for _, name := range sg.w.classes {
			tiers = append(tiers, one("tier "+name, func(i int) bool { return sg.w.class[i] == name }))
		}
		parts = append(parts, fmt.Sprintf("kind %s: %s", kd.spec.name, strings.Join(tiers, "; ")))
	}
	head := "seacast-go first chunks"
	if sg.sk != nil {
		head = "sukunrt's woof first chunks"
	}
	return fmt.Sprintf("%s, slot %d: %s", head, s+1, strings.Join(parts, " | "))
}

// stop ends the partition's bindings and beats, then go-waggle on its hosts.
func (sg *smallSG) stop(nw *simNetwork) {
	pp := sg.parts[smallSGPartOf(nw)]
	if pp == nil {
		return
	}
	pp.cancel()
	pp.runs.Wait()
	if sg.sk != nil {
		sg.sk.stop(nw.Owns) // each woof node with its topic, before go-waggle
	}
	for i := range sg.n {
		if !nw.Owns(i) {
			continue
		}
		if sg.stops[i] != nil {
			sg.stops[i]()
		}
		if sg.ws[i] != nil {
			sg.ws[i].Close()
		}
	}
}

// threshold is a group's K: its message's need, or for a group not of the cell the type's most (never met: every
// group a node sees is one of the cell's).
func (sg *smallSG) threshold(g seacast.GroupID) int {
	if k, ok := sg.groupOf[g]; ok {
		return sg.w.need[k]
	}
	return 1
}

// smallSGRegistry is the node's types, each smallSGType, the columns a smallSGColumnType.
type smallSGRegistry struct{ sg *smallSG }

func (r smallSGRegistry) Type(id seacast.TypeID) (seacast.ObjectType, bool) {
	if !slices.Contains(r.sg.types, id) {
		return nil, false
	}
	if id == seacast.TypeColumn {
		return &smallSGColumnType{smallSGType{sg: r.sg}}, true
	}
	if id == smallSGTypeVote {
		return &smallSGVoteType{smallSGType{sg: r.sg}}, true
	}
	return &smallSGType{sg: r.sg}, true
}

// smallSGVoteType is the votes' type: a smallSGType whose group's family is its index, the vote's subnet (newSmallSG
// puts it there), with SMSG_MEMBERS's table as its custody function: a node id custodies the subnets the slot test made
// its node a member of, whatever the count, so its count is how many those are (opts). This is the spec's row pattern,
// as the column's: one type, the subnets its families.
// An id of no node of the cell custodies none.
type smallSGVoteType struct{ smallSGType }

var (
	_ seacast.Families = (*smallSGVoteType)(nil)
	_ seacast.Custody  = (*smallSGVoteType)(nil)
)

func (*smallSGVoteType) Family(g seacast.GroupID) seacast.FamilyID {
	return seacast.FamilyID(g.Index())
}

func (v *smallSGVoteType) FamilyCount() int { return v.sg.voteFams }

func (v *smallSGVoteType) Custody(id seacast.NodeID, _ uint64) []seacast.FamilyID {
	if i, ok := v.sg.nodeOf[id]; ok {
		return v.sg.voteCustody[i]
	}
	return nil
}

// smallSGColumnType is the columns' type: a smallSGType whose group's family is its index, the column (seacast.md
// §1.1), with the slot test's member table as its custody function in place of get_custody_groups(node_id, cgc): a
// node id custodies the columns the slot test made its node a member of, whatever the count. An id of no node of the
// cell custodies none.
type smallSGColumnType struct{ smallSGType }

var (
	_ seacast.Families = (*smallSGColumnType)(nil)
	_ seacast.Custody  = (*smallSGColumnType)(nil)
)

func (*smallSGColumnType) Family(g seacast.GroupID) seacast.FamilyID {
	return seacast.FamilyID(g.Index())
}

func (c *smallSGColumnType) FamilyCount() int { return c.sg.colTopics }

func (c *smallSGColumnType) Custody(id seacast.NodeID, _ uint64) []seacast.FamilyID {
	if i, ok := c.sg.nodeOf[id]; ok {
		return c.sg.custody[i]
	}
	return nil
}

// smallSGType is a kind's type: N and K its message's group's, level 1 accepting, its gate always open, its slot its
// message's slot, and its decode an oracle that rebuilds the chunks the node lacks from the published ones, at K and
// not later, as the Q6 arm's seacastGoType.
type smallSGType struct{ sg *smallSG }

var (
	_ seacast.ObjectType   = (*smallSGType)(nil)
	_ seacast.Decoder      = (*smallSGType)(nil)
	_ seacast.DecodePolicy = (*smallSGType)(nil)
	_ seacast.Slotted      = (*smallSGType)(nil)
)

func (s *smallSGType) IndexCount(g seacast.GroupID) int {
	if k, ok := s.sg.groupOf[g]; ok {
		return len(s.sg.chunks[k])
	}
	return 1
}

func (s *smallSGType) Threshold(g seacast.GroupID) int { return s.sg.threshold(g) }

func (*smallSGType) Verify(seacast.Chunk) seacast.Verdict { return seacast.VerdictAccept }

func (*smallSGType) Authenticable(seacast.GroupID) bool { return true }

// SlotOf is the group's message's slot, one-based as advance sets it.
func (s *smallSGType) SlotOf(g seacast.GroupID) (uint64, bool) {
	k, ok := s.sg.groupOf[g]
	if !ok {
		return 0, false
	}
	return uint64(k/s.sg.w.perSlot + 1), true // lint:ignore uintcast -- a small slot number.
}

// Decode rebuilds the group's chunks the node does not hold, as published: the oracle needs K of them held, and its
// object is the message's number.
func (s *smallSGType) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	k, ok := s.sg.groupOf[g]
	have := make(map[uint32]bool, len(held))
	for _, c := range held {
		have[c.Index] = true
	}
	return func() seacast.DecodeResult {
		if !ok || len(have) < s.sg.w.need[k] {
			return seacast.DecodeResult{Status: seacast.DecodeFailed}
		}
		var cells []seacast.IndexedChunk
		for i, c := range s.sg.chunks[k] {
			if !have[uint32(i)] { // lint:ignore uintcast -- an index below 256.
				cells = append(cells, seacast.IndexedChunk{Index: uint32(i), Chunk: c}) // lint:ignore uintcast -- an index below 256.
			}
		}
		return seacast.DecodeResult{Status: seacast.DecodeDone, Cells: cells, Payload: k}
	}
}

func (*smallSGType) DecodeAtK(seacast.GroupID) bool { return true }

func (*smallSGType) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }

// TestSmallSGRecords is SMSG_SG_KINDS's records on a hand-made workload of two nodes and two messages, a vote (kind 0)
// and a payload of three chunks with K 2 (kind 1), published by node 1:
//   - node 0's EvCompleted of the payload's group writes its arrival once, at the event's time; another event, or a
//     group not of the cell, writes nothing;
//   - pubsub's delivery of a payload frame is counted and writes no arrival, while a vote's frame arrives as before;
//   - a chunk read adds its data to the payload's bytes received, once per read, and a repeat is a duplicate;
//   - the publisher's pushes and answers of its own group are its own sends, a relay's are not, and every write adds
//     its data to the kind's bytes queued;
//   - the type's N, K and slot are the message's, and its decode rebuilds the chunk the node lacks, and fails below K.
func TestSmallSGRecords(t *testing.T) {
	g := seacast.NewGroupID(seacast.TypePayload, [32]byte{7}, 0)
	other := seacast.NewGroupID(seacast.TypePayload, [32]byte{8}, 0)
	cs := make([]seacast.Chunk, 3)
	for i := range cs {
		cs[i] = seacast.Chunk{Group: g, Index: uint32(i), Data: []byte{byte(i), 1, 2}} // lint:ignore uintcast -- i < 3.
	}
	vote, payFrame := []byte("vote frame"), []byte("payload frame 0")
	w := smallWorkload{perSlot: 2, kind: []int{0, 1}, need: []int{1, 2}, pub: []int{0, 1},
		kinds: []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "payload"}, sg: true}},
		index: map[digest]int32{digestOf(vote): 0, digestOf(payFrame): 1}, frameMsg: []int32{0, 1}, frames: 2,
		msgs: [][][]byte{{vote}, {payFrame}}}
	rec := smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)},
		push: make([]atomic.Int32, 2), later: make([]atomic.Int32, 2)}
	own := []*smallTracer{newSmallTracer(&w, rec.arr[0]), newSmallTracer(&w, rec.arr[1])}
	sg := &smallSG{w: &w, rec: &rec, own: own, tracers: []*recordingTracer{newRecordingTracer(), newRecordingTracer()}, n: 2,
		types: []seacast.TypeID{seacast.TypePayload}, chunks: [][]seacast.Chunk{nil, cs}, groupOf: map[seacast.GroupID]int{g: 1},
		seen: []map[seacastGoChunkKey]bool{{}, {}}, first: [][]atomic.Int64{make([]atomic.Int64, 2), make([]atomic.Int64, 2)}}
	for i := range own {
		own[i].sgRouted = &sg.routerPath
	}

	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted, Group: other})
	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted + 1, Group: g})
	if a := rec.arr[0][1].Load(); a != 0 {
		t.Fatalf("an event other than the group's completion wrote an arrival: %d", a)
	}
	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted, Group: g})
	first := rec.arr[0][1].Load()
	if first == 0 {
		t.Fatal("node 0's completion of the payload's group wrote no arrival")
	}
	rec.arr[0][1].Store(first - 1) // a second completion must not move it
	sg.event(0, seacast.NodeEvent{Kind: seacast.EventGroup, Event: seacast.EvCompleted, Group: g})
	if got := rec.arr[0][1].Load(); got != first-1 {
		t.Errorf("a second completion moved the arrival to %d", got)
	}

	own[1].DeliverMessage(&pubsub.Message{Message: &pubsubpb.Message{Data: payFrame}})
	if rec.arr[1][1].Load() != 0 || sg.routerPath.Load() != 1 {
		t.Errorf("pubsub's delivery of a payload frame: arrival %d, counted %d; want 0 and 1", rec.arr[1][1].Load(), sg.routerPath.Load())
	}
	own[1].DeliverMessage(&pubsub.Message{Message: &pubsubpb.Message{Data: vote}})
	if rec.arr[1][0].Load() == 0 {
		t.Error("a vote's delivery wrote no arrival")
	}

	op := &pb.ObjectPieces{Pieces: cs[0].Data}
	sg.read(0, "", cs[0], op)
	firstRead := sg.first[0][1].Load()
	sg.read(0, "", cs[0], op)
	sg.read(0, "", wire.Want{Group: g}, &pb.ObjectPieces{PiecesMetadata: []byte{5, 1, 2}})
	if firstRead == 0 || sg.first[0][1].Load() != firstRead || sg.first[1][1].Load() != 0 || sg.first[0][0].Load() != 0 {
		t.Errorf("first chunks: node 0's %d, then %d after a second read; node 1's %d, the vote's %d; want one time, kept, and 0, 0",
			firstRead, sg.first[0][1].Load(), sg.first[1][1].Load(), sg.first[0][0].Load())
	}
	if got := own[0].rxKind[1].Load(); got != 6 || sg.dups.Load() != 1 || sg.chunksRead.Load() != 2 || sg.ctrl.Load() != 1 {
		t.Errorf("reads: payload bytes received %d, duplicates %d, chunks %d, control %d; want 6, 1, 2, 1", got, sg.dups.Load(), sg.chunksRead.Load(), sg.ctrl.Load())
	}

	writes := []driver.WrittenChunk{{Group: g, Index: 0, Marks: seacast.MarkPush, Bytes: 3}, {Group: g, Index: 1, Marks: seacast.MarkSolicited, Bytes: 3},
		{Group: g, Index: 2, Marks: seacast.MarkPush | seacast.MarkRepair, Bytes: 3}, {Group: other, Index: 0, Marks: seacast.MarkPush, Bytes: 5}}
	sg.wrote(1, "", writes) // the publisher
	sg.wrote(0, "", writes[:1])
	if p, l := rec.push[1].Load(), rec.later[1].Load(); p != 1 || l != 1 {
		t.Errorf("own sends: pushes %d, answers %d; want 1 and 1 (a repair and a relay's push are not own sends)", p, l)
	}
	if q0, q1 := own[0].txKind[1].Load(), own[1].txKind[1].Load(); q0 != 3 || q1 != 9 || sg.sent.Load() != 17 {
		t.Errorf("bytes queued: node 0 %d, node 1 %d, all %d; want 3, 9 and 17", q0, q1, sg.sent.Load())
	}

	ty := &smallSGType{sg: sg}
	if n, k, s, ok := ty.IndexCount(g), ty.Threshold(g), uint64(0), false; n != 3 || k != 2 {
		t.Errorf("N %d, K %d; want 3 and 2", n, k)
	} else if s, ok = ty.SlotOf(g); !ok || s != 1 {
		t.Errorf("slot %d (%v); want 1", s, ok)
	}
	if _, ok := ty.SlotOf(other); ok {
		t.Error("a group not of the cell has a slot")
	}
	res := ty.Decode(g, []seacast.IndexedChunk{{Index: 0, Chunk: cs[0]}, {Index: 2, Chunk: cs[2]}})()
	if res.Status != seacast.DecodeDone || len(res.Cells) != 1 || res.Cells[0].Index != 1 || res.Payload != 1 {
		t.Errorf("decode at K: status %v, cells %v, payload %v; want done, chunk 1, message 1", res.Status, res.Cells, res.Payload)
	}
	if res := ty.Decode(g, []seacast.IndexedChunk{{Index: 0, Chunk: cs[0]}})(); res.Status != seacast.DecodeFailed {
		t.Errorf("decode below K: status %v, want failed", res.Status)
	}
}

// TestSmallSGPayloadLike is the block's attached type on a chunk of type 16 made by hand, and the payload-timeliness
// votes' on one of type 17:
//   - Write gives no attachment, and as pieces the payload's chunk of the same group key, after its kind byte;
//   - Read of those pieces gives the chunk back, under the group it was read for;
//   - an attachment, pieces that don't decode, and a group of another key are violations;
//   - ChunkID differs from the payload chunk's, and is the same on each call.
func TestSmallSGPayloadLike(t *testing.T) {
	for _, ty := range []seacast.TypeID{smallSGTypeBlock, smallSGTypePTC, smallSGTypeAggregate, smallSGTypeVote} {
		t.Run(fmt.Sprintf("type %d", ty), func(t *testing.T) { testSmallSGPayloadLike(t, ty) })
	}
}

// testSmallSGPayloadLike is TestSmallSGPayloadLike for one payload-like type.
func testSmallSGPayloadLike(t *testing.T, ty seacast.TypeID) {
	a := smallSGPayloadLike{ty}
	g := seacast.NewGroupID(ty, [32]byte{0xb1, 7}, 0)
	c := seacast.Chunk{Group: g, Index: 3, Context: bytes.Repeat([]byte{1}, wire.PayloadContextLen),
		Header: bytes.Repeat([]byte{2}, wire.DescriptorLen), Proof: bytes.Repeat([]byte{3}, 64), Data: bytes.Repeat([]byte{4}, 100)}
	att, pieces, ok := a.Write("", c)
	enc, err := wire.Encode(asPayload(c))
	if err != nil {
		t.Fatal(err)
	}
	if !ok || len(att) != 0 || !bytes.Equal(pieces, enc[1:]) || enc[0] != byte(wire.KindPayloadChunk) {
		t.Fatalf("Write: ok %v, attachment %d B, pieces %d B; want the payload chunk's %d B after its kind byte", ok, len(att), len(pieces), len(enc)-1)
	}
	got, admit, err := a.Read("", g, nil, pieces)
	if err != nil || !admit || !reflect.DeepEqual(got, c) {
		t.Errorf("Read: %+v, admit %v, %v; want the chunk written", got, admit, err)
	}
	other := seacast.NewGroupID(ty, [32]byte{0xb1, 8}, 0)
	for name, f := range map[string]func() error{
		"an attachment":          func() error { _, _, err := a.Read("", g, []byte{1}, pieces); return err },
		"pieces cut short":       func() error { _, _, err := a.Read("", g, nil, pieces[:len(pieces)/2]); return err },
		"a group of another key": func() error { _, _, err := a.Read("", other, nil, pieces); return err },
	} {
		if err := f(); !errors.Is(err, wire.ErrViolation) {
			t.Errorf("Read with %s: %v, want a violation", name, err)
		}
	}
	id, err := a.ChunkID(c)
	pid, perr := wire.ChunkID(asPayload(c))
	again, _ := a.ChunkID(c)
	if err != nil || perr != nil || id == pid || id != again {
		t.Errorf("ChunkID %x (%v), again %x; the payload chunk's %x (%v): want one id, not the payload's", id, err, again, pid, perr)
	}
}

// TestSmallSGFirstFill is Addendum 3e's KA-S3e-1 for the first-chunk record: smallSGFirstFill leaves out the
// publisher's pairs, the pairs with no first chunk, a message not released and the nodes outside in, and gives each
// pair's first chunk from the release and its completion from the first chunk.
func TestSmallSGFirstFill(t *testing.T) {
	first := make([][]atomic.Int64, 3)
	arr := make([][]atomic.Int64, 3)
	for i := range first {
		first[i], arr[i] = make([]atomic.Int64, 2), make([]atomic.Int64, 2)
	}
	pub := make([]atomic.Int64, 2)
	pubOf := []int{0, 1}
	pub[0].Store(1000) // message 0, published by node 0; message 1 never released
	first[0][0].Store(1000)
	arr[0][0].Store(1000) // the publisher's own pair: left out
	first[1][0].Store(1500)
	arr[1][0].Store(2500)   // node 1: first 500 after the release, complete 1000 after its first chunk
	first[2][0].Store(1200) // node 2: first 200 after the release, never complete
	first[2][1].Store(3000) // message 1: not released, left out
	arr[2][1].Store(4000)
	all := func(int) bool { return true }
	firsts, fills := smallSGFirstFill(first, arr, pub, pubOf, []int{0, 1}, all)
	if want := []time.Duration{500, 200}; !reflect.DeepEqual(firsts, want) {
		t.Errorf("firsts %v, want %v", firsts, want)
	}
	if want := []time.Duration{1000}; !reflect.DeepEqual(fills, want) {
		t.Errorf("fills %v, want %v", fills, want)
	}
	firsts, fills = smallSGFirstFill(first, arr, pub, pubOf, []int{0, 1}, func(i int) bool { return i == 2 })
	if want := []time.Duration{200}; !reflect.DeepEqual(firsts, want) || len(fills) != 0 {
		t.Errorf("node 2 only: firsts %v fills %v, want %v and none", firsts, fills, want)
	}
	first[2][0].Store(0)
	firsts, _ = smallSGFirstFill(first, arr, pub, pubOf, []int{0}, func(i int) bool { return i == 2 })
	if len(firsts) != 0 {
		t.Errorf("a node with no first chunk: firsts %v, want none", firsts)
	}
}
