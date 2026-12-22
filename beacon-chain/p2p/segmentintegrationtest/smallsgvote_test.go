package segmentintegrationtest

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/consensus-types/primitives"
	"github.com/OffchainLabs/prysm/v7/crypto/bls"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/golang/snappy"
)

// TestSmallSGVoteKind checks S4 v1's shared part:
// the votes' type is 18; a vote cut as buildSmallWorkload cuts it on seacast-go (one uncoded chunk, the Q6 cell's
// segmentOne) is one frame, complete at that frame, whose chunk is chunk 0 of its group; renamed to type 18, the chunk
// writes and reads back through smallSGPayloadLike; and SMSG_SG_KINDS takes the votes beside a kind of SMSG_BG's.
// The refusals stop the test at setup, so they run as cells.
func TestSmallSGVoteKind(t *testing.T) {
	if got := smallSGTypes["votes"]; got != 18 {
		t.Fatalf("the votes' type is %d, want 18", got)
	}
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1") // the cut's structured prefix, which a chunk's group comes from
	params.SetupTestConfigCleanup(t)
	sk, err := bls.RandKey()
	require.NoError(t, err)
	wp := snappy.Encode(nil, mainnetLikePayload(2548, 1001))
	arm := segmentedArm(t, wp, len(wp), sk, primitives.Slot(10000))
	if len(arm.msgs) != 1 || arm.completeAt() != 1 {
		t.Fatalf("a vote cut into %d frames completing at %d, want one", len(arm.msgs), arm.completeAt())
	}
	ch, err := seacastGoChunk(arm.msgs[0], seacastGoEncodingSnappy)
	require.NoError(t, err)
	if ch.Index != 0 || ch.Group.Type() != seacast.TypePayload {
		t.Fatalf("a vote's frame is chunk %d of a group of type %d, want chunk 0 of the payload's", ch.Index, ch.Group.Type())
	}
	ch.Group = seacast.NewGroupID(smallSGTypeVote, ch.Group.Key(), ch.Group.Index())
	a := smallSGPayloadLike{smallSGTypeVote}
	att, pieces, ok := a.Write("", ch)
	if !ok || len(att) != 0 {
		t.Fatalf("a vote's chunk writes ok %v with a %d-byte attachment, want ok and none", ok, len(att))
	}
	got, ok, err := a.Read("", ch.Group, att, pieces)
	if err != nil || !ok || got.Group != ch.Group || got.Index != 0 || !bytes.Equal(got.Data, ch.Data) {
		t.Fatalf("a vote's chunk reads back as chunk %d of %v (ok %v, err %v), want chunk 0 of %v with its data",
			got.Index, got.Group, ok, err, ch.Group)
	}

	t.Setenv("SMSG_SG_KINDS", "payload,votes")
	cfg := smallConfig{bg: []smallKindSpec{{name: "payload"}}}
	smallSGKindsFromEnv(t, &cfg, "phase")
	if !cfg.sgKinds["votes"] || !cfg.sgKinds["payload"] || len(cfg.sgKinds) != 2 {
		t.Fatalf("SMSG_SG_KINDS=payload,votes gives %v, want the payload and the votes", cfg.sgKinds)
	}
}

// smallSGVoteHost is a node's host with nothing to do: no events, and a chunk's id its group and index.
type smallSGVoteHost struct{}

func (smallSGVoteHost) Event(seacast.NodeEvent) {}
func (smallSGVoteHost) ChunkID(c seacast.Chunk) string {
	return fmt.Sprintf("%x/%d", c.Group[:], c.Index)
}

// TestSmallSGVoteType checks S4 v1's part 3: type
// 18's family is a group's index, its families the vote subnets, and its custody each node's subnets (the member
// table's), whatever the count, none for an id of no node. With voteConfig's settings, a node in both subnets has
// both families with duty (it JOINs ALL), a node in one has that one (DERIVED 1), and a node in none has none (DERIVED
// 0, by ZeroCustody), where without ZeroCustody it would have both (ALL). A vote's chunk under a group whose index is
// its subnet writes and reads back through smallSGPayloadLike, and its family is that subnet. The JOINs themselves are
// seacast-go's (71fa412's TestZeroCustody*), and the cell's vote custody line shows them as the peers keep them.
func TestSmallSGVoteType(t *testing.T) {
	ids := []seacast.NodeID{{1}, {2}, {3}}
	sg := &smallSG{types: []seacast.TypeID{seacast.TypePayload, smallSGTypeVote}, n: len(ids), voteFams: 2,
		voteCustody: [][]seacast.FamilyID{{0, 1}, {1}, nil}, nodeOf: map[seacast.NodeID]int{}}
	for i, id := range ids {
		sg.nodeOf[id] = i
	}
	reg := smallSGRegistry{sg: sg}
	ot, ok := reg.Type(smallSGTypeVote)
	if !ok {
		t.Fatal("the registry has no type 18")
	}
	c, isCust := ot.(seacast.Custody)
	f, isFams := ot.(seacast.Families)
	if !isCust || !isFams {
		t.Fatalf("type 18 is Custody %v, Families %v; want both", isCust, isFams)
	}
	if got := c.FamilyCount(); got != 2 {
		t.Fatalf("type 18's family count %d, want 2", got)
	}
	for i, id := range ids {
		for _, count := range []uint64{0, 1, 2} {
			if got := c.Custody(id, count); !slices.Equal(got, sg.voteCustody[i]) {
				t.Errorf("node %d's custody at count %d: %v, want %v", i, count, got, sg.voteCustody[i])
			}
		}
	}
	if got := c.Custody(seacast.NodeID{9}, 1); got != nil {
		t.Errorf("an id of no node custodies %v, want none", got)
	}
	if _, ok := reg.Type(seacast.TypeColumn); ok {
		t.Error("the registry has the columns, which the cell doesn't run")
	}

	clock := func() time.Time { return time.Unix(100, 0) }
	nodeAt := func(i int, zero bool) *seacast.Node[string] {
		nc := seacast.Config{Duty: seacast.DutyForward, NodeID: ids[i], Relations: true,
			RelationParams: seacast.RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3}}
		sg.voteConfig(&nc, i)
		if !zero {
			nc.ZeroCustody = nil
		}
		w := seacast.NewWriter(seacast.NewByteRoom(1<<20, time.Second, clock, nil), clock, func(seacast.End, seacast.Report) {},
			seacast.WriterConfig{})
		return seacast.NewNode[string](nc, smallSGVoteHost{}, w, reg)
	}
	for _, x := range []struct {
		name string
		i    int
		zero bool
		want []seacast.FamilyID
	}{
		{"node 0, in both subnets (ALL)", 0, true, []seacast.FamilyID{0, 1}},
		{"node 1, in subnet 1 (DERIVED 1)", 1, true, []seacast.FamilyID{1}},
		{"node 2, in none (DERIVED 0)", 2, true, nil},
		{"node 2 without ZeroCustody (ALL)", 2, false, []seacast.FamilyID{0, 1}},
	} {
		n := nodeAt(x.i, x.zero)
		if got := n.FamiliesWithDuty(smallSGTypeVote); !slices.Equal(got, x.want) {
			t.Errorf("%s: vote families with duty %v, want %v", x.name, got, x.want)
		}
		if got := n.FamiliesWithDuty(seacast.TypePayload); !slices.Equal(got, []seacast.FamilyID{0}) {
			t.Errorf("%s: payload families with duty %v, want [0]", x.name, got)
		}
	}

	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	params.SetupTestConfigCleanup(t)
	sk, err := bls.RandKey()
	require.NoError(t, err)
	wp := snappy.Encode(nil, mainnetLikePayload(2548, 1002))
	arm := segmentedArm(t, wp, len(wp), sk, primitives.Slot(10000))
	ch, err := seacastGoChunk(arm.msgs[0], seacastGoEncodingSnappy)
	require.NoError(t, err)
	ch.Group = seacast.NewGroupID(smallSGTypeVote, ch.Group.Key(), 1)
	if got := f.Family(ch.Group); got != 1 {
		t.Fatalf("a vote of subnet 1 is of family %d, want 1", got)
	}
	a := smallSGPayloadLike{smallSGTypeVote}
	att, pieces, ok := a.Write("", ch)
	if !ok || len(att) != 0 {
		t.Fatalf("a subnet-1 vote's chunk writes ok %v with a %d-byte attachment, want ok and none", ok, len(att))
	}
	got, ok, err := a.Read("", ch.Group, att, pieces)
	if err != nil || !ok || got.Group != ch.Group || got.Index != 0 || !bytes.Equal(got.Data, ch.Data) {
		t.Fatalf("a subnet-1 vote's chunk reads back as chunk %d of %v (ok %v, err %v), want chunk 0 of %v with its data",
			got.Index, got.Group, ok, err, ch.Group)
	}
	at0 := ch
	at0.Group = seacast.NewGroupID(smallSGTypeVote, ch.Group.Key(), 0)
	if _, pieces0, _ := a.Write("", at0); !bytes.Equal(pieces0, pieces) {
		t.Error("a vote's pieces depend on its group's index, which the binding's frame carries; want the payload's chunk at index 0")
	}
	id1, err1 := a.ChunkID(ch)
	id0, err0 := a.ChunkID(at0)
	if err1 != nil || err0 != nil || id1 == id0 {
		t.Errorf("the chunk's id at index 1 %x (%v) and at index 0 %x (%v); want two ids", id1, err1, id0, err0)
	}
}
