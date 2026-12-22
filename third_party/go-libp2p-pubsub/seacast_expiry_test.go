package pubsub

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p-pubsub/timecache"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// TestSeacastExpiryV4Forms: a group's
// expiry discards its queued control entries of the v4 forms too (a holding with its flags, a
// WANT: the probe's, the repair sample's, a sampler's), as it did the v1 forms, counts them, and
// drops the group's ask exemptions; another group's entries stay. Its positive control: the same
// entries of the other group leave the queue.
func TestSeacastExpiryV4Forms(t *testing.T) {
	root, other := strings.Repeat("x", 32), strings.Repeat("y", 32)
	p := peer.ID("peer")
	topic := "t"
	gs := testHaveRouter()
	gs.peers = map[peer.ID]protocol.ID{p: GossipSubID_v12}
	ctr := &SeacastCounters{}
	probeRoot, probeOther := encodeWantV2(root, 3, false, 0), encodeWantV2(other, 3, false, 0)
	gs.seacast = &seacast{ctr: ctr, probeAsks: map[string]struct{}{probeRoot: {}, probeOther: {}}}
	q := newRpcQueue(16)
	gs.p = &PubSub{seenMessages: timecache.NewTimeCache(time.Minute), idGen: newMsgIdGenerator(),
		peers: map[peer.ID]*rpcQueue{p: q}}

	var b haveBits
	b.Set(3)
	holdRoot, holdOther := encodeHaveV2(root, &b, false, true), encodeHaveV2(other, &b, false, true)
	standingRoot := encodeWantV2(root, 5, true, 0)
	rpc := rpcWithControl(nil, []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{holdRoot, holdOther}}},
		[]*pb.ControlIWant{{MessageIDs: []string{probeRoot, standingRoot, probeOther}}}, nil, nil, nil)
	rpc.size = 1
	if err := q.Push(rpc, false); err != nil {
		t.Fatal(err)
	}

	gs.expireGroup(root)

	out, err := q.Pop(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ihave, iwant := out.GetControl().GetIhave(), out.GetControl().GetIwant()
	if len(ihave) != 1 || len(ihave[0].GetMessageIDs()) != 1 || ihave[0].GetMessageIDs()[0] != holdOther {
		t.Fatalf("only the other group's v4 holding should leave: %+v", ihave)
	}
	if len(iwant) != 1 || len(iwant[0].GetMessageIDs()) != 1 || iwant[0].GetMessageIDs()[0] != probeOther {
		t.Fatalf("only the other group's v4 WANT should leave: %+v", iwant)
	}
	if n := ctr.ExpiredV4Discards.Load(); n != 3 {
		t.Fatalf("v4 entries discarded %d, want 3 (the holding, the probe, the standing WANT)", n)
	}
	if _, kept := gs.seacast.probeAsks[probeRoot]; kept {
		t.Fatal("the expired group's ask exemption should be gone")
	}
	if _, kept := gs.seacast.probeAsks[probeOther]; !kept {
		t.Fatal("the live group's ask exemption should stay")
	}
}
