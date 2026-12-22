package segmentintegrationtest

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"
	"github.com/sukunrt/go-waggle/woof"
	"google.golang.org/protobuf/proto"
)

// smallTimelineRig is a hand-made cell of three nodes (node 0 in tier a, nodes 1 and 2 in tier b) and two slots of two
// messages, a vote (kind 0) and an aggregate (kind 1), with a slot timeline of 50 ms bins over a slot of 200 ms
// writing to a file of the test's.
func smallTimelineRig(t *testing.T, extra smallTimelineExtra) (*smallTimeline, *smallWorkload, *smallRecords, string) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "timeline.csv")
	t.Setenv("SMSG_TIMELINE_MS", "50")
	t.Setenv("SMSG_TIMELINE_OUT", out)
	w := &smallWorkload{perSlot: 2, kind: []int{0, 1, 0, 1}, pub: []int{0, 1, 0, 1},
		kinds:   []smallKind{{spec: smallKindSpec{name: "votes"}}, {spec: smallKindSpec{name: "aggregates"}, sg: true}},
		class:   []string{"a", "b", "b"},
		classes: []string{"a", "b"}}
	rec := &smallRecords{arr: [][]atomic.Int64{make([]atomic.Int64, 4), make([]atomic.Int64, 4), make([]atomic.Int64, 4)},
		pub: make([]atomic.Int64, 4), skipped: make([]atomic.Bool, 4)}
	tl := newSmallTimeline(t, smallConfig{slot: 200 * time.Millisecond, slots: 2}, 3, 2, 0, extra)
	return tl, w, rec, out
}

// TestSmallTimelineBinding is the slot timeline's counts of seacast-go's Waggle binding (smallSG.read, smallSG.wrote),
// in a bubble whose clock the test moves:
//   - before the first slot's start nothing counts;
//   - a control message node 0 reads from node 2 counts as node 0's received and node 2's sent, as its wire type (an
//     offer, then an ask), in the bin of the read; one from a peer not of the cell counts as received only;
//   - a chunk read and a chunk written of a message of the cell count as their kind's data, and a write of a group
//     not of the cell doesn't;
//   - the same read in the second slot counts there, and after the last slot's end apart;
//   - no gossipsub control type counts any of it, and gossipsub's own control in the second slot counts there, as
//     its type, apart from the binding's types of the first slot (every type's stride, the binding's included);
//   - the CSV's header has the binding's line, and its rows name the types and the kind by tier.
func TestSmallTimelineBinding(t *testing.T) {
	g := seacast.NewGroupID(smallSGTypeAggregate, [32]byte{7}, 0)
	other := seacast.NewGroupID(smallSGTypeAggregate, [32]byte{8}, 0)
	tl, w, rec, out := smallTimelineRig(t, (&smallSG{}).timelineExtra())
	if want := len(smallTimelineCtl) + len(smallSGCtlTypes); len(tl.ctl) != want || tl.ctl[len(smallTimelineCtl)+4] != "sg_offer" {
		t.Fatalf("control types %v; want gossipsub's then the binding's", tl.ctl)
	}
	own := make([]*smallTracer, 3)
	for i := range own {
		own[i] = newSmallTracer(w, rec.arr[i])
		own[i].tl = tl
	}
	sg := &smallSG{w: w, rec: rec, own: own, n: 3,
		tracers: []*recordingTracer{newRecordingTracer(), newRecordingTracer(), newRecordingTracer()},
		groupOf: map[seacast.GroupID]int{g: 1}, idx: map[peer.ID]int{"n2": 2},
		seen:  []map[seacastGoChunkKey]bool{{}, {}, {}},
		first: [][]atomic.Int64{make([]atomic.Int64, 4), make([]atomic.Int64, 4), make([]atomic.Int64, 4)}}
	offer, ask := &pb.ObjectPieces{PiecesMetadata: []byte{1, 2, 3, 4, 5}}, &pb.ObjectPieces{PiecesMetadata: []byte{9}}
	no, na := int64(proto.Size(offer)), int64(proto.Size(ask))
	ihave := &pubsub.RPC{RPC: pubsubpb.RPC{Control: &pubsubpb.ControlMessage{
		Ihave: []*pubsubpb.ControlIHave{{MessageIDs: []string{"m"}}}}}}
	ni := int64(proto.Size(ihave.Control)) // one IHAVE, the whole control field
	base := len(smallTimelineCtl)
	at := func(s, typ, b int) int { return (s*len(tl.ctl)+base+typ)*tl.bins + b }
	synctest.Test(t, func(t *testing.T) {
		sg.read(0, "n2", wire.Have{Group: g, Offer: true}, offer) // before the slots: nothing
		start := time.Now()
		tl.startSlot(0, start)
		time.Sleep(75 * time.Millisecond) // bin 1
		sg.read(0, "n2", wire.Have{Group: g, Offer: true}, offer)
		sg.read(0, "stranger", wire.Want{Group: g}, ask)
		sg.read(1, "n2", wire.Chunk{Group: g, Index: 0}, &pb.ObjectPieces{Pieces: []byte{1, 2, 3, 4, 5, 6}})
		sg.wrote(2, "n1", []driver.WrittenChunk{{Group: g, Index: 0, Bytes: 3}, {Group: other, Index: 0, Bytes: 5}})
		time.Sleep(200 * time.Millisecond)
		tl.startSlot(1, start.Add(200*time.Millisecond)) // 75 ms into slot 2: bin 1
		sg.read(0, "n2", wire.Have{Group: g, Offer: true}, offer)
		tl.count(0, nil, ihave, false)     // gossipsub's IHAVE, received by node 0 in slot 2, bin 1
		time.Sleep(200 * time.Millisecond) // past the last slot's end
		sg.read(0, "n2", wire.Have{Group: g, Offer: true}, offer)
	})
	checks := []struct {
		what      string
		got, want int64
	}{
		{"node 0's offers received in slot 1, bin 1", tl.crx[0][at(0, 4, 1)].Load(), no},
		{"node 2's offers sent in slot 1, bin 1", tl.ctx[2][at(0, 4, 1)].Load(), no},
		{"node 0's asks received in slot 1, bin 1", tl.crx[0][at(0, 5, 1)].Load(), na},
		{"node 0's offers received in slot 2, bin 1", tl.crx[0][at(1, 4, 1)].Load(), no},
		{"node 2's offers sent in slot 2, bin 1", tl.ctx[2][at(1, 4, 1)].Load(), no},
		{"node 0's gossipsub IHAVE received in slot 2, bin 1", tl.crx[0][(1*len(tl.ctl)+0)*tl.bins+1].Load(), ni},
		{"node 0's JOINs received in slot 1, bin 1", tl.crx[0][at(0, 0, 1)].Load(), 0},
		{"node 1's aggregate data received in slot 1, bin 1", tl.rx[1][(0*tl.nk+1)*tl.bins+1].Load(), 6},
		{"node 2's aggregate data sent in slot 1, bin 1", tl.tx[2][(0*tl.nk+1)*tl.bins+1].Load(), 3},
		{"received after the last slot", tl.afterRx.Load(), no},
		{"sent after the last slot", tl.afterTx.Load(), no},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s: %d; want %d", c.what, c.got, c.want)
		}
	}
	var all [3][4]int64 // each node's control received, control sent, data received, data sent, over every bin
	for i := range 3 {
		for j := range tl.crx[i] {
			all[i][0] += tl.crx[i][j].Load()
			all[i][1] += tl.ctx[i][j].Load()
		}
		for j := range tl.rx[i] {
			all[i][2] += tl.rx[i][j].Load()
			all[i][3] += tl.tx[i][j].Load()
		}
	}
	if want := [3][4]int64{{2*no + na + ni, 0, 0, 0}, {0, 0, 6, 0}, {0, 2 * no, 0, 3}}; all != want {
		t.Errorf("each node's control in, out, data in, out over the bins: %v; want %v (no read before the slots, no stranger's send, no group outside the cell)", all, want)
	}
	for i := range 3 {
		for s := range 2 {
			for typ := range base {
				for b := range tl.bins {
					want := int64(0)
					if i == 0 && s == 1 && typ == 0 && b == 1 {
						want = ni // the IHAVE
					}
					if v := tl.crx[i][(s*len(tl.ctl)+typ)*tl.bins+b].Load() + tl.ctx[i][(s*len(tl.ctl)+typ)*tl.bins+b].Load(); v != want {
						t.Errorf("node %d, slot %d: gossipsub's %s counted %d; want %d", i, s+1, tl.ctl[typ], v, want)
					}
				}
			}
		}
	}
	tl.write(t, w, rec, 3)
	csv := smallTimelineRead(t, out)
	for _, line := range []string{"# outside gossipsub: seacast-go's Waggle binding;",
		"\n1,a,1,rx_ctl,sg_offer,100,", "\n1,b,2,tx_ctl,sg_offer,100,", "\n1,a,1,rx_ctl,sg_want,100,",
		"\n1,b,2,rx_data,aggregates,100,6\n", "\n1,b,2,tx_data,aggregates,100,3\n", "\n2,a,1,rx_ctl,sg_offer,100,",
		fmt.Sprintf("\n2,a,1,rx_ctl,ihave,100,%d\n", ni)} {
		if !strings.Contains(csv, line) {
			t.Errorf("the CSV has no %q:\n%s", line, csv)
		}
	}
	if strings.Contains(csv, ",sg_join,") || strings.Contains(csv, "\n1,a,1,rx_ctl,ihave,") {
		t.Errorf("the CSV has a JOIN, or an IHAVE in slot 1 (none was counted):\n%s", csv)
	}
}

// TestSmallTimelineSukun is the slot timeline's counts of sukunrt's woof package (smallSGSukun.message): a metadata
// message counts as woof_meta, received or sent, whatever its aggregate; a chunk message, the header's too, counts whole
// as its kind's data when its aggregate is the cell's, and not otherwise; and the CSV's header has the engine's line.
func TestSmallTimelineSukun(t *testing.T) {
	cut := [][]byte{{1}}
	sk := newSmallSGSukun([][][]byte{nil, cut}, 3, 2, smallSGWoofTimes{}, time.Second)
	tl, w, rec, out := smallTimelineRig(t, (&smallSG{sk: sk}).timelineExtra())
	if len(tl.ctl) != len(smallTimelineCtl)+1 || tl.ctl[len(smallTimelineCtl)] != "woof_meta" {
		t.Fatalf("control types %v; want gossipsub's then woof_meta", tl.ctl)
	}
	taps := make([]smallSGSukunTap, 3)
	for i := range taps {
		own := newSmallTracer(w, rec.arr[i])
		own.tl = tl
		taps[i] = smallSGSukunTap{first: make([]atomic.Int64, 2), own: own, tracer: newRecordingTracer(), kind: []int{0, 1},
			pub: []int{1, 1}, later: make([]atomic.Int32, 2)}
	}
	foreign := woof.AggregateID{Slot: 9}
	synctest.Test(t, func(t *testing.T) {
		tl.startSlot(0, time.Now())
		time.Sleep(125 * time.Millisecond) // bin 2
		sk.message(0, false, sk.ids[1], woof.KindMetadata, 7, taps[0])
		sk.message(0, false, foreign, woof.KindMetadata, 4, taps[0])
		sk.message(0, false, sk.ids[1], woof.KindHeaderChunk, 30, taps[0])
		sk.message(0, false, foreign, woof.KindChunk, 11, taps[0])
		sk.message(1, true, sk.ids[1], woof.KindMetadata, 7, taps[1])
		sk.message(1, true, sk.ids[1], woof.KindChunk, 20, taps[1])
	})
	meta := func(i int, sent bool) int64 {
		c := tl.crx[i]
		if sent {
			c = tl.ctx[i]
		}
		return c[len(smallTimelineCtl)*tl.bins+2].Load()
	}
	got := []int64{meta(0, false), meta(0, true), meta(1, true), tl.rx[0][1*tl.bins+2].Load(), tl.tx[1][1*tl.bins+2].Load(), tl.rx[0][2].Load()}
	if want := []int64{11, 0, 7, 30, 20, 0}; !slices.Equal(got, want) {
		t.Errorf("node 0's metadata in, out; node 1's out; node 0's aggregate data in; node 1's out; node 0's votes in: %v; want %v", got, want)
	}
	tl.write(t, w, rec, 3)
	csv := smallTimelineRead(t, out)
	for _, line := range []string{"# outside gossipsub: sukunrt's woof package;", "\n1,a,1,rx_ctl,woof_meta,150,11\n",
		"\n1,b,2,tx_ctl,woof_meta,150,7\n", "\n1,a,1,rx_data,aggregates,150,30\n", "\n1,b,2,tx_data,aggregates,150,20\n"} {
		if !strings.Contains(csv, line) {
			t.Errorf("the CSV has no %q:\n%s", line, csv)
		}
	}
}

// smallTimelineRead is the timeline's CSV.
func smallTimelineRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
