package pubsub

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// sampleFixture builds routers from a role string, one letter per router: S the sampler
// (DECLARED, duty NONE, subscribes to nothing), C a custodian of the column (DERIVED with every
// index, custody 8, subscribed), H a peer of high custody (ALL, duty FORWARD, subscribed), F a
// forwarder with no index of the column (DERIVED, custody 8, duty FORWARD, not subscribed). S is
// connected to every other router; the others are not connected to each other unless the test
// connects them. The base custody count is 8, so H is high and C is not.
type sampleFixture struct {
	roles  string
	hosts  []host.Host
	psubs  []*PubSub
	stores []*MapCellStore
	root   string
}

func newSampleFixture(t *testing.T, ctx context.Context, roles string, params TypeParams) *sampleFixture {
	n := len(roles)
	f := &sampleFixture{roles: roles, root: strings.Repeat("m", haveRootLen), stores: make([]*MapCellStore, n)}
	f.hosts = getDefaultHosts(t, n)
	table := &MapRoleTable{Joins: map[peer.ID]map[string]Join{}, IDs: map[peer.ID]NodeID{}}
	for i, h := range f.hosts {
		switch roles[i] {
		case 'S':
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestDeclared, Duty: DutyNone}}
		case 'C':
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestDerived, CustodyCount: 8, Duty: DutyForward}}
			table.IDs[h.ID()] = NodeID{1}
		case 'H':
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestAll, Duty: DutyForward}}
		case 'F':
			table.Joins[h.ID()] = map[string]Join{"col": {Interest: InterestDerived, CustodyCount: 8, Duty: DutyForward}}
			table.IDs[h.ID()] = NodeID{2}
		}
	}
	gparams := DefaultGossipSubParams()
	gparams.IDontWantMessageThreshold = 1
	f.psubs = getGossipsubsOptFn(ctx, f.hosts, func(i int, h host.Host) []Option {
		f.stores[i] = NewMapCellStore()
		T := &testObjectType{name: "col", params: params, topics: []string{"seg/col/0"}, store: f.stores[i],
			derived: func(_ string, id NodeID, j Join) ([]uint32, bool) {
				if j.CustodyCount == 0 || id[0] != 1 {
					return nil, false
				}
				return nil, true
			}}
		return []Option{
			WithGossipSubParams(gparams),
			WithMessageIdFn(seacastTestID),
			WithHaveBitmaps(seacastTestIndex),
			WithPhaseForwarding(func(topic string) bool { return topic != "seg/col/0" }, 2),
			WithSeacast([]ObjectType{T}, nil),
			WithSeacastLimits(SeacastLimits{PendingPerPeer: DefaultSeacastLimits.PendingPerPeer, LiveWindow: 2, BaseCustody: 8}),
			WithSeacastRoles(table),
		}
	})
	for i := range f.hosts {
		if roles[i] == 'C' || roles[i] == 'H' {
			if _, err := f.psubs[i].Subscribe("seg/col/0"); err != nil {
				t.Fatal(err)
			}
		}
		if i > 0 {
			connect(t, f.hosts[0], f.hosts[i])
		}
	}
	time.Sleep(2 * time.Second)
	return f
}

func (f *sampleFixture) gs(i int) *GossipSubRouter  { return f.psubs[i].rt.(*GossipSubRouter) }
func (f *sampleFixture) ctr(i int) *SeacastCounters { return f.gs(i).seacast.ctr }
func (f *sampleFixture) index(p peer.ID) int {
	for i, h := range f.hosts {
		if h.ID() == p {
			return i
		}
	}
	return -1
}
func (f *sampleFixture) publish(t *testing.T, i int, index byte) {
	if err := f.psubs[i].Publish("seg/col/0", append([]byte(f.root+string(index)), []byte(strings.Repeat("x", 64))...)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
}
func (f *sampleFixture) status(index uint32) SampleReport {
	for _, r := range f.psubs[0].SeacastSampleStatus(0) {
		if r.Index == index {
			return r
		}
	}
	return SampleReport{Status: 255}
}

var sampleParams = TypeParams{Eager: true, RNode: 2, RouteHops: 1, SampleRetry: 2 * time.Second, SampleRetry2: 500 * time.Millisecond, SampleOutstanding: 4}

// TestSeacastSamplerHonest is known answer 9's honest, uncongested case: two samples go out at
// once in the first phase, one standing WANT to each of two custodians (never two to one peer),
// before the cells exist at the custodians; the cells published later serve the standing
// requests, both samples arrive, and no second-phase ask is made.
func TestSeacastSamplerHonest(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f := newSampleFixture(t, ctx, "SCC", sampleParams)
		connect(t, f.hosts[1], f.hosts[2]) // the custodians share the column's mesh
		time.Sleep(2 * time.Second)
		f.psubs[0].SeacastSample(0, []SampleItem{{f.root, 1}, {f.root, 2}})
		time.Sleep(100 * time.Millisecond)
		if f.ctr(0).Samples.Load() != 2 || f.ctr(0).SamplesFirst.Load() != 2 || f.ctr(0).SamplesSecond.Load() != 0 {
			t.Fatalf("the first phase: samples %d, first-phase asks %d, second %d; want 2 2 0", f.ctr(0).Samples.Load(), f.ctr(0).SamplesFirst.Load(), f.ctr(0).SamplesSecond.Load())
		}
		if f.ctr(1).StandingKept.Load()+f.ctr(2).StandingKept.Load() != 2 || f.ctr(1).StandingKept.Load() != 1 {
			t.Fatalf("one standing request per custodian: C1 kept %d, C2 kept %d; want 1 1", f.ctr(1).StandingKept.Load(), f.ctr(2).StandingKept.Load())
		}
		a, b := f.status(1), f.status(2)
		if len(a.Asks) != 1 || len(b.Asks) != 1 || a.Asks[0].Peer == b.Asks[0].Peer || a.Asks[0].Phase != 1 || a.Asks[0].Routed {
			t.Fatalf("the asks: %+v %+v; want one each, to distinct peers, phase 1, not routed", a.Asks, b.Asks)
		}
		f.publish(t, 1, 1)
		f.publish(t, 1, 2)
		if f.ctr(0).SamplesArrived.Load() != 2 || f.status(1).Status != SampleArrived || f.status(2).Status != SampleArrived || f.ctr(0).AdmittedByWant.Load() != 2 {
			t.Fatalf("after the cells: arrived %d, statuses %s %s, admitted %d; want 2 arrived arrived 2", f.ctr(0).SamplesArrived.Load(), f.status(1).Status, f.status(2).Status, f.ctr(0).AdmittedByWant.Load())
		}
		time.Sleep(3 * time.Second) // the first-phase waits end: nothing more is asked
		if f.ctr(0).SamplesAsked.Load() != 2 || f.ctr(0).SamplesSecond.Load() != 0 || f.ctr(0).SamplesMissing.Load() != 0 {
			t.Fatalf("after the waits: asks %d, second-phase %d, missing %d; want 2 0 0", f.ctr(0).SamplesAsked.Load(), f.ctr(0).SamplesSecond.Load(), f.ctr(0).SamplesMissing.Load())
		}
	})
}

// TestSeacastSamplerHighCustodySecondPhase: with one custodian and one peer of high custody, the
// first sample takes the custodian and the second, which only high custody could serve, waits
// SAMPLE_RETRY exactly and is asked of the high-custody peer in the second phase.
func TestSeacastSamplerHighCustodySecondPhase(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f := newSampleFixture(t, ctx, "SCH", sampleParams)
		f.psubs[0].SeacastSample(0, []SampleItem{{f.root, 1}, {f.root, 2}})
		time.Sleep(100 * time.Millisecond)
		if f.ctr(0).SamplesFirst.Load() != 1 || f.ctr(0).SamplesDeferred.Load() != 1 || f.ctr(2).WantsV4.Load() != 0 || f.ctr(1).WantsV4.Load() != 1 {
			t.Fatalf("the first phase: first-phase asks %d, deferred %d, H saw %d WANTs, C saw %d; want 1 1 0 1", f.ctr(0).SamplesFirst.Load(), f.ctr(0).SamplesDeferred.Load(), f.ctr(2).WantsV4.Load(), f.ctr(1).WantsV4.Load())
		}
		// The custodian is honest: its cell arrives within the first phase's wait, so only the
		// deferred sample reaches SAMPLE_RETRY. (Without this both waits fire at one instant and
		// either sample may take the high-custody peer.)
		f.publish(t, 1, 1)
		if f.ctr(0).SamplesArrived.Load() != 1 || f.status(1).Status != SampleArrived {
			t.Fatalf("the custodian's cell: arrived %d, status %s; want 1 arrived", f.ctr(0).SamplesArrived.Load(), f.status(1).Status)
		}
		time.Sleep(sampleParams.SampleRetry - 1300*time.Millisecond) // 1.8 s after the draw
		if f.ctr(2).WantsV4.Load() != 0 {
			t.Fatalf("H asked before SAMPLE_RETRY")
		}
		time.Sleep(300 * time.Millisecond) // 2.1 s: the wait fired at 2.0 s and the WANT crossed the link
		if f.ctr(2).WantsV4.Load() != 1 || f.ctr(0).SamplesSecond.Load() != 1 || len(f.status(2).Asks) != 1 || f.roles[f.index(f.status(2).Asks[0].Peer)] != 'H' || f.status(2).Asks[0].Phase != 2 {
			t.Fatalf("at SAMPLE_RETRY: H saw %d WANTs, second-phase asks %d, the deferred sample's asks %+v; want 1 1 and one second-phase ask of H", f.ctr(2).WantsV4.Load(), f.ctr(0).SamplesSecond.Load(), f.status(2).Asks)
		}
		f.publish(t, 2, 2)
		if f.ctr(0).SamplesArrived.Load() != 2 || f.status(2).Status != SampleArrived {
			t.Fatalf("after the high-custody peer's cell: arrived %d, status %s; want 2 arrived", f.ctr(0).SamplesArrived.Load(), f.status(2).Status)
		}
	})
}

// TestSeacastSamplerWithholding: the custodians never deliver. The sample's first peer is parked
// for the group at SAMPLE_RETRY exactly and the sample asked of the other custodian in the second
// phase; after SAMPLE_RETRY2 that peer is parked and the high-custody peer asked; after another
// SAMPLE_RETRY2 no fresh link is left and the sample is missing, three distinct peers asked. A
// cell published late at the second custodian still arrives (the standing request and the
// admission live), and the first custodian's later copy is admitted and acknowledged as a
// duplicate: A asked, the retry asks B, B answers, A's late copy admitted and acknowledged.
func TestSeacastSamplerWithholding(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f := newSampleFixture(t, ctx, "SCCH", sampleParams)
		f.psubs[0].SeacastSample(0, []SampleItem{{f.root, 3}})
		time.Sleep(100 * time.Millisecond)
		first := f.status(3).Asks[0].Peer
		mid := encodeWant(f.root, 3)
		parked := func(p peer.ID) bool {
			var v bool
			done := make(chan struct{})
			f.gs(0).p.eval <- func() { v = f.gs(0).peerParkedFor(p, mid); close(done) }
			<-done
			return v
		}
		time.Sleep(sampleParams.SampleRetry - 200*time.Millisecond)
		if parked(first) || len(f.status(3).Asks) != 1 {
			t.Fatalf("before SAMPLE_RETRY: the first peer parked %v, asks %d; want false 1", parked(first), len(f.status(3).Asks))
		}
		time.Sleep(200 * time.Millisecond)
		r := f.status(3)
		if !parked(first) || len(r.Asks) != 2 || r.Asks[1].Phase != 2 || r.Asks[1].Peer == first || f.roles[f.index(r.Asks[1].Peer)] != 'C' {
			t.Fatalf("at SAMPLE_RETRY: parked %v, asks %+v; want the first peer parked and a second-phase ask of the other custodian", parked(first), r.Asks)
		}
		second := r.Asks[1].Peer
		time.Sleep(sampleParams.SampleRetry2)
		r = f.status(3)
		if !parked(second) || len(r.Asks) != 3 || f.roles[f.index(r.Asks[2].Peer)] != 'H' {
			t.Fatalf("after SAMPLE_RETRY2: the second peer parked %v, asks %+v; want parked and the high-custody peer asked last", parked(second), r.Asks)
		}
		time.Sleep(sampleParams.SampleRetry2)
		r = f.status(3)
		if r.Status != SampleMissing || f.ctr(0).SamplesMissing.Load() != 1 || f.ctr(0).SamplesAsked.Load() != 3 {
			t.Fatalf("after the hunt: status %s, missing %d, asks %d; want missing 1 3", r.Status, f.ctr(0).SamplesMissing.Load(), f.ctr(0).SamplesAsked.Load())
		}
		seen := map[peer.ID]bool{}
		for _, a := range r.Asks {
			if seen[a.Peer] {
				t.Fatalf("a peer asked twice for the same block: %+v", r.Asks)
			}
			seen[a.Peer] = true
		}
		// The late answer: the second custodian publishes the cell; its standing request serves S.
		f.publish(t, f.index(second), 3)
		if f.status(3).Status != SampleArrived || f.ctr(0).AdmittedByWant.Load() != 1 || f.ctr(0).Accepted.Load() != 1 {
			t.Fatalf("the late answer: status %s, admitted %d, accepted %d; want arrived 1 1", f.status(3).Status, f.ctr(0).AdmittedByWant.Load(), f.ctr(0).Accepted.Load())
		}
		// The first custodian's copy, later still: admitted by the registration and acknowledged.
		f.publish(t, f.index(first), 3)
		if f.ctr(0).AdmittedByWant.Load() != 2 || f.ctr(0).DupAcked.Load() != 1 || f.ctr(0).Accepted.Load() != 1 {
			t.Fatalf("A's late copy: admitted %d, dup acked %d, accepted %d; want 2 1 1", f.ctr(0).AdmittedByWant.Load(), f.ctr(0).DupAcked.Load(), f.ctr(0).Accepted.Load())
		}
	})
}

// TestSeacastSamplerOutstanding: with SAMPLE_OUTSTANDING of one, two samples whose first-phase
// peers stay silent both reach the second phase at SAMPLE_RETRY; one takes the slot and the other
// is held until that wait ends, then asked.
func TestSeacastSamplerOutstanding(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		p := sampleParams
		p.SampleOutstanding = 1
		f := newSampleFixture(t, ctx, "SCCCC", p)
		f.psubs[0].SeacastSample(0, []SampleItem{{f.root, 1}, {f.root, 2}})
		time.Sleep(p.SampleRetry + 100*time.Millisecond)
		held, waiting := 0, 0
		for _, i := range []uint32{1, 2} {
			switch f.status(i).Status {
			case SampleHeld:
				held++
			case SampleWaiting:
				waiting++
			}
		}
		if held != 1 || waiting != 1 || f.ctr(0).SamplesHeld.Load() != 1 || f.ctr(0).SamplesSecond.Load() != 1 {
			t.Fatalf("at SAMPLE_RETRY under the cap: held %d waiting %d (counter %d), second-phase asks %d; want 1 1 1 1", held, waiting, f.ctr(0).SamplesHeld.Load(), f.ctr(0).SamplesSecond.Load())
		}
		// The slot frees when the wait ends; resample re-asks the same sample first (the draft's
		// order), so it retakes the slot and the held one waits on; when that sample has no fresh
		// peer left it is missing, the slot frees, and the held one is asked and, with no fresh peer
		// of its own, missing too: four asks over two samples, no peer asked twice.
		time.Sleep(p.SampleRetry2)
		if f.ctr(0).SamplesSecond.Load() != 2 || f.ctr(0).SamplesHeld.Load() != 1 {
			t.Fatalf("after the first slot: second-phase asks %d, held %d; want 2 1", f.ctr(0).SamplesSecond.Load(), f.ctr(0).SamplesHeld.Load())
		}
		time.Sleep(p.SampleRetry2)
		if f.ctr(0).SamplesMissing.Load() != 2 || f.ctr(0).SamplesAsked.Load() != 4 || f.status(1).Status != SampleMissing || f.status(2).Status != SampleMissing {
			t.Fatalf("after the hunt: missing %d, asks %d, statuses %s %s; want 2 4 missing missing", f.ctr(0).SamplesMissing.Load(), f.ctr(0).SamplesAsked.Load(), f.status(1).Status, f.status(2).Status)
		}
		seen := map[peer.ID]bool{}
		for _, i := range []uint32{1, 2} {
			for _, a := range f.status(i).Asks {
				if seen[a.Peer] {
					t.Fatalf("a peer asked twice for the block: %+v %+v", f.status(1).Asks, f.status(2).Asks)
				}
				seen[a.Peer] = true
			}
		}
	})
}

// TestSeacastSamplerExpiry: a sample waiting when its group expires is expired, and its wait
// makes no further ask.
func TestSeacastSamplerExpiry(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f := newSampleFixture(t, ctx, "SCC", sampleParams)
		f.psubs[0].SeacastSample(0, []SampleItem{{f.root, 1}})
		time.Sleep(100 * time.Millisecond)
		f.psubs[0].SeacastExpire([]string{f.root})
		time.Sleep(100 * time.Millisecond)
		if f.status(1).Status != SampleExpired || f.ctr(0).SamplesExpired.Load() != 1 {
			t.Fatalf("after the expiry: status %s, expired %d; want expired 1", f.status(1).Status, f.ctr(0).SamplesExpired.Load())
		}
		time.Sleep(sampleParams.SampleRetry + time.Second)
		if f.ctr(0).SamplesAsked.Load() != 1 || f.ctr(0).SamplesMissing.Load() != 0 {
			t.Fatalf("after the wait: asks %d, missing %d; want 1 0", f.ctr(0).SamplesAsked.Load(), f.ctr(0).SamplesMissing.Load())
		}
	})
}
