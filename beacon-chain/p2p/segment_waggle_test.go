package p2p

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	mock "github.com/OffchainLabs/prysm/v7/beacon-chain/blockchain/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/db"
	testDB "github.com/OffchainLabs/prysm/v7/beacon-chain/db/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	dto "github.com/prometheus/client_model/go"
	wconn "github.com/sukunrt/go-waggle/conn"
)

// TestSegmentsOnWaggleLeaveGossipsub: with --seacast-waggle, the subscription allowlist
// leaves the segment topic out while it keeps the envelope topic, the router gets no SEACAST
// options and still builds, and the payload type the Waggle node reads is made. Without an uplink
// the node does not start.
func TestSegmentsOnWaggleLeaveGossipsub(t *testing.T) {
	seacastGloasConfig(t)
	cfg := params.BeaconConfig()
	digest := params.ForkDigest(cfg.GloasForkEpoch)
	segmentTopic := fmt.Sprintf(ExecutionPayloadSegmentTopicFormat, digest) + (&Service{}).Encoding().ProtocolSuffix()
	envelopeTopic := fmt.Sprintf(ExecutionPayloadEnvelopeTopicFormat, digest) + (&Service{}).Encoding().ProtocolSuffix()

	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
	defer reset()
	filt := pubsub.NewAllowlistSubscriptionFilter((&Service{}).allTopicStrings()...)
	require.Equal(t, true, filt.CanSubscribe(envelopeTopic), "the envelope topic")
	require.Equal(t, false, filt.CanSubscribe(segmentTopic), "the segment topic")

	s := &Service{cfg: &Config{QueueSize: 600}}
	opts, err := s.pubsubOptions()
	require.NoError(t, err)
	require.NotNil(t, s.segmentPayloadType)
	require.Equal(t, true, s.segmentDriver == nil, "the router got the SEACAST hooks")
	require.NoError(t, newRouter(t, opts))
	require.Equal(t, pubsub.DefaultGossipSubParams().MaxIHaveMessages, pubsubGossipParam().MaxIHaveMessages)

	reset2 := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true})
	defer reset2()
	s = &Service{cfg: &Config{QueueSize: 600}}
	_, err = s.pubsubOptions()
	require.ErrorContains(t, "seacast-uplink-mbps", err)
}

// TestSegmentWaggleTopic checks that both Waggle topics use Silver's digest and message names.
func TestSegmentWaggleTopic(t *testing.T) {
	digest := [4]byte{0xaa, 0xbb, 0xcc, 0xdd}
	require.Equal(t, "\xaa\xbb\xcc\xddexecution_payload_segment", segmentWaggleTopic(digest))
	require.Equal(t, "\xaa\xbb\xcc\xddbeacon_aggregate_and_proof_segment", aggregateWaggleTopic(digest))
}

func TestAggregateSegmentsOnWaggleLeaveGossipsub(t *testing.T) {
	seacastPQConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{
		EnableSegmentedPayloadGossip:   true,
		EnableSegmentedAggregateGossip: true,
		SeacastWaggle:                  true,
		SeacastUplinkMbps:              100,
		SeacastAggregateRule:           "silver",
	}))
	s := &Service{cfg: &Config{QueueSize: 600}}
	digest := params.ForkDigest(params.BeaconConfig().PQForkEpoch)
	allowed := pubsub.NewAllowlistSubscriptionFilter(s.allTopicStrings()...)
	whole := fmt.Sprintf(AggregateAndProofSubnetTopicFormat, digest) + s.Encoding().ProtocolSuffix()
	require.Equal(t, true, allowed.CanSubscribe(whole))
	require.Equal(t, false, allowed.CanSubscribe(s.aggregateSegmentTopic(digest)))

	_, err := s.pubsubOptions()
	require.NoError(t, err)
	require.NotNil(t, s.segmentAggregateType)
	require.Equal(t, segmentgossip.AggregateRuleForwardAll, s.segmentAggregateType.Rule())
	require.Equal(t, true, s.segmentDriver == nil, "the router runs with the SEACAST hooks")
}

// TestWagglePublishPlacePerType: a node on Waggle that runs both types keeps one publish place per
// type, so a payload waiting for the node holds no aggregate back; a node that runs the payload alone
// has no place for an aggregate.
func TestWagglePublishPlacePerType(t *testing.T) {
	seacastPQConfig(t)
	t.Cleanup(features.InitWithReset(&features.Flags{
		EnableSegmentedPayloadGossip:   true,
		EnableSegmentedAggregateGossip: true,
		SeacastWaggle:                  true,
		SeacastUplinkMbps:              100,
	}))
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	s := &Service{cfg: &Config{QueueSize: 600}, ctx: ctx, cancel: cancel, host: h, genesisTime: time.Now()}
	_, err = s.pubsubOptions()
	require.NoError(t, err)
	s.segmentWaggle, err = newSegmentWaggle(h)
	require.NoError(t, err)
	t.Cleanup(s.segmentWaggle.close)
	acceptAggregate := func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
		return pubsub.ValidationAccept
	}
	both, payloadAlone := [4]byte{1}, [4]byte{2}
	require.NoError(t, s.JoinSegmentWaggle(both, acceptAll, acceptAggregate, nil))
	require.NoError(t, s.JoinSegmentWaggle(payloadAlone, acceptAll, nil, nil))

	n := s.segmentWaggle.node(both)
	releasePayload, ok := n.Reserve(seacast.TypePayload)
	require.Equal(t, true, ok, "the payload's place")
	_, ok = n.Reserve(seacast.TypePayload)
	require.Equal(t, false, ok, "a second payload while the first holds the place")
	releaseAggregate, ok := n.Reserve(segmentgossip.TypeAggregate)
	require.Equal(t, true, ok, "the aggregate's place while a payload holds the payload's")
	_, ok = n.Reserve(segmentgossip.TypeAggregate)
	require.Equal(t, false, ok, "a second aggregate while the first holds the place")
	releasePayload()
	releasePayload, ok = n.Reserve(seacast.TypePayload)
	require.Equal(t, true, ok, "the payload's place once released, the aggregate's still held")
	releasePayload()
	releaseAggregate()

	_, ok = s.segmentWaggle.node(payloadAlone).Reserve(segmentgossip.TypeAggregate)
	require.Equal(t, false, ok, "an aggregate on a node that runs the payload alone")
}

// TestWaggleOnTheHostOnlyWithTheFlag: with the payload's segments on, a service without
// --seacast-waggle serves no /waggle/1.0; with it the host serves it until Stop.
func TestWaggleOnTheHostOnlyWithTheFlag(t *testing.T) {
	seacastGloasConfig(t)
	serves := func(s *Service) bool {
		return slices.Contains(s.host.Mux().Protocols(), protocol.ID(wconn.WaggleProtocolID))
	}
	newService := func(db db.ReadOnlyDatabaseWithSeqNum) *Service {
		s, err := NewService(t.Context(), &Config{StateNotifier: &mock.MockStateNotifier{}, DB: db, QueueSize: 600})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, s.host.Close()) })
		return s
	}

	db := testDB.SetupDB(t)
	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 100})
	s := newService(db)
	reset()
	require.Equal(t, true, s.segmentWaggle == nil)
	require.Equal(t, false, serves(s), "/waggle/1.0 without the flag")
	require.NoError(t, s.Stop())

	reset = features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
	defer reset()
	s = newService(db)
	require.NotNil(t, s.segmentPayloadType)
	require.Equal(t, true, serves(s), "/waggle/1.0 with the flag")
	require.NoError(t, s.Stop())
	require.Equal(t, false, serves(s), "/waggle/1.0 after Stop")
	require.ErrorIs(t, s.JoinSegmentWaggle([4]byte{1}, acceptAll, nil, nil), errSegmentWaggleOff, "a join after Stop")
}

func acceptAll(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult {
	return pubsub.ValidationAccept
}

// TestJoinSegmentWaggleNeedsTheFlag: a service without --seacast-waggle runs no node on Waggle.
func TestJoinSegmentWaggleNeedsTheFlag(t *testing.T) {
	s := &Service{}
	require.ErrorIs(t, s.JoinSegmentWaggle([4]byte{1}, acceptAll, nil, nil), errSegmentWaggleOff)
	s.LeaveSegmentWaggle([4]byte{1}) // a no-op
}

// waggleService is a p2p service with --seacast-waggle on a loopback host of its own, without a
// gossipsub router, and the accept hook its sync service would give it: a reassembler, as the
// payload's accept path verifies a segment, and the group noted when it opens. While hold is set,
// the hook says so on entered and waits for hold to close. The groups the node decodes are kept in
// decoded, in the order the node hands them over.
type waggleService struct {
	s     *Service
	reasm *segments.Reassembler

	mu        sync.Mutex
	calls     map[uint32]int // the hook's runs, by index
	groups    map[string]int // the hook's runs, by group
	rejected  int
	completed int
	hold      chan struct{}
	entered   chan struct{}
	decoded   []DecodedSegmentGroup
}

// onDecoded keeps a group the node decoded.
func (w *waggleService) onDecoded(p DecodedSegmentGroup) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.decoded = append(w.decoded, p)
}

// decodedGroups is the groups the node decoded, in order.
func (w *waggleService) decodedGroups() []DecodedSegmentGroup {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.decoded)
}

func (w *waggleService) accept(_ context.Context, pb *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult {
	w.mu.Lock()
	hold, entered := w.hold, w.entered
	w.mu.Unlock()
	if hold != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-hold
	}
	seg, h, err := segments.FromProto(pb)
	if err != nil {
		return pubsub.ValidationReject
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls[seg.Index]++
	w.groups[string(seg.Group)]++
	complete, err := w.reasm.Add(h, seg)
	if err != nil {
		w.rejected++
		return pubsub.ValidationReject
	}
	d := seg.Descriptor
	w.s.SegmentGroupSeen(bytesutil.ToBytes32(seg.Group), "waggle", int(d.Count), int(d.Required())) // lint:ignore uintcast -- bounded by segments.MaxSegments.
	if complete != nil {
		w.completed++
	}
	return pubsub.ValidationAccept
}

func (w *waggleService) state() (completed, maxCalls, rejected int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.calls {
		maxCalls = max(maxCalls, c)
	}
	return w.completed, maxCalls, w.rejected
}

const waggleTestSlot = 7

// waggleServices starts count services with --seacast-waggle at slot waggleTestSlot, each with its
// node at the current fork digest, all connected to each other. It returns once each has a link up
// with every other, after a setup delay of two heartbeats for the nodes' relations to form.
func waggleServices(t *testing.T, count int) ([]*waggleService, [4]byte) {
	t.Helper()
	params.SetupTestConfigCleanup(t)
	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true, SeacastWaggle: true, SeacastUplinkMbps: 100})
	t.Cleanup(reset)
	genesis := time.Now().Add(-waggleTestSlot * params.BeaconConfig().SlotDuration())
	root := bytesutil.PadTo([]byte{'A'}, 32)

	svcs := make([]*waggleService, count)
	var digest [4]byte
	for i := range svcs {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, h.Close()) })
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		s := &Service{cfg: &Config{QueueSize: 600}, ctx: ctx, cancel: cancel, host: h, genesisTime: genesis, genesisValidatorsRoot: root}
		_, err = s.pubsubOptions()
		require.NoError(t, err)
		s.segmentWaggle, err = newSegmentWaggle(h)
		require.NoError(t, err)
		t.Cleanup(s.segmentWaggle.close)
		digest, err = s.currentForkDigest()
		require.NoError(t, err)
		reasm, err := segments.NewReassembler(segments.ReassemblerConfig{AllowUnauthenticated: true})
		require.NoError(t, err)
		svcs[i] = &waggleService{s: s, reasm: reasm, calls: map[uint32]int{}, groups: map[string]int{}}
		require.NoError(t, s.JoinSegmentWaggle(digest, svcs[i].accept, nil, svcs[i].onDecoded))
	}
	for i, a := range svcs {
		for _, b := range svcs[i+1:] {
			require.NoError(t, a.s.host.Connect(t.Context(), peer.AddrInfo{ID: b.s.host.ID(), Addrs: b.s.host.Addrs()}))
		}
	}
	require.Eventually(t, func() bool {
		for _, w := range svcs {
			if len(w.s.segmentWaggle.node(digest).Peers()) != len(svcs)-1 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "the links did not come up")
	time.Sleep(2 * gossipSubHeartbeatInterval) // the setup delay
	return svcs, digest
}

// waggleTestGroup is a coded group of count segments, threshold of them needed, for slot
// waggleTestSlot; seed tells groups apart.
func waggleTestGroup(t *testing.T, count, threshold int, seed byte) []*segments.SegmentMessage {
	t.Helper()
	hasher, err := segments.HasherByID(segments.HashSHA256)
	require.NoError(t, err)
	segs, err := segments.BuildCodedSegmentMessages(waggleTestMessage(threshold, seed), waggleTestSegmentSize, count-threshold, hasher)
	require.NoError(t, err)
	require.NoError(t, segments.WithContext(segs, hasher, waggleTestSlot, bytes.Repeat([]byte{seed}, 32)))
	require.Equal(t, count, len(segs))
	require.Equal(t, threshold, int(segs[0].Descriptor.Required()))
	return segs
}

// requireDecodedOnce checks that the node of every service but the first, the source, decoded segs'
// group once and handed over its key, its slot, its encoding and its message (waggleTestMessage at
// threshold and seed), and that the source's node decoded nothing.
func requireDecodedOnce(t *testing.T, svcs []*waggleService, segs []*segments.SegmentMessage, threshold int, seed byte) {
	t.Helper()
	want := DecodedSegmentGroup{
		Group:     bytesutil.ToBytes32(segs[0].Group),
		Slot:      waggleTestSlot,
		Encoding:  segs[0].Descriptor.Encoding,
		Committed: waggleTestMessage(threshold, seed),
	}
	for i, w := range svcs[1:] {
		decoded := w.decodedGroups()
		require.Equal(t, 1, len(decoded), "service %d's node decoded the group other than once", i+1)
		require.DeepEqual(t, want, decoded[0])
	}
	require.Equal(t, 0, len(svcs[0].decodedGroups()), "the source decoded its own group")
}

// waggleTestSegmentSize is the segment size of waggleTestGroup's groups.
const waggleTestSegmentSize = 1024

// waggleTestMessage is the message waggleTestGroup cuts: threshold segments' worth of bytes.
func waggleTestMessage(threshold int, seed byte) []byte {
	msg := make([]byte, threshold*waggleTestSegmentSize)
	for i := range msg {
		msg[i] = byte(i*7) ^ seed
	}
	return msg
}

// TestBroadcastSegmentsOverWaggle: five services with --seacast-waggle on loopback hosts,
// fully connected, each running the payload's node at the current fork digest. One service publishes
// a coded group of 66 segments, 33 of them needed, through BroadcastSegments. Every other service's
// accept hook completes the group once, and in the half second after the last completion no hook
// has run twice on an index. Every other service's node decodes the group once, and hands over the
// group's key, its slot, its encoding and the message. No service has a gossipsub router, so a
// publish or a receive that reached gossipsub would panic.
func TestBroadcastSegmentsOverWaggle(t *testing.T) {
	const count, threshold = 66, 33
	svcs, _ := waggleServices(t, 5)
	segs := waggleTestGroup(t, count, threshold, 0xbb)

	arrived := waggleEvents(t, "Accept")
	require.NoError(t, svcs[0].s.BroadcastSegments(t.Context(), segs))
	require.Equal(t, count, svcs[0].s.segmentPayloadType.IndexCount(string(segs[0].Group)), "the source noted its group")
	require.Eventually(t, func() bool {
		for _, w := range svcs[1:] {
			if c, _, _ := w.state(); c == 0 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "not every service completed the group")
	time.Sleep(500 * time.Millisecond) // the stragglers
	for i, w := range svcs[1:] {
		completed, maxCalls, rejected := w.state()
		t.Logf("service %d: completed %d, most runs on one index %d, rejected %d", i+1, completed, maxCalls, rejected)
		require.Equal(t, 1, completed)
		require.Equal(t, 1, maxCalls)
		require.Equal(t, 0, rejected)
	}
	requireDecodedOnce(t, svcs, segs, threshold, 0xbb)
	// The nodes' counters are exported: each receiver took in at least K chunks in frames, which
	// the node's Accept counts.
	got := waggleEvents(t, "Accept") - arrived
	t.Logf("chunks taken in from frames, as exported: %.0f", got)
	require.Equal(t, true, got >= float64((len(svcs)-1)*threshold), "%.0f chunks taken in, as exported", got)
}

// waggleEvents is the nodes' exported count of the rule named counter.
func waggleEvents(t *testing.T, counter string) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, segmentWaggleMetrics.events.WithLabelValues(counter).Write(m))
	return m.GetCounter().GetValue()
}

// TestBroadcastSegmentsWaggleKeepsTheDeadline: while the source's node is busy with a received
// segment's accept hook, BroadcastSegments returns ErrSegmentsNotEnqueued at its caller's deadline,
// so that the caller's fallback to the whole envelope is not held up. A second publish of the type
// waits under its own deadline, and returns at it the same way. Once the node is free, it publishes
// neither group its callers gave up on: in the second after, no segment of them reaches the other
// service, and the node's Publish with an ended context publishes nothing. A caller whose context
// has ended already gets ErrSegmentsNotEnqueued before its batch is converted. The node's place for
// a publish is free again once the publishes given up on have returned, and after a batch that fails
// conversion: the next publish goes out.
func TestBroadcastSegmentsWaggleKeepsTheDeadline(t *testing.T) {
	svcs, digest := waggleServices(t, 2)
	src, other := svcs[0], svcs[1]
	hold := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hold) }) }
	defer release()
	time.AfterFunc(3*time.Second, release) // a publish that waits for the node returns, late
	src.mu.Lock()
	src.hold, src.entered = hold, make(chan struct{}, 1)
	src.mu.Unlock()

	require.NoError(t, other.s.BroadcastSegments(t.Context(), waggleTestGroup(t, 8, 4, 0xcc)))
	select {
	case <-src.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the source's node never ran its accept hook")
	}

	late, next := waggleTestGroup(t, 8, 4, 0xdd), waggleTestGroup(t, 8, 4, 0xee)
	const deadline = 300 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	start := time.Now()
	err := src.s.BroadcastSegments(ctx, late)
	took := time.Since(start)
	t.Logf("BroadcastSegments returned %v after %v, the node busy", err, took)
	require.ErrorIs(t, err, ErrSegmentsNotEnqueued)
	require.Equal(t, true, took < deadline+500*time.Millisecond, "returned %v after the deadline", took-deadline)
	ctx2, cancel2 := context.WithTimeout(t.Context(), deadline)
	defer cancel2()
	start = time.Now()
	err = src.s.BroadcastSegments(ctx2, next)
	took = time.Since(start)
	t.Logf("a second BroadcastSegments returned %v after %v, the node busy", err, took)
	require.ErrorIs(t, err, ErrSegmentsNotEnqueued)
	require.ErrorContains(t, "did not take the group in time", err, "a second publish while the node is busy")
	require.Equal(t, true, took >= deadline-50*time.Millisecond, "the second publish returned %v, before its deadline", took)
	require.Equal(t, true, took < deadline+500*time.Millisecond, "returned %v after the deadline", took-deadline)
	release()
	time.Sleep(time.Second)
	other.mu.Lock()
	got, gotNext := other.groups[string(late[0].Group)], other.groups[string(next[0].Group)]
	other.mu.Unlock()
	require.Equal(t, 0, got, "the group given up on was published later")
	require.Equal(t, 0, gotNext, "the second group given up on was published later")

	ended, end := context.WithCancel(t.Context())
	end()
	pbs := make([]*ethpb.ExecutionPayloadSegment, len(late))
	for i, m := range late {
		pbs[i], err = m.ToProto()
		require.NoError(t, err)
	}
	res, err := src.s.segmentWaggle.node(digest).Publish(ended, pbs)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 0, res.PeersAdmitted, "a publish with an ended context")
	// A segment without a descriptor fails conversion, so only the check before it gives this error.
	require.ErrorIs(t, src.s.BroadcastSegments(ended, []*segments.SegmentMessage{{}}), ErrSegmentsNotEnqueued)

	n := src.s.segmentWaggle.node(digest)
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if give, ok := n.Reserve(seacast.TypePayload); ok {
			give()
			break
		}
		if time.Now().After(end) {
			t.Fatal("the publish given up on never gave the node's place back")
		}
	}
	require.ErrorContains(t, "could not convert", src.s.BroadcastSegments(t.Context(), []*segments.SegmentMessage{{}}))
	require.NoError(t, src.s.BroadcastSegments(t.Context(), waggleTestGroup(t, 8, 4, 0xff)), "the publish after a failed conversion")
}

// TestSegmentWaggleLeaveWhileBusy: while the node at a digest is busy with a received segment's accept
// hook, LeaveSegmentWaggle waits for it to stop, and meanwhile neither a lookup nor a publish at the
// digest waits: the publish finds no node (ErrSegmentsNoPeers) at once. A join at the digest made
// during the stop returns only once the old node has stopped, and its new node links to the peer.
func TestSegmentWaggleLeaveWhileBusy(t *testing.T) {
	svcs, digest := waggleServices(t, 2)
	src, other := svcs[0], svcs[1]
	hold := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hold) }) }
	defer release()
	time.AfterFunc(5*time.Second, release)
	src.mu.Lock()
	src.hold, src.entered = hold, make(chan struct{}, 1)
	src.mu.Unlock()
	require.NoError(t, other.s.BroadcastSegments(t.Context(), waggleTestGroup(t, 8, 4, 0xee)))
	select {
	case <-src.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the node never ran its accept hook")
	}
	old := src.s.segmentWaggle.node(digest)
	require.NotNil(t, old)

	left := make(chan struct{})
	go func() {
		src.s.LeaveSegmentWaggle(digest)
		close(left)
	}()
	// The lookup passes the stopping node over, without waiting for its stop.
	for end := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		looked := make(chan *segmentgossip.WaggleNode, 1)
		go func() { looked <- src.s.segmentWaggle.node(digest) }()
		var n *segmentgossip.WaggleNode
		select {
		case n = <-looked:
		case <-time.After(time.Second):
			t.Fatal("a lookup waited for the node's stop")
		}
		if n == nil {
			break
		}
		require.Equal(t, true, time.Now().Before(end), "the leave never marked the node")
	}
	const deadline = 300 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	start := time.Now()
	err := src.s.BroadcastSegments(ctx, waggleTestGroup(t, 8, 4, 0xef))
	require.ErrorIs(t, err, ErrSegmentsNoPeers)
	require.Equal(t, true, time.Since(start) < deadline, "the publish waited %v", time.Since(start))

	joined := make(chan error, 1)
	go func() { joined <- src.s.JoinSegmentWaggle(digest, src.accept, nil, nil) }()
	select {
	case <-joined:
		t.Fatal("the join returned while the old node was still stopping")
	case <-left:
		t.Fatal("the leave returned while the node was busy")
	case <-time.After(200 * time.Millisecond):
	}
	src.mu.Lock()
	src.hold = nil
	src.mu.Unlock()
	release()
	select {
	case <-left:
	case <-time.After(5 * time.Second):
		t.Fatal("the leave never returned")
	}
	select {
	case err := <-joined:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the join never returned")
	}
	require.Eventually(t, func() bool {
		n := src.s.segmentWaggle.node(digest)
		return n != nil && n != old && len(n.Peers()) == 1
	}, 5*time.Second, 20*time.Millisecond, "the new node did not link to the peer")
}
