package segmentgossip

// The Waggle binding runs one SEACAST node with its own relations for payload and aggregate chunks.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	gw "github.com/sukunrt/go-waggle/waggle"
)

// ChunkVerdict is the acceptance path's verdict on a chunk.
type ChunkVerdict uint8

const (
	ChunkAccept ChunkVerdict = iota
	ChunkIgnore
	ChunkReject
)

// WaggleConfig configures the SEACAST node on Waggle at one fork digest.
type WaggleConfig struct {
	// Digest is the fork digest of the node's JOIN.
	Digest [4]byte
	// TopicName is the type's Waggle topic.
	TopicName string
	// Aggregate enables aggregate chunks on this node when set.
	Aggregate *WaggleAggregateConfig
	// Gossip is gossipsub's parameters, which the node takes where the gossipsub path's node does:
	// its relations take the mesh's sizes, its heartbeat the interval, its holdings and push records
	// their lifetimes, and its gossip the lazy degree, factor, windows and retransmissions.
	Gossip pubsub.GossipSubParams
	// Limits is the deferred store's limit per peer and the live window, as the gossipsub path's.
	Limits seacast.Limits
	// UplinkMbps is the node's uplink, which stretches the ask window below askUplinkMbps as on the
	// gossipsub path.
	UplinkMbps int
	// Counted, where set, is told of each rule the node applies, on the node's goroutine.
	Counted func(seacast.Counter)
	// Verify is level 1: the accept path's verdict on a chunk the node received. It runs on the
	// node's goroutine, or on gossipsub off it as well (Validators), and must neither call the node
	// nor wait for it. The sender is not known there.
	Verify func(seg *ethpb.ExecutionPayloadSegment) ChunkVerdict
	// Violation is told of each message a peer sent that breaks seacast-bindings.md §1 or §3, and
	// Events of each of the node's notifications. Neither may block or call the node.
	Violation func(peer.ID, error)
	Events    func(seacast.NodeEvent)
	// Validators and ValidateQueue are, on gossipsub, how many level 1 checks run at once off the
	// router's loop and how many more wait for one of them (gossipsub.Config). The Waggle node
	// doesn't read them.
	Validators    int
	ValidateQueue int
}

// WaggleAggregateConfig registers the PQ aggregates and their level 1 validator on Waggle.
type WaggleAggregateConfig struct {
	Type      *AggregateType
	TopicName string
	// Verify runs on the node's goroutine, which it must neither call nor wait for.
	Verify func(peer.ID, []byte) ChunkVerdict
}

// CheckWaggleUplink checks the uplink the node's push budget is sized by, as CheckSetting does for
// the gossipsub path; the rest of CheckSetting is about the gossipsub router.
func CheckWaggleUplink(uplinkMbps int) error {
	if uplinkMbps <= 0 {
		return fmt.Errorf("seacast: --seacast-uplink-mbps is %d; the push budget needs the node's uplink", uplinkMbps)
	}
	if uplinkMbps > maxUplinkMbps {
		return fmt.Errorf("seacast: --seacast-uplink-mbps is %d; above %d, the uplink in bits per second overflows an int64", uplinkMbps, maxUplinkMbps)
	}
	return nil
}

// WaggleNodeConfig is the node's settings as the gossipsub path's router sets its node
// (RouterOptions): the payload type's budgets, the pull's window, promise, park and budgets, the
// paced gossip, the lifetimes, and the router's switches that apply to a node with relations of its
// own. The relations take the mesh's sizes and no backoff after a PRUNE. Not set: the switches of a
// host's mesh (JoinPush, JoinedByLink, ForwardPerID) and of a decode (PushRebuilt, DropTombstones),
// which the Waggle node runs neither. The node's heartbeat is the WaggleNode's (HostHeartbeat).
func WaggleNodeConfig(p seacast.TypeParams, cfg WaggleConfig) seacast.Config {
	g := cfg.Gossip
	// The node's holding lasts as long as the router's: the seen cache's lifetime, and at least the
	// history's.
	holdTTL := g.HistoryLength + 1
	if g.HeartbeatInterval > 0 {
		holdTTL = max(int(pubsub.TimeCacheDuration/g.HeartbeatInterval)+1, holdTTL)
	}
	return seacast.Config{
		Duty:       seacast.DutyForward,
		RNode:      p.RNode,
		SourceR:    p.RSource,
		ServeLimit: p.ServeLimit,
		Relations:  true,
		RelationParams: seacast.RelationParams{
			M:   1,
			FLo: g.Dlo, FHi: g.Dhi,
			DOut: g.D, DOutFast: g.D, DOutMax: g.Dhi,
			Symmetric: true,
		},
		ForkDigest:              cfg.Digest,
		Paced:                   true,
		AskOnOffer:              true,
		Retry:                   true,
		LastResort:              true,
		IHaveLimits:             true,
		MaxIHaveMessages:        MaxIHaveMessages,
		MaxIHaveLength:          g.MaxIHaveLength,
		Retransmissions:         g.GossipRetransmission,
		Gossip:                  true,
		DLazy:                   g.Dlazy,
		GossipFactor:            g.GossipFactor,
		GossipWindows:           g.HistoryGossip,
		PacedGossip:             true,
		GossipOneEntry:          true,
		PaceSkipHeld:            true,
		PendingPerPeer:          cfg.Limits.PendingPerPeer,
		LiveWindow:              cfg.Limits.LiveWindow,
		HaveTTL:                 g.IDontWantMessageTTL,
		HoldTTL:                 holdTTL,
		PushTTL:                 g.HistoryLength,
		HostHeartbeat:           true,
		SenderInForward:         true,
		OwnFirst:                true,
		AckByHolding:            true,
		OutstandingBeforeParked: true,
		DiscardHoldings:         true,
		OfferGroupsPerPeer:      waggleOfferGroupsPerPeer,
		OfferTTL:                waggleOfferTTL,
		Window:                  askWindow(cfg.UplinkMbps),
		RetrySlack:              waggleRetrySlack,
		Promise:                 promiseWait,
		ParkTTL:                 parkTTL,
		Heartbeat:               g.HeartbeatInterval,
		DeferWindow:             p.DeferWindow,
		Counted:                 cfg.Counted,
	}
}

// waggleWriter is the writer's settings as the gossipsub path's router sets them: the cancel (on in
// the p2p service's setting), the rarest first, and the projection by the payload type's fan-in,
// each group's need its threshold.
func waggleWriter(registry waggleRegistry, counted func(seacast.Counter)) seacast.WriterConfig {
	wc := seacast.WriterConfig{Cancel: true, Rarest: true, Counted: counted}
	if fan := registry.payload.t.Params().ProjectFanIn; fan > 0 {
		wc.Project, wc.FanIn = true, fan
		wc.Need = func(g seacast.GroupID) int {
			if typ, ok := registry.Type(g.Type()); ok {
				return typ.Threshold(g)
			}
			return 0
		}
	}
	return wc
}

// WaggleRoomBytes is the Waggle node's room for an uplink of mbps: the gossipsub path's window
// (Window) in bytes of CHUNK_BYTES.
func WaggleRoomBytes(mbps int) int { return Window(mbps) * chunkBytes }

// askWindow is IWANT_WINDOW stretched by the node's uplink, as WithAskUplink stretches the gossipsub
// path's: by askUplinkMbps / uplinkMbps where that is above one.
func askWindow(uplinkMbps int) time.Duration {
	if uplinkMbps > 0 && uplinkMbps < askUplinkMbps {
		return time.Duration(float64(iwantWindow) * float64(askUplinkMbps) / float64(uplinkMbps))
	}
	return iwantWindow
}

const (
	// waggleRetrySlack, waggleOfferGroupsPerPeer and waggleOfferTTL are RETRY_SLACK, the groups whose
	// offers are kept per peer, and an offer's lifetime, as the gossipsub path has them.
	waggleRetrySlack         = 5 * time.Millisecond
	waggleOfferGroupsPerPeer = 64
	waggleOfferTTL           = 30 * time.Second
)

// waggleBeat is the node's heartbeat in the router's order: the limits, the ageing and the sweep,
// then the relations' upkeep where the router keeps its mesh, then the gossip (§4.8: the relations
// after the limits and before the gossip). wagglePace is the paced gossip's tick, every heartbeat
// over paceTicks as on the router.
var (
	waggleBeat = []seacast.HeartbeatPhase{seacast.BeatLimits, seacast.BeatAge, seacast.BeatSweep, seacast.BeatRelations, seacast.BeatGossip}
	wagglePace = []seacast.HeartbeatPhase{seacast.BeatPace}
)

// WaggleNode runs SEACAST on Waggle at one fork digest.
type WaggleNode struct {
	b         *waggle.Binding
	aggregate bool
	heartbeat time.Duration
	waiting   map[seacast.TypeID]*wagglePlace // each type's one place for a publish that waits for the node's goroutine
}

// wagglePlace is a type's place for a publish that waits for the node's goroutine: held by a
// publish (Reserve), and taken still while a publish its caller gave up on is queued on the node's
// goroutine, which then drops it.
type wagglePlace struct {
	mu     sync.Mutex
	held   bool
	queued int
}

func (p *wagglePlace) take() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held || p.queued > 0 {
		return false
	}
	p.held = true
	return true
}

func (p *wagglePlace) free() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.held = false
}

// queue counts a publish given up on while it is queued on the node's goroutine, until done delivers
// the call's end.
func (p *wagglePlace) queue(done <-chan error) {
	p.mu.Lock()
	p.queued++
	p.mu.Unlock()
	go func() {
		<-done
		p.mu.Lock()
		p.queued--
		p.mu.Unlock()
	}()
}

// NewWaggleNode registers the payload type and optionally the aggregate type on the host's Waggle.
func NewWaggleNode(h host.Host, w *gw.Waggle, t *PayloadType, cfg WaggleConfig) (*WaggleNode, error) {
	if t == nil || cfg.Verify == nil || cfg.TopicName == "" || cfg.Gossip.HeartbeatInterval/paceTicks <= 0 {
		return nil, errors.New("segmentgossip: a Waggle node needs the payload type, its topic, level 1 and a heartbeat")
	}
	registry := waggleRegistry{payload: &waggleType{t: t, verify: cfg.Verify}}
	types := []seacast.TypeID{seacast.TypePayload}
	var attached map[seacast.TypeID]waggle.Attached
	topics := map[seacast.TypeID]string{seacast.TypePayload: cfg.TopicName}
	if a := cfg.Aggregate; a != nil {
		if a.Type == nil || a.Type.Rule() != AggregateRuleForwardAll || a.TopicName == "" || a.Verify == nil {
			return nil, errors.New("segmentgossip: Waggle aggregates need the forward-all type, its topic and level 1")
		}
		registry.aggregate = &waggleAggregateType{t: a.Type, verify: a.Verify}
		types = append(types, TypeAggregate)
		attached = map[seacast.TypeID]waggle.Attached{TypeAggregate: registry.aggregate}
		topics[TypeAggregate] = a.TopicName
	}
	b, err := waggle.New(h, w, waggle.Config{
		Driver: driver.Config{
			Node:     WaggleNodeConfig(t.Params(), cfg),
			Registry: registry,
			Writer:   waggleWriter(registry, cfg.Counted),
			Events:   cfg.Events,
			// The writers' room is the gossipsub path's window, in bytes: what the uplink sends in
			// RTT_REF + TARGET (Window), with its timeout.
			RoomBytes:   WaggleRoomBytes(cfg.UplinkMbps),
			RoomTimeout: windowTimeout,
		},
		Types:     types,
		Attached:  attached,
		TopicName: func(t seacast.TypeID) string { return topics[t] },
		Violation: cfg.Violation,
	})
	if err != nil {
		return nil, err
	}
	waiting := make(map[seacast.TypeID]*wagglePlace, len(types))
	for _, t := range types {
		waiting[t] = &wagglePlace{}
	}
	return &WaggleNode{b: b, aggregate: cfg.Aggregate != nil, heartbeat: cfg.Gossip.HeartbeatInterval, waiting: waiting}, nil
}

// Run subscribes to the node's topics and runs the node and its heartbeat until ctx ends.
func (n *WaggleNode) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	beating := make(chan struct{})
	go func() {
		defer close(beating)
		n.beat(ctx)
	}()
	err := n.b.Run(ctx)
	cancel()
	<-beating
	return err
}

// beat runs the node's heartbeat every heartbeat, and the paced gossip's tick every heartbeat over
// paceTicks, until ctx ends or the node stops.
func (n *WaggleNode) beat(ctx context.Context) {
	hb := time.NewTicker(n.heartbeat)
	defer hb.Stop()
	pace := time.NewTicker(n.heartbeat / paceTicks)
	defer pace.Stop()
	for {
		phases := waggleBeat
		select {
		case <-ctx.Done():
			return
		case <-hb.C:
		case <-pace.C:
			phases = wagglePace
		}
		err := n.b.Driver().Do(func(node *seacast.Node[peer.ID], now time.Time) {
			for _, phase := range phases {
				node.Heartbeat(now, phase)
			}
		})
		if err != nil {
			return
		}
	}
}

// Peers is the peers whose links are up.
func (n *WaggleNode) Peers() []peer.ID { return n.b.Peers() }

// PeersOf is Peers, whatever t: on Waggle, a publish of either type counts the peers whose links are
// up.
func (n *WaggleNode) PeersOf(seacast.TypeID) []peer.ID { return n.Peers() }

// Reserve takes type t's one place for a publish that waits for the node's goroutine, and returns
// the function that gives it back. It returns false while another publish of t holds the place, or
// one its caller gave up on is still queued on the node's goroutine, or when the node doesn't run t.
// Each type has its own place, so that a payload's publish and an aggregate's don't turn each other
// away.
func (n *WaggleNode) Reserve(t seacast.TypeID) (release func(), ok bool) {
	pl := n.waiting[t]
	if pl == nil || !pl.take() {
		return nil, false
	}
	return pl.free, true
}

// Publish hands the node a group's segments, all of them, as the source's chunks, unless ctx ends
// before the node's goroutine takes them: then nothing is published, then or later, and Publish
// returns ctx's error.
func (n *WaggleNode) Publish(ctx context.Context, segs []*ethpb.ExecutionPayloadSegment) (seacast.PublishResult, error) {
	shards := make([]seacast.Chunk, 0, len(segs))
	for _, seg := range segs {
		c, err := ChunkOfSegment(seg)
		if err != nil {
			return seacast.PublishResult{}, err
		}
		shards = append(shards, c)
	}
	return n.publish(ctx, seacast.TypePayload, shards, nil)
}

// PublishAggregate frames the aggregate's chunks and calls open before publishing on the node's goroutine.
func (n *WaggleNode) PublishAggregate(ctx context.Context, segs []*segments.SegmentMessage, open func() bool) (seacast.PublishResult, error) {
	if !n.aggregate {
		return seacast.PublishResult{}, errors.New("segmentgossip: the Waggle node does not run the aggregate type")
	}
	shards := make([]seacast.Chunk, 0, len(segs))
	for _, seg := range segs {
		c, err := chunkOfAggregateSegment(seg)
		if err != nil {
			return seacast.PublishResult{}, err
		}
		shards = append(shards, c)
	}
	return n.publish(ctx, TypeAggregate, shards, open)
}

// publish runs the node's publish of shards of type t, after open if not nil, on the node's
// goroutine, as the gossipsub driver's Do runs a call on the router's loop: if ctx ends before the
// goroutine takes it, it never runs and publish returns ctx's error, and t's place stays taken
// until the goroutine has passed the call; once the goroutine has taken it, publish waits for it and
// reports what it did.
func (n *WaggleNode) publish(ctx context.Context, t seacast.TypeID, shards []seacast.Chunk, open func() bool) (seacast.PublishResult, error) {
	if err := ctx.Err(); err != nil {
		return seacast.PublishResult{}, err
	}
	var res seacast.PublishResult
	var taken atomic.Bool
	ran := make(chan error, 1)
	go func() {
		ran <- n.b.Driver().Do(func(node *seacast.Node[peer.ID], now time.Time) {
			if !taken.CompareAndSwap(false, true) {
				return // the caller gave up first
			}
			if open == nil || open() {
				res = node.Publish(now, seacast.PublishInput{Shards: shards})
			}
		})
	}()
	select {
	case err := <-ran:
		return res, err
	case <-ctx.Done():
		if taken.CompareAndSwap(false, true) {
			if pl := n.waiting[t]; pl != nil {
				pl.queue(ran)
			}
			return seacast.PublishResult{}, ctx.Err()
		}
		return res, <-ran
	}
}

// AdvanceSlot moves the node's live window and expires the aggregate groups whose slot ended.
func (n *WaggleNode) AdvanceSlot(slot uint64, ended ...seacast.GroupID) error {
	return n.b.Driver().Do(func(node *seacast.Node[peer.ID], now time.Time) {
		for _, group := range ended {
			node.Expire(now, group)
		}
		node.AdvanceSlot(now, slot)
	})
}

type waggleRegistry struct {
	payload   *waggleType
	aggregate *waggleAggregateType
}

func (r waggleRegistry) Type(id seacast.TypeID) (seacast.ObjectType, bool) {
	switch id {
	case seacast.TypePayload:
		return r.payload, true
	case TypeAggregate:
		if r.aggregate != nil {
			return r.aggregate, true
		}
	}
	return nil, false
}

// waggleType is the payload type as the node reads it, by the group's key. It has no level 2: the
// driver runs no decode, so the node serves the chunks it received and decodes none.
type waggleType struct {
	t      *PayloadType
	verify func(*ethpb.ExecutionPayloadSegment) ChunkVerdict

	ignored ignoredMark
}

// ignoredMark is the chunk whose level 1 the accept path ignored last. The node defers such a chunk,
// and its deferral asks level 1 again at once (seacast.Pending.Defer): the mark answers that ask
// without running the accept path a second time. Level 1 may run off the node's goroutine, alongside
// the node's calls (the gossipsub driver's Validators), so the mark has a lock. There, a check of
// another chunk between the two clears the mark, and the deferral's ask runs the accept path again.
type ignoredMark struct {
	mu sync.Mutex
	r  chunkRef
}

// take reports whether r is the mark, and clears the mark.
func (m *ignoredMark) take(r chunkRef) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	hit := m.r == r
	m.r = chunkRef{}
	return hit
}

// set marks r.
func (m *ignoredMark) set(r chunkRef) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.r = r
}

// chunkRef names one chunk value the node holds: its group and index, and its data's first byte.
type chunkRef struct {
	g     seacast.GroupID
	index uint32
	data  *byte
	n     int
}

func refOf(c seacast.Chunk) chunkRef {
	r := chunkRef{g: c.Group, index: c.Index, n: len(c.Data)}
	if len(c.Data) > 0 {
		r.data = &c.Data[0]
	}
	return r
}

func rootOf(g seacast.GroupID) string {
	key := g.Key()
	return string(key[:])
}

func (x *waggleType) IndexCount(g seacast.GroupID) int { return x.t.IndexCount(rootOf(g)) }

func (x *waggleType) Threshold(g seacast.GroupID) int { return x.t.Threshold(rootOf(g)) }

// Authenticable is true for every group, as the payload type's HeaderKnown is: each chunk carries its
// descriptor, which the accept path authenticates.
func (*waggleType) Authenticable(seacast.GroupID) bool { return true }

// SlotOf is the slot the payload type keyed the group by, for the node's live window.
func (x *waggleType) SlotOf(g seacast.GroupID) (uint64, bool) { return x.t.SlotOf(rootOf(g)) }

// Verify is level 1, the accept path's verdict. A chunk the accept path ignores is deferred, which the
// node neither forwards nor counts against the peer; with every group authenticable it waits in the
// deferred store until its group leaves the live window. A chunk that is not a payload segment is
// rejected.
func (x *waggleType) Verify(c seacast.Chunk) seacast.Verdict {
	if x.ignored.take(refOf(c)) {
		return seacast.VerdictDefer
	}
	seg, err := SegmentOfChunk(c)
	if err != nil {
		return seacast.VerdictReject
	}
	switch x.verify(seg) {
	case ChunkAccept:
		return seacast.VerdictAccept
	case ChunkReject:
		return seacast.VerdictReject
	default:
		x.ignored.set(refOf(c))
		return seacast.VerdictDefer
	}
}

// ChunkOfSegment is a payload segment as the core's chunk (seacast-bindings.md §1.2): the slot and the
// block root its context, the descriptor its header, the proof's steps in order.
func ChunkOfSegment(seg *ethpb.ExecutionPayloadSegment) (seacast.Chunk, error) {
	if seg == nil || seg.SegmentDescriptor == nil || len(seg.Group) != 32 || len(seg.BeaconBlockRoot) != 32 {
		return seacast.Chunk{}, errors.New("segmentgossip: a segment without its group, block root or descriptor")
	}
	desc, err := seg.SegmentDescriptor.MarshalSSZ()
	if err != nil {
		return seacast.Chunk{}, err
	}
	var key [32]byte
	copy(key[:], seg.Group)
	return seacast.Chunk{
		Group:   seacast.NewGroupID(seacast.TypePayload, key, 0),
		Index:   seg.Index,
		Context: append(binary.LittleEndian.AppendUint64(nil, seg.Slot), seg.BeaconBlockRoot...),
		Header:  desc,
		Proof:   bytes.Join(seg.Proof, nil),
		Data:    seg.Data,
	}, nil
}

// SegmentOfChunk is ChunkOfSegment's inverse, for a chunk of the payload's type.
func SegmentOfChunk(c seacast.Chunk) (*ethpb.ExecutionPayloadSegment, error) {
	if c.Group.Type() != seacast.TypePayload || c.Group.Index() != 0 ||
		len(c.Context) != wire.PayloadContextLen || len(c.Header) != wire.DescriptorLen || len(c.Proof)%32 != 0 {
		return nil, fmt.Errorf("segmentgossip: not a payload chunk of group %x", []byte(c.Group))
	}
	desc := &ethpb.SegmentDescriptor{}
	if err := desc.UnmarshalSSZ(c.Header); err != nil {
		return nil, err
	}
	key := c.Group.Key()
	proof := make([][]byte, 0, len(c.Proof)/32)
	for i := 0; i < len(c.Proof); i += 32 {
		proof = append(proof, c.Proof[i:i+32])
	}
	return &ethpb.ExecutionPayloadSegment{
		Slot:              binary.LittleEndian.Uint64(c.Context[:8]),
		BeaconBlockRoot:   c.Context[8:],
		Group:             key[:],
		SegmentDescriptor: desc,
		Index:             c.Index,
		Proof:             proof,
		Data:              c.Data,
	}, nil
}
