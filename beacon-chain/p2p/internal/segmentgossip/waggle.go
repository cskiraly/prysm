package segmentgossip

// The payload's chunks over Waggle (seacast-bindings.md §3): seacast-go's Waggle binding runs one
// SEACAST node for the payload's type on the host's Waggle, with the node's own relations in place
// of a gossipsub mesh. The node reads the payload's groups through the payload type, and level 1 is
// the node's accept path, which the caller hands in.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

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

// ChunkVerdict is the payload's accept path's verdict on a chunk, as gossipsub's validation names
// its three outcomes.
type ChunkVerdict uint8

const (
	ChunkAccept ChunkVerdict = iota
	ChunkIgnore
	ChunkReject
)

// WaggleConfig is the settings of the payload's node on Waggle at one fork digest.
type WaggleConfig struct {
	// Digest is the fork digest of the node's JOIN.
	Digest [4]byte
	// TopicName is the type's Waggle topic.
	TopicName string
	// Gossip is gossipsub's parameters, which the node takes where the gossipsub path's node does:
	// its relations take the mesh's sizes, its heartbeat the interval, its holdings and push records
	// their lifetimes, and its gossip the lazy degree, factor, windows and retransmissions.
	Gossip pubsub.GossipSubParams
	// Limits is the deferred store's limit per peer and the live window, as the gossipsub path's.
	Limits pubsub.SeacastLimits
	// UplinkMbps is the node's uplink, which stretches the ask window below askUplinkMbps as on the
	// gossipsub path.
	UplinkMbps int
	// Counted, where set, is told of each rule the node applies, on the node's goroutine.
	Counted func(seacast.Counter)
	// Verify is level 1: the accept path's verdict on a chunk the node received. It runs on the
	// node's goroutine and must neither call the node nor wait for it. The sender is not known there.
	Verify func(seg *ethpb.ExecutionPayloadSegment) ChunkVerdict
	// Violation is told of each message a peer sent that breaks seacast-bindings.md §1 or §3, and
	// Events of each of the node's notifications. Neither may block or call the node.
	Violation func(peer.ID, error)
	Events    func(seacast.NodeEvent)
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
func WaggleNodeConfig(p pubsub.TypeParams, cfg WaggleConfig) seacast.Config {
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
func waggleWriter(typ *waggleType, counted func(seacast.Counter)) seacast.WriterConfig {
	wc := seacast.WriterConfig{Cancel: true, Rarest: true, Counted: counted}
	if fan := typ.t.Params().ProjectFanIn; fan > 0 {
		wc.Project, wc.FanIn = true, fan
		wc.Need = func(g seacast.GroupID) int {
			if g.Type() != seacast.TypePayload {
				return 0
			}
			return typ.Threshold(g)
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

// ErrPublishWaiting is Publish's error while another publish waits for the node's goroutine.
var ErrPublishWaiting = errors.New("segmentgossip: another publish waits for the Waggle node")

// WaggleNode is the payload's SEACAST node on Waggle at one fork digest.
type WaggleNode struct {
	b         *waggle.Binding
	heartbeat time.Duration
	waiting   chan struct{} // holds the one publish that may wait for the node's goroutine
}

// NewWaggleNode makes the node on w, the Waggle on h, over the payload type t. It runs once Run is
// called.
func NewWaggleNode(h host.Host, w *gw.Waggle, t *PayloadType, cfg WaggleConfig) (*WaggleNode, error) {
	if t == nil || cfg.Verify == nil || cfg.TopicName == "" || cfg.Gossip.HeartbeatInterval/paceTicks <= 0 {
		return nil, errors.New("segmentgossip: a Waggle node needs the payload type, its topic, level 1 and a heartbeat")
	}
	typ := &waggleType{t: t, verify: cfg.Verify}
	name := cfg.TopicName
	b, err := waggle.New(h, w, waggle.Config{
		Driver: driver.Config{
			Node:     WaggleNodeConfig(t.Params(), cfg),
			Registry: waggleRegistry{typ},
			Writer:   waggleWriter(typ, cfg.Counted),
			Events:   cfg.Events,
			// The writers' room is the gossipsub path's window, in bytes: what the uplink sends in
			// RTT_REF + TARGET (Window), with its timeout.
			RoomBytes:   WaggleRoomBytes(cfg.UplinkMbps),
			RoomTimeout: windowTimeout,
		},
		Types:     []seacast.TypeID{seacast.TypePayload},
		TopicName: func(seacast.TypeID) string { return name },
		Violation: cfg.Violation,
	})
	if err != nil {
		return nil, err
	}
	return &WaggleNode{b: b, heartbeat: cfg.Gossip.HeartbeatInterval, waiting: make(chan struct{}, 1)}, nil
}

// Run makes the node's topic, subscribes to it and runs the node and its heartbeat until ctx ends.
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

// Publish hands the node a group's segments, all of them, as the source's chunks, unless ctx has
// ended by the time the node's goroutine takes them: a group its caller gave up on is not published
// later. One publish at a time waits for that goroutine; another returns ErrPublishWaiting at once.
func (n *WaggleNode) Publish(ctx context.Context, segs []*ethpb.ExecutionPayloadSegment) (seacast.PublishResult, error) {
	select {
	case n.waiting <- struct{}{}:
		defer func() { <-n.waiting }()
	default:
		return seacast.PublishResult{}, ErrPublishWaiting
	}
	shards := make([]seacast.Chunk, 0, len(segs))
	for _, seg := range segs {
		c, err := ChunkOfSegment(seg)
		if err != nil {
			return seacast.PublishResult{}, err
		}
		shards = append(shards, c)
	}
	var res seacast.PublishResult
	var late error
	err := n.b.Driver().Do(func(node *seacast.Node[peer.ID], now time.Time) {
		if late = ctx.Err(); late == nil {
			res = node.Publish(now, seacast.PublishInput{Shards: shards})
		}
	})
	if err == nil {
		err = late
	}
	return res, err
}

// AdvanceSlot gives the node the beacon slot, which moves its live window.
func (n *WaggleNode) AdvanceSlot(slot uint64) error {
	return n.b.Driver().Do(func(node *seacast.Node[peer.ID], now time.Time) { node.AdvanceSlot(now, slot) })
}

// waggleRegistry is the node's one type, the payload's.
type waggleRegistry struct{ t *waggleType }

func (r waggleRegistry) Type(id seacast.TypeID) (seacast.ObjectType, bool) {
	if id != seacast.TypePayload {
		return nil, false
	}
	return r.t, true
}

// waggleType is the payload type as the node reads it, by the group's key. It has no level 2: the
// driver runs no decode, so the node serves the chunks it received and decodes none.
type waggleType struct {
	t      *PayloadType
	verify func(*ethpb.ExecutionPayloadSegment) ChunkVerdict

	// ignored is the chunk whose level 1 the accept path ignored last. The node defers such a chunk,
	// and its deferral asks level 1 again at once (seacast.Pending.Defer): ignored answers that ask
	// without running the accept path a second time. Only the node's goroutine reads it.
	ignored chunkRef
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
	if r := refOf(c); x.ignored == r {
		x.ignored = chunkRef{}
		return seacast.VerdictDefer
	}
	x.ignored = chunkRef{}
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
		x.ignored = refOf(c)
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
