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

// Mesh is the sizes of gossipsub's mesh, which the Waggle node's relations take: it grafts up to D
// below Dlo and prunes down to D above Dhi.
type Mesh struct {
	D, Dlo, Dhi int
}

// WaggleConfig is the settings of the payload's node on Waggle at one fork digest.
type WaggleConfig struct {
	// Digest is the fork digest of the node's JOIN.
	Digest [4]byte
	// TopicName is the type's Waggle topic.
	TopicName string
	// Mesh and Heartbeat are gossipsub's, so that the node's relations and heartbeat keep the sizes
	// and pace the gossipsub path has.
	Mesh      Mesh
	Heartbeat time.Duration
	// Limits is the deferred store's limit per peer and the live window, as the gossipsub path's.
	Limits pubsub.SeacastLimits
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

// WaggleNodeConfig is the node's settings: the payload type's budgets, its own relations at the
// mesh's sizes, and the pull's window, promise and park as the gossipsub path has them
// (RouterOptions). Its relations take no backoff after a PRUNE.
func WaggleNodeConfig(p pubsub.TypeParams, cfg WaggleConfig) seacast.Config {
	return seacast.Config{
		Duty:       seacast.DutyForward,
		RNode:      p.RNode,
		SourceR:    p.RSource,
		ServeLimit: p.ServeLimit,
		Relations:  true,
		RelationParams: seacast.RelationParams{
			M:   1,
			FLo: cfg.Mesh.Dlo, FHi: cfg.Mesh.Dhi,
			DOut: cfg.Mesh.D, DOutFast: cfg.Mesh.D, DOutMax: cfg.Mesh.Dhi,
			Symmetric: true,
		},
		ForkDigest:     cfg.Digest,
		Paced:          true,
		AskOnOffer:     true,
		Retry:          true,
		PendingPerPeer: cfg.Limits.PendingPerPeer,
		LiveWindow:     cfg.Limits.LiveWindow,
		HaveTTL:        waggleHaveTTL,
		OwnFirst:       true,
		Window:         iwantWindow,
		RetrySlack:     waggleRetrySlack,
		Promise:        promiseWait,
		ParkTTL:        parkTTL,
		Heartbeat:      cfg.Heartbeat,
		DeferWindow:    p.DeferWindow,
	}
}

const (
	// waggleHaveTTL is a peer's holding's lifetime in heartbeats: gossipsub's IDONTWANT lifetime by
	// default, which the gossipsub path's holdings take.
	waggleHaveTTL = 3
	// waggleRetrySlack is RETRY_SLACK, as the gossipsub path has it.
	waggleRetrySlack = 5 * time.Millisecond
)

// WaggleNode is the payload's SEACAST node on Waggle at one fork digest.
type WaggleNode struct {
	b *waggle.Binding
}

// NewWaggleNode makes the node on w, the Waggle on h, over the payload type t. It runs once Run is
// called.
func NewWaggleNode(h host.Host, w *gw.Waggle, t *PayloadType, cfg WaggleConfig) (*WaggleNode, error) {
	if t == nil || cfg.Verify == nil || cfg.TopicName == "" {
		return nil, errors.New("segmentgossip: a Waggle node needs the payload type, its topic and level 1")
	}
	typ := &waggleType{t: t, verify: cfg.Verify}
	name := cfg.TopicName
	b, err := waggle.New(h, w, waggle.Config{
		Driver: driver.Config{
			Node:     WaggleNodeConfig(t.Params(), cfg),
			Registry: waggleRegistry{typ},
			Events:   cfg.Events,
		},
		Types:     []seacast.TypeID{seacast.TypePayload},
		TopicName: func(seacast.TypeID) string { return name },
		Violation: cfg.Violation,
	})
	if err != nil {
		return nil, err
	}
	return &WaggleNode{b: b}, nil
}

// Run makes the node's topic, subscribes to it and runs the node until ctx ends.
func (n *WaggleNode) Run(ctx context.Context) error { return n.b.Run(ctx) }

// Peers is the peers whose links are up.
func (n *WaggleNode) Peers() []peer.ID { return n.b.Peers() }

// Publish hands the node a group's segments, all of them, as the source's chunks.
func (n *WaggleNode) Publish(segs []*ethpb.ExecutionPayloadSegment) (seacast.PublishResult, error) {
	shards := make([]seacast.Chunk, 0, len(segs))
	for _, seg := range segs {
		c, err := ChunkOfSegment(seg)
		if err != nil {
			return seacast.PublishResult{}, err
		}
		shards = append(shards, c)
	}
	return n.b.Driver().Publish(seacast.PublishInput{Shards: shards})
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
