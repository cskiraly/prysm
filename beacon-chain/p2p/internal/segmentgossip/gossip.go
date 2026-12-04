package segmentgossip

// The gossipsub binding runs one SEACAST node per fork digest on the router's hooks: seacast-go's
// driver (bindings/gossipsub), under a mux that claims the segment topics, with the Waggle node's
// types, settings and heartbeat.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/OffchainLabs/prysm/v7/container/segments"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p/core/peer"
)

// ErrNodeStopped is a call to a node on gossipsub whose Run has returned.
var ErrNodeStopped = errors.New("segmentgossip: the node on gossipsub stopped")

// ErrNotSent is a publish that the node admitted to some peers' writer queues, while the router took
// none of the group's chunks into a peer's queue before the caller's context ended: it refused every
// write of one, a full queue's, say.
var ErrNotSent = errors.New("segmentgossip: the router took no chunk of the group to a peer")

// gossipBeat is the node's heartbeat on gossipsub: Waggle's without the relations' upkeep, since the
// router keeps the mesh. gossipPace is the paced gossip's tick, as on Waggle.
var (
	gossipBeat = []seacast.HeartbeatPhase{seacast.BeatLimits, seacast.BeatAge, seacast.BeatSweep, seacast.BeatGossip}
	gossipPace = wagglePace
)

// GossipNode runs SEACAST on gossipsub's router at one fork digest. Its node takes the settings,
// types and level 1 of the node on Waggle (WaggleConfig), and the router's mesh is its relations.
// The node runs on the router's event loop, and level 1 on workers off it (Validators).
type GossipNode struct {
	d         *gossipsub.Driver
	mux       *gossipsub.Mux
	peers     func(topic string) []peer.ID // the router's peers of a topic
	topics    map[seacast.TypeID]string
	aggregate bool
	heartbeat time.Duration
	places    map[seacast.TypeID]*place // each type's one place for a publish that waits for the loop
	added     chan struct{}             // closed once the mux runs the node
	stopped   chan struct{}             // closed once Run returns
	onStop    func()                    // runs as Run returns, after the node left the mux
}

// OnStop has f run as Run returns, once the node is off the mux, so that what the node needed (its
// topics, say) goes before a caller waiting for Run's end goes on. It is set before Run.
func (n *GossipNode) OnStop(f func()) { n.onStop = f }

// NewGossipNode makes the node for the router whose hooks are mux. cfg.TopicName and the aggregates'
// TopicName are the router's topics, which mux must claim. peers is the router's peers of a topic.
func NewGossipNode(mux *gossipsub.Mux, peers func(topic string) []peer.ID, t *PayloadType, cfg WaggleConfig) (*GossipNode, error) {
	if mux == nil || peers == nil || t == nil || cfg.Verify == nil || cfg.TopicName == "" || cfg.Gossip.HeartbeatInterval/paceTicks <= 0 {
		return nil, errors.New("segmentgossip: a node on gossipsub needs the mux, the topic's peers, the payload type, its topic, level 1 and a heartbeat")
	}
	registry := waggleRegistry{payload: &waggleType{t: t, verify: cfg.Verify}}
	topics := map[seacast.TypeID]string{seacast.TypePayload: cfg.TopicName}
	var attached map[seacast.TypeID]gossipsub.Attached
	if a := cfg.Aggregate; a != nil {
		if a.Type == nil || a.Type.Rule() != AggregateRuleForwardAll || a.TopicName == "" || a.Verify == nil {
			return nil, errors.New("segmentgossip: aggregates on gossipsub need the forward-all type, its topic and level 1")
		}
		registry.aggregate = &waggleAggregateType{t: a.Type, verify: a.Verify}
		topics[TypeAggregate] = a.TopicName
		attached = map[seacast.TypeID]gossipsub.Attached{TypeAggregate: gossipAggregate{registry.aggregate}}
	}
	node := WaggleNodeConfig(t.Params(), cfg)
	// seacast.md §4.1's join_push, as the gossipsub path's router ran it: a peer the mesh grafts is
	// offered what the node holds of the live groups, which the heartbeat's gossip no longer offers a
	// mesh peer.
	node.JoinPush = true
	d := gossipsub.New(gossipsub.Config{
		Node:     node,
		Writer:   waggleWriter(registry, cfg.Counted),
		Registry: registry,
		Topics:   topics,
		Attached: attached,
		KeyType:  seacast.TypePayload,
		// The payload type's decode runs off the router's loop, so that the node imports the payload it
		// decodes and announces what it rebuilds, which it also pushes with RepairPush (PushRebuilt;
		// seacast.md §4.6).
		Decode: true,
		// The writers' room is the window in bytes, as on Waggle.
		RoomBytes:   WaggleRoomBytes(cfg.UplinkMbps),
		RoomTimeout: windowTimeout,
		Events:      cfg.Events,
		// Level 1 runs off the router's loop, as gossipsub's validators do.
		Validators:    cfg.Validators,
		ValidateQueue: cfg.ValidateQueue,
	})
	places := make(map[seacast.TypeID]*place, len(topics))
	for typ := range topics {
		places[typ] = &place{}
	}
	return &GossipNode{
		d:         d,
		mux:       mux,
		peers:     peers,
		topics:    topics,
		aggregate: cfg.Aggregate != nil,
		heartbeat: cfg.Gossip.HeartbeatInterval,
		places:    places,
		added:     make(chan struct{}),
		stopped:   make(chan struct{}),
	}, nil
}

// Run adds the node to the mux and runs its heartbeat until ctx ends or the router stops, then takes
// it off the mux. It returns nil when ctx ended, and the error that stopped the node otherwise. Run is
// called once.
func (n *GossipNode) Run(ctx context.Context) error {
	defer close(n.stopped)
	defer func() {
		if n.onStop != nil {
			n.onStop()
		}
	}()
	if err := n.mux.Add(ctx, n.d); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	close(n.added)
	err := n.beat(ctx)
	// The router may have stopped too; Remove then returns at once.
	if rerr := n.mux.Remove(context.Background(), n.d); err == nil && ctx.Err() == nil {
		err = rerr
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// beat runs the node's heartbeat every heartbeat, and the paced gossip's tick every heartbeat over
// paceTicks, until ctx ends or the router stops.
func (n *GossipNode) beat(ctx context.Context) error {
	hb := time.NewTicker(n.heartbeat)
	defer hb.Stop()
	pace := time.NewTicker(n.heartbeat / paceTicks)
	defer pace.Stop()
	for {
		phases := gossipBeat
		select {
		case <-ctx.Done():
			return nil
		case <-hb.C:
		case <-pace.C:
			phases = gossipPace
		}
		err := n.d.Do(ctx, func(node *seacast.Node[peer.ID], now time.Time) {
			for _, phase := range phases {
				node.Heartbeat(now, phase)
			}
		})
		if err != nil {
			return err
		}
	}
}

// do runs f with the node on the router's loop, once the mux runs the node.
func (n *GossipNode) do(ctx context.Context, f func(*seacast.Node[peer.ID], time.Time)) error {
	select {
	case <-n.added:
	case <-n.stopped:
		return ErrNodeStopped
	case <-ctx.Done():
		return ctx.Err()
	}
	return n.d.Do(ctx, f)
}

// Peers is the peers of the node's topics.
func (n *GossipNode) Peers() []peer.ID {
	var out []peer.ID
	for _, typ := range slices.Sorted(maps.Keys(n.topics)) {
		for _, p := range n.peers(n.topics[typ]) {
			if !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
	}
	return out
}

// PeersOf is the peers of type t's topic, which a publish of t can reach, and none for a type the
// node doesn't run.
func (n *GossipNode) PeersOf(t seacast.TypeID) []peer.ID {
	topic, ok := n.topics[t]
	if !ok {
		return nil
	}
	return n.peers(topic)
}

// place is a type's one place for a publish that waits for the router's loop. gen names each
// holder, so that a holder's release frees the place only while it still holds it.
type place struct {
	mu   sync.Mutex
	held bool
	gen  uint64
}

func (p *place) take() (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held {
		return 0, false
	}
	p.held = true
	p.gen++
	return p.gen, true
}

// free frees the place held as gen, and does nothing once it was freed.
func (p *place) free(gen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held && p.gen == gen {
		p.held = false
	}
}

// Reserve takes type t's one place for a publish that waits for the router's loop, as WaggleNode's.
// The publish frees it once the loop took the group, before it waits for the router to take a chunk
// (publish), so that the type's next group can reach the loop meanwhile; release then does nothing.
func (n *GossipNode) Reserve(t seacast.TypeID) (release func(), ok bool) {
	pl := n.places[t]
	if pl == nil {
		return nil, false
	}
	gen, ok := pl.take()
	if !ok {
		return nil, false
	}
	return func() { pl.free(gen) }, true
}

// Publish hands the node a group's segments, all of them, as the source's chunks, unless ctx has
// ended by the time the loop takes them.
func (n *GossipNode) Publish(ctx context.Context, segs []*ethpb.ExecutionPayloadSegment) (seacast.PublishResult, error) {
	shards, err := payloadShards(segs)
	if err != nil {
		return seacast.PublishResult{}, err
	}
	return n.publish(ctx, seacast.TypePayload, shards, nil)
}

// PublishAggregate frames the aggregate's chunks and calls open before publishing on the loop.
func (n *GossipNode) PublishAggregate(ctx context.Context, segs []*segments.SegmentMessage, open func() bool) (seacast.PublishResult, error) {
	if !n.aggregate {
		return seacast.PublishResult{}, errors.New("segmentgossip: the node on gossipsub does not run the aggregate type")
	}
	shards, err := aggregateShards(segs)
	if err != nil {
		return seacast.PublishResult{}, err
	}
	return n.publish(ctx, TypeAggregate, shards, open)
}

// publish publishes shards, one group's of type t, once open allows it. Where the node admits the
// group to some peers' writer queues, it frees t's place (Reserve) and waits until the router takes
// one of the group's chunks into a peer's queue, and returns ErrNotSent if ctx ends first: a group no
// peer's queue took is not sent, as the gossipsub path's router counted it.
func (n *GossipNode) publish(ctx context.Context, t seacast.TypeID, shards []seacast.Chunk, open func() bool) (seacast.PublishResult, error) {
	var res seacast.PublishResult
	var sent <-chan struct{}
	stop := func() {}
	defer func() { stop() }()
	var gen uint64
	pl := n.places[t]
	err := n.do(ctx, func(node *seacast.Node[peer.ID], now time.Time) {
		if pl != nil {
			pl.mu.Lock()
			gen = pl.gen // the caller's place, which it holds until the loop took the group
			pl.mu.Unlock()
		}
		if open == nil || open() {
			if len(shards) > 0 {
				sent, stop = n.d.WatchSent(shards[0].Group)
			}
			res = node.Publish(now, seacast.PublishInput{Shards: shards})
		}
	})
	if pl != nil {
		pl.free(gen)
	}
	if err != nil || sent == nil || res.Refused || res.PeersAdmitted == 0 {
		return res, err
	}
	select {
	case <-sent:
		return res, nil
	case <-ctx.Done():
		// A chunk taken as ctx ended still counts.
		select {
		case <-sent:
			return res, nil
		default:
			return res, ErrNotSent
		}
	}
}

// AdvanceSlot moves the node's live window and expires the aggregate groups whose slot ended. Before
// the mux runs the node, it waits.
func (n *GossipNode) AdvanceSlot(slot uint64, ended ...seacast.GroupID) error {
	return n.do(context.Background(), func(node *seacast.Node[peer.ID], now time.Time) {
		for _, group := range ended {
			node.Expire(now, group)
		}
		node.AdvanceSlot(now, slot)
	})
}

// DropPayloadGroup has the node drop the payload group whose key is key, as WaggleNode's does. Before
// the mux runs the node, it waits.
func (n *GossipNode) DropPayloadGroup(ctx context.Context, key [32]byte) error {
	g := seacast.NewGroupID(seacast.TypePayload, key, 0)
	return n.do(ctx, func(node *seacast.Node[peer.ID], now time.Time) { node.Expire(now, g) })
}

func payloadShards(segs []*ethpb.ExecutionPayloadSegment) ([]seacast.Chunk, error) {
	shards := make([]seacast.Chunk, 0, len(segs))
	for _, seg := range segs {
		c, err := ChunkOfSegment(seg)
		if err != nil {
			return nil, err
		}
		shards = append(shards, c)
	}
	return shards, nil
}

func aggregateShards(segs []*segments.SegmentMessage) ([]seacast.Chunk, error) {
	shards := make([]seacast.Chunk, 0, len(segs))
	for _, seg := range segs {
		c, err := chunkOfAggregateSegment(seg)
		if err != nil {
			return nil, err
		}
		shards = append(shards, c)
	}
	return shards, nil
}

// gossipAggregate is the aggregates on gossipsub (gossipsub.Attached): a message's data is the
// attachment and the frame, compressed together (Attach), as pq-silver writes them. The chunk is the
// frame, kept as Chunk.Data, with the attachment's claim and the sender in Ref, as on Waggle.
type gossipAggregate struct {
	x *waggleAggregateType
}

var (
	_ gossipsub.Attached  = gossipAggregate{}
	_ gossipsub.LinkAware = gossipAggregate{}
)

// errAggregateMessage is a message on the aggregate topic that is no chunk.
var errAggregateMessage = errors.New("segmentgossip: not an aggregate chunk")

// Write is the chunk with the group's claim to a peer not yet told of the group, and with an empty
// attachment otherwise (prepareWrite); each form is compressed once per chunk.
func (a gossipAggregate) Write(p peer.ID, c seacast.Chunk) ([]byte, bool) {
	cached, claim, ok := a.x.t.prepareWrite(rootOf(c.Group), c.Index, p)
	if !ok || cached == nil {
		return nil, false
	}
	cached.mu.Lock()
	defer cached.mu.Unlock()
	form := &cached.plain
	if claim != nil {
		form = &cached.claimed
	}
	if *form == nil {
		*form = snappy.Encode(nil, Attach(claim, c.Data))
		a.x.t.compressions.Add(1)
	}
	return *form, true
}

// Read is the chunk of a message: an error for data that is no attached frame, and no admission for
// a chunk the type refuses (admitAttachment), whose group it names all the same.
func (a gossipAggregate) Read(p peer.ID, data []byte) (seacast.Chunk, bool, error) {
	n, err := snappy.DecodedLen(data)
	if err != nil || n > MaxAggregateMessage {
		return seacast.Chunk{}, false, fmt.Errorf("%w: its length", errAggregateMessage)
	}
	msg, err := snappy.Decode(nil, data)
	if err != nil {
		return seacast.Chunk{}, false, fmt.Errorf("%w: %v", errAggregateMessage, err)
	}
	attachment, frame, ok := SplitAttached(msg)
	if !ok || !isAttachedFrame(frame) || len(frame) > maxAttachedFrame {
		return seacast.Chunk{}, false, fmt.Errorf("%w: no attached frame", errAggregateMessage)
	}
	key := [32]byte(frame[:32])
	c := seacast.Chunk{
		Group: seacast.NewGroupID(TypeAggregate, key, 0),
		Index: binary.LittleEndian.Uint32(frame[attachedIndexOffset:]),
	}
	if !a.x.t.admitAttachment(string(key[:]), attachment) {
		return c, false, nil
	}
	claim, _ := ReadAggregateClaim(attachment)
	c.Data = frame
	c.Ref = aggregateArrival{claim: claim, from: p}
	return c, true, nil
}

func (a gossipAggregate) Offerable(g seacast.GroupID) bool { return a.x.Offerable(g) }

func (a gossipAggregate) Told(g seacast.GroupID, p peer.ID) { a.x.Told(g, p) }

// Linked is the driver's word that p may lack what was written to it, at a new link to p or after a
// write to p failed: the next chunk of each group written to p carries the group's claim again, as
// on Waggle.
func (a gossipAggregate) Linked(p peer.ID) { a.x.Linked(p) }

// Places says whether the type met key's group (Known): a WANT or a holding of it is the aggregates'.
func (a gossipAggregate) Places(key [32]byte) bool { return a.x.t.Known(string(key[:])) }

// ChunkID is the chunk's message id on topic (AggregateMessageID), which leaves the attachment out.
func (gossipAggregate) ChunkID(topic string, c seacast.Chunk) (string, error) {
	id, ok := aggregateFrameID(topic, c.Data)
	if !ok {
		return "", errAggregateMessage
	}
	return id, nil
}
