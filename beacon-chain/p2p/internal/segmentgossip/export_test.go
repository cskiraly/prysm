package segmentgossip

import (
	"context"
	"time"

	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// HoldLoop keeps n's goroutine busy until release is called. For tests.
func HoldLoop(n *WaggleNode) (release func()) {
	held, done := make(chan struct{}), make(chan struct{})
	go func() {
		_ = n.b.Driver().Do(context.Background(), func(*seacast.Node[peer.ID], time.Time) {
			close(held)
			<-done
		})
	}()
	<-held
	return func() { close(done) }
}

// HeldCount is the number of root's segments the type keeps for its decode (NoteHeld). For tests.
func (t *PayloadType) HeldCount(root string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.groups[root].held)
}

// PutOffCount is the number of writes of root's group the type holds put off now; 0 without a
// record. For tests.
func (t *AggregateType) PutOffCount(root string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[root]; ok {
		return len(g.putOff)
	}
	return 0
}

// ClaimOf is the claim root's record holds; nil without a record. For tests.
func (t *AggregateType) ClaimOf(root string) []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g, ok := t.groups[root]; ok {
		return g.claim
	}
	return nil
}

// WaggleTypeOf is the object type a Waggle node over t reads, with verify its level 1. For tests.
func WaggleTypeOf(t *PayloadType, verify func(*ethpb.ExecutionPayloadSegment) ChunkVerdict) seacast.ObjectType {
	return &waggleType{t: t, verify: verify}
}

// WaggleWriterOf is the writer's settings of a Waggle node over t. For tests.
func WaggleWriterOf(t *PayloadType) seacast.WriterConfig {
	return waggleWriter(waggleRegistry{payload: &waggleType{t: t}}, nil)
}

// WaggleBeat is a Waggle node's heartbeat, and WagglePace its paced gossip's tick. For tests.
var WaggleBeat, WagglePace = waggleBeat, wagglePace

func WaggleAggregateTypeOf(t *AggregateType, verify func(peer.ID, []byte) ChunkVerdict) *waggleAggregateType {
	return &waggleAggregateType{t: t, verify: verify}
}

var ChunkOfAggregateSegment = chunkOfAggregateSegment

// GossipAggregateOf is the aggregates over t as a node on gossipsub runs them, with no level 1. For
// tests.
func GossipAggregateOf(t *AggregateType) gossipsub.Attached {
	return gossipAggregate{&waggleAggregateType{t: t}}
}

// RebuildAttached is the aggregates' level 2. For tests.
var RebuildAttached = rebuildAttached

// ErrAggregateMessage is the error of a message on the aggregate topic that is no chunk. For tests.
var ErrAggregateMessage = errAggregateMessage
