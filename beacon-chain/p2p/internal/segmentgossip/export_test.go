package segmentgossip

import (
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/libp2p/go-libp2p/core/peer"
)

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
