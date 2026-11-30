package segmentgossip

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/OffchainLabs/prysm/v7/container/segments"
	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
	"github.com/golang/snappy"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The index is the first of three uint32 fields at the end of the fixed section.
const attachedIndexOffset = segments.AttachedFixedLen - 3*4

// waggleAggregateType carries the aggregate's frame as Chunk.Data and keeps its attachment and sender in Ref.
type waggleAggregateType struct {
	t       *AggregateType
	verify  func(peer.ID, []byte) ChunkVerdict
	ignored chunkRef
}

type aggregateArrival struct {
	claim []byte
	from  peer.ID
}

var (
	_ waggle.Attached    = (*waggleAggregateType)(nil)
	_ seacast.ObjectType = (*waggleAggregateType)(nil)
)

func (x *waggleAggregateType) Write(p peer.ID, c seacast.Chunk) ([]byte, []byte, bool) {
	cached, claim, ok := x.t.prepareWrite(rootOf(c.Group), c.Index, p)
	if !ok || cached == nil {
		return nil, nil, false
	}
	cached.mu.Lock()
	defer cached.mu.Unlock()
	if cached.pieces == nil {
		cached.pieces = snappy.Encode(nil, c.Data)
		x.t.compressions.Add(1)
	}
	return claim, cached.pieces, true
}

func (x *waggleAggregateType) Read(p peer.ID, g seacast.GroupID, attachment, pieces []byte) (seacast.Chunk, bool, error) {
	if len(g) != seacast.GroupIDLen || g.Type() != pubsub.SeacastTypeAggregate || g.Index() != 0 {
		return seacast.Chunk{}, false, fmt.Errorf("%w: invalid aggregate ObjectID", wire.ErrViolation)
	}
	n, err := snappy.DecodedLen(pieces)
	if err != nil || n < segments.AttachedFixedLen || n > maxAttachedFrame {
		return seacast.Chunk{}, false, fmt.Errorf("%w: invalid aggregate frame length", wire.ErrViolation)
	}
	frame, err := snappy.Decode(nil, pieces)
	if err != nil {
		return seacast.Chunk{}, false, fmt.Errorf("%w: decompress aggregate frame: %v", wire.ErrViolation, err)
	}
	key := g.Key()
	if !bytes.Equal(frame[:len(key)], key[:]) {
		return seacast.Chunk{}, false, fmt.Errorf("%w: aggregate ObjectID does not match the frame", wire.ErrViolation)
	}
	if !x.t.admitAttachment(string(key[:]), attachment) {
		return seacast.Chunk{}, false, nil
	}
	claim, _ := ReadAggregateClaim(attachment)
	return seacast.Chunk{
		Group: g,
		Index: binary.LittleEndian.Uint32(frame[attachedIndexOffset:]),
		Data:  frame,
		Ref:   aggregateArrival{claim: bytes.Clone(claim), from: p},
	}, true, nil
}

func (x *waggleAggregateType) Offerable(g seacast.GroupID) bool {
	root := rootOf(g)
	return !x.t.Freed(root) && x.t.SeacastOfferable(root)
}

func (x *waggleAggregateType) Told(g seacast.GroupID, p peer.ID) {
	x.t.SeacastTold(rootOf(g), p)
}

func (x *waggleAggregateType) IndexCount(g seacast.GroupID) int { return x.t.IndexCount(rootOf(g)) }
func (x *waggleAggregateType) Threshold(g seacast.GroupID) int  { return x.t.Threshold(rootOf(g)) }
func (x *waggleAggregateType) Authenticable(g seacast.GroupID) bool {
	return x.t.HeaderKnown(rootOf(g))
}
func (x *waggleAggregateType) SlotOf(g seacast.GroupID) (uint64, bool) {
	return x.t.SlotOf(rootOf(g))
}

func (x *waggleAggregateType) Verify(c seacast.Chunk) seacast.Verdict {
	if r := refOf(c); x.ignored == r {
		x.ignored = chunkRef{}
		return seacast.VerdictDefer
	}
	x.ignored = chunkRef{}
	a, ok := c.Ref.(aggregateArrival)
	if !ok {
		return seacast.VerdictReject
	}
	// Sync accepts the same frame and claim as a gossip message, including the attachment length.
	switch x.verify(a.from, snappy.Encode(nil, Attach(a.claim, c.Data))) {
	case ChunkAccept:
		return seacast.VerdictAccept
	case ChunkReject:
		return seacast.VerdictReject
	default:
		x.ignored = refOf(c)
		return seacast.VerdictDefer
	}
}

func chunkOfAggregateSegment(seg *segments.SegmentMessage) (seacast.Chunk, error) {
	frame, err := seg.MarshalAttached()
	if err != nil {
		return seacast.Chunk{}, err
	}
	return seacast.Chunk{
		Group: seacast.NewGroupID(pubsub.SeacastTypeAggregate, [32]byte(seg.Group), 0),
		Index: seg.Index,
		Data:  frame,
	}, nil
}

// ChunkID hashes an aggregate's decompressed frame and leaves the attachment out, as Silver does.
func (*waggleAggregateType) ChunkID(c seacast.Chunk) (string, error) {
	hash := sha256.Sum256(c.Data)
	id := binary.LittleEndian.AppendUint32([]byte(c.Group), c.Index)
	return string(append(id, hash[:20]...)), nil
}
