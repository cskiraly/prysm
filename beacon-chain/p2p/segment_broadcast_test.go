package p2p

import (
	"bytes"
	"context"
	"testing"
	"time"

	p2ptest "github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/testing"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/container/segments"
	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// segmentMessages builds the segmentation a publisher would hand to the broadcaster.
func segmentMessages(t *testing.T, msgLen, segSize int) []*segments.SegmentMessage {
	h, err := segments.HasherByID(segments.HashSHA256)
	require.NoError(t, err)
	msg := make([]byte, msgLen)
	for i := range msg {
		msg[i] = byte(i)
	}
	built, err := segments.BuildSegmentMessages(msg, segSize, h)
	require.NoError(t, err)
	require.NoError(t, segments.WithContext(built, h, 1, bytes.Repeat([]byte{0xbb}, 32)))
	return built
}

// TestBroadcastSegments covers what BroadcastSegments does before a node takes the batch. The
// publish on each binding is the binding's test's (TestBroadcastSegmentsOverWaggle,
// TestBroadcastSegmentsOverGossip).
func TestBroadcastSegments(t *testing.T) {
	params.SetupTestConfigCleanup(t)

	t.Run("empty batch is a no-op", func(t *testing.T) {
		// Must not reach fork digest lookup or publish, so a nil service is safe here.
		s := &Service{}
		require.NoError(t, s.BroadcastSegments(context.Background(), nil))
	})

	t.Run("test double records the whole batch", func(t *testing.T) {
		// Confirms the batch reaches the broadcaster intact: every segment, in order.
		p := p2ptest.NewTestP2P(t)
		segs := segmentMessages(t, 500, 64)
		require.NoError(t, p.BroadcastSegments(context.Background(), segs))
		got := p.BroadcastedSegments()
		require.Equal(t, len(segs), len(got))
		for i := range segs {
			require.Equal(t, segs[i].Index, got[i].Index)
			require.DeepEqual(t, segs[i].Data, got[i].Data)
		}
	})

	t.Run("segments survive the SSZ wire type", func(t *testing.T) {
		// A reader must recover every segment exactly, or reassembly on the far side would fail
		// for reasons unrelated to gossip.
		for _, m := range segmentMessages(t, 300, 64) {
			pb, err := m.ToProto()
			require.NoError(t, err)
			enc, err := pb.MarshalSSZ()
			require.NoError(t, err)
			back := &ethpb.ExecutionPayloadSegment{}
			require.NoError(t, back.UnmarshalSSZ(enc))
			seg, hasher, err := segments.FromProto(back)
			require.NoError(t, err)
			require.NoError(t, seg.Verify(hasher))
		}
	})

	t.Run("no node is an error", func(t *testing.T) {
		// A caller sending only the segments falls back to the whole envelope on this error, so
		// a digest without a node must not look like a publish.
		svc := &Service{
			cfg:                   &Config{},
			genesisTime:           time.Now(),
			genesisValidatorsRoot: bytesutil.PadTo([]byte{'A'}, 32),
		}
		p1 := p2ptest.NewTestP2P(t)
		svc.host = p1.BHost
		svc.pubsub = p1.PubSub()
		svc.joinedTopics = map[string]*pubsub.Topic{}
		err := svc.BroadcastSegments(context.Background(), segmentMessages(t, 500, 64))
		require.ErrorIs(t, err, ErrSegmentsNoPeers)
	})
}
