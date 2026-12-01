package p2p_test

import (
	"bytes"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/testing/require"
)

// TestPayloadTypeShape checks the type's answers for a group before and after its first segment passed.
func TestPayloadTypeShape(t *testing.T) {
	typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
		CurrentTopic: func() string { return "/eth2/aaaaaaaa/execution_payload_segment/ssz_snappy" },
		CurrentSlot:  func() uint64 { return 9 },
		UplinkMbps:   100,
	})
	root := string(bytes.Repeat([]byte{1}, 32))
	require.Equal(t, segmentgossip.MaxPlainChunks, typ.IndexCount(root))
	require.Equal(t, segmentgossip.MaxPlainChunks, typ.Threshold(root))
	_, ok := typ.SlotOf(root)
	require.Equal(t, false, ok)
	topic, ok := typ.TopicOf(root)
	require.Equal(t, true, ok)
	require.Equal(t, "/eth2/aaaaaaaa/execution_payload_segment/ssz_snappy", topic)
	_, ok = typ.TopicOf("short")
	require.Equal(t, false, ok)
	// Before the node knows its fork digest, an unrecorded group has no topic.
	early := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
		CurrentTopic: func() string { return "" },
		CurrentSlot:  func() uint64 { return 0 },
		UplinkMbps:   100,
	})
	_, ok = early.TopicOf(root)
	require.Equal(t, false, ok)

	older := "/eth2/00000000/execution_payload_segment/ssz_snappy"
	require.Equal(t, true, typ.NoteGroup(root, older, 128, 64))
	require.Equal(t, false, typ.NoteGroup(root, "/eth2/ffffffff/execution_payload_segment/ssz_snappy", 1, 1))
	require.Equal(t, 128, typ.IndexCount(root))
	require.Equal(t, 64, typ.Threshold(root))
	slot, ok := typ.SlotOf(root)
	require.Equal(t, true, ok)
	require.Equal(t, uint64(9), slot)
	// The recorded topic, not the current digest's: a rebuilt segment keeps its message id.
	topic, ok = typ.TopicOf(root)
	require.Equal(t, true, ok)
	require.Equal(t, older, topic)

	// The record stays while the node's window has passed the group, so that the group is not noted
	// again at a later slot, and goes RecordSlots slots after the group's slot.
	typ.Advance(12)
	slot, ok = typ.SlotOf(root)
	require.Equal(t, true, ok, "the group's slot forgotten")
	require.Equal(t, uint64(9), slot)
	require.Equal(t, false, typ.NoteGroup(root, older, 128, 64), "the group noted again")
	typ.Advance(9 + typ.RecordSlots() - 1)
	_, ok = typ.SlotOf(root)
	require.Equal(t, true, ok)
	typ.Advance(9 + typ.RecordSlots())
	_, ok = typ.SlotOf(root)
	require.Equal(t, false, ok, "the record kept past RecordSlots")
	require.Equal(t, segmentgossip.MaxPlainChunks, typ.IndexCount(root))

	// Once the type has a slot, a group is noted at that slot, not the clock's (9 here), so that the
	// type and the nodes read one clock.
	fresh := string(bytes.Repeat([]byte{2}, 32))
	require.Equal(t, true, typ.NoteGroup(fresh, older, 4, 2))
	slot, ok = typ.SlotOf(fresh)
	require.Equal(t, true, ok)
	require.Equal(t, uint64(9+typ.RecordSlots()), slot)
}

// The type keeps a group's record for two epochs of the configured slots, the span of the node's seen
// cache (setPubSubParameters), not a fixed 64 slots.
func TestPayloadTypeRecordSpanFollowsTheEpoch(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  *params.BeaconChainConfig
		span uint64
	}{
		{"minimal, 8 slots an epoch", params.MinimalSpecConfig(), 16},
		{"mainnet, 32 slots an epoch", params.MainnetConfig(), 64},
	} {
		t.Run(c.name, func(t *testing.T) {
			params.SetupTestConfigCleanup(t)
			params.OverrideBeaconConfig(c.cfg.Copy())
			const topic = "/eth2/aaaaaaaa/execution_payload_segment/ssz_snappy"
			typ := segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
				CurrentTopic: func() string { return topic },
				CurrentSlot:  func() uint64 { return 9 },
				UplinkMbps:   100,
			})
			root := string(bytes.Repeat([]byte{1}, 32))
			require.Equal(t, true, typ.NoteGroup(root, topic, 4, 2))
			typ.Advance(9 + c.span - 1)
			_, ok := typ.SlotOf(root)
			require.Equal(t, true, ok, "the record dropped before two epochs")
			typ.Advance(9 + c.span)
			_, ok = typ.SlotOf(root)
			require.Equal(t, false, ok, "the record kept past two epochs")
		})
	}
}
