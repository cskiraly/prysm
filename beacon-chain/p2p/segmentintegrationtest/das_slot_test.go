package segmentintegrationtest

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/encoder"
	"github.com/OffchainLabs/prysm/v7/config/params"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// dasRelabelSlot is a cell's wire form with its prefix's slot changed to slot and its stub proof
// recomputed over the new prefix: a copy that names another slot under the same block root, as a
// forger can make it, since the stub proof is public.
func dasRelabelSlot(t *testing.T, wire []byte, slot uint64, cellBytes int) []byte {
	t.Helper()
	decoded, err := encoder.DecodeSnappy(wire, params.BeaconConfig().MaxPayloadSize)
	require.NoError(t, err)
	seg := append([]byte(nil), decoded[sszBytesFieldOffset:]...)
	binary.LittleEndian.PutUint64(seg[segIDSlotAt:], slot)
	prefix, cell := seg[:segIDPrefixLen], seg[segIDPrefixLen:segIDPrefixLen+cellBytes]
	copy(seg[segIDPrefixLen+cellBytes:], dasStubProof(prefix, cell))
	var buf bytes.Buffer
	_, err = encoder.SszNetworkEncoder{}.EncodeGossip(&buf, &ethpb.ExecutionPayloadSegment{Segment: seg})
	require.NoError(t, err)
	return buf.Bytes()
}

// TestDasLevel1Slot is level 1's slot check (protocol-v2.md §1's table, the verify row; protocol.md
// §3's validate_chunk; spec f6c19db): a cell's copy whose slot is not its header's is rejected, on
// either axis. In the harness a block's root is cellBlockRoot of its header's slot, so a copy names
// its header's slot exactly when its block root is that slot's. The relabelled copy's stub proof is
// recomputed, so only the slot check can reject it.
func TestDasLevel1Slot(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1, seacast: true, rowDelay: time.Second, rowServeLimit: 64}
	d := newDasState(t, cfg, 100, 7)
	b := dasBuild(t, cfg, 1)
	dasBuildRows(t, b, cfg, 7)
	d.newMessage(b)
	c, r := 5, 7
	s := b.rowMap[r]
	// Controls: the copies as built pass, and relabelled to their own slot they still pass.
	require.Equal(t, true, dasVerify(b.wire[c][r], c, cfg.rows, cfg.cellBytes), "the column form as built")
	require.Equal(t, true, d.dasVerifyRow(b.rowWire[c][r], s), "the row form as built")
	own := uint64(b.slot)
	require.Equal(t, true, dasVerify(dasRelabelSlot(t, b.wire[c][r], own, cfg.cellBytes), c, cfg.rows, cfg.cellBytes),
		"the column form relabelled to its own slot")
	require.Equal(t, true, d.dasVerifyRow(dasRelabelSlot(t, b.rowWire[c][r], own, cfg.cellBytes), s),
		"the row form relabelled to its own slot")
	// The check: another slot under the same block root is rejected.
	for _, other := range []uint64{own + 1, own - 1, 0} {
		require.Equal(t, false, dasVerify(dasRelabelSlot(t, b.wire[c][r], other, cfg.cellBytes), c, cfg.rows, cfg.cellBytes),
			"the column form naming another slot")
		require.Equal(t, false, d.dasVerifyRow(dasRelabelSlot(t, b.rowWire[c][r], other, cfg.cellBytes), s),
			"the row form naming another slot")
	}
}

// TestDasChunkSlot: both cell types read the slot a copy names from its structured id, for the fork's
// drop_stale_waits (pubsub.ChunkSlotter).
func TestDasChunkSlot(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	cfg := &dasConfig{rows: 32, cellBytes: 2048, cgc: 8, floor: 6, sourceFloor: 2, rowSubnets: 32, repairFloor: 1, seacast: true, rowDelay: time.Second, rowServeLimit: 64}
	b := dasBuild(t, cfg, 1)
	dasBuildRows(t, b, cfg, 7)
	var _ pubsub.ChunkSlotter = (*dasColumnType)(nil)
	var _ pubsub.ChunkSlotter = (*dasRowType)(nil)
	s, ok := (*dasColumnType)(nil).ChunkSlot(b.colIDs[5][7])
	require.Equal(t, true, ok)
	require.Equal(t, uint64(b.slot), s, "the column form's slot")
	s, ok = (*dasRowType)(nil).ChunkSlot(b.rowIDs[5][7])
	require.Equal(t, true, ok)
	require.Equal(t, uint64(b.slot), s, "the row form's slot")
}
