package p2p

import (
	"testing"

	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/testing/require"
)

// TestSegmentNodeConfigRepairPush: --seacast-repair-push reaches the node's settings on both bindings,
// and without it the node pushes none of what a decode rebuilt.
func TestSegmentNodeConfigRepairPush(t *testing.T) {
	for _, on := range []bool{false, true} {
		for _, m := range []segmentNodeMetrics{segmentGossipMetrics, segmentWaggleMetrics} {
			reset := features.InitWithReset(&features.Flags{
				EnableSegmentedPayloadGossip: true, SeacastUplinkMbps: 50, SeacastRepairPush: on,
			})
			cfg := (&Service{}).segmentNodeConfig(t.Context(), [4]byte{}, "topic", "", m, nil, nil, nil)
			reset()
			require.Equal(t, on, cfg.RepairPush, "the flag %v", on)
		}
	}
}
