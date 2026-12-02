package p2p

import (
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/encoding/bytesutil"
	"github.com/OffchainLabs/prysm/v7/testing/require"
)

// TestDropSegmentGroupOverWaggle: a group the receiver's node was told to drop before any of it
// arrived reaches neither the receiver's accept hook nor its decode when the source publishes it; a
// group published after it still does. A drop at a digest where no node runs does nothing.
func TestDropSegmentGroupOverWaggle(t *testing.T) {
	svcs, digest := waggleServices(t, 2)
	testDropSegmentGroup(t, svcs, digest)
}

// TestDropSegmentGroupOverGossip: the same as TestDropSegmentGroupOverWaggle, on gossipsub's router.
func TestDropSegmentGroupOverGossip(t *testing.T) {
	svcs, digest := driverServices(t, 2)
	testDropSegmentGroup(t, svcs, digest)
}

func testDropSegmentGroup(t *testing.T, svcs []*waggleService, digest [4]byte) {
	src, dst := svcs[0], svcs[1]
	dropped := waggleTestGroup(t, 8, 4, 0xd1)
	kept := waggleTestGroup(t, 8, 4, 0xd2)
	require.NoError(t, dst.s.DropSegmentGroup(t.Context(), [4]byte{0xff, 0xff, 0xff, 0xff}, bytesutil.ToBytes32(dropped[0].Group)), "a digest with no node")
	require.NoError(t, dst.s.DropSegmentGroup(t.Context(), digest, bytesutil.ToBytes32(dropped[0].Group)))

	require.NoError(t, src.s.BroadcastSegments(t.Context(), dropped))
	require.NoError(t, src.s.BroadcastSegments(t.Context(), kept))
	require.Eventually(t, func() bool {
		dst.mu.Lock()
		defer dst.mu.Unlock()
		return dst.completed == 1
	}, 10*time.Second, 20*time.Millisecond, "the group published after the dropped one did not complete")
	time.Sleep(500 * time.Millisecond) // the stragglers
	dst.mu.Lock()
	reached := dst.groups[string(dropped[0].Group)]
	dst.mu.Unlock()
	require.Equal(t, 0, reached, "the dropped group's segments reached the accept hook")
	decoded := dst.decodedGroups()
	require.Equal(t, 1, len(decoded))
	require.Equal(t, bytesutil.ToBytes32(kept[0].Group), decoded[0].Group)
}
