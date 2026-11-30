package segmentgossip

import (
	"math"

	seacast "github.com/cskiraly/seacast-go"
)

// The payload's push budget (seacast-lite.md §8's R and R_FAST): a forwarding node pushes each
// chunk to R peers of the mesh, and a node of the fast class, at FAST_UPLINK or more, to R_FAST.
const (
	pushBudget     = 2
	pushBudgetFast = 6
	fastUplinkMbps = 500
	projectFanIn   = 2 // FAN_IN
	// maxUplinkMbps is the largest uplink, in Mbps, whose bits per second fit an int64.
	maxUplinkMbps = math.MaxInt64 / 1_000_000
)

// PayloadParams is the payload type's parameters on SEACAST's path (seacast.md §6.1), which the node
// runs for the aggregates too. No serve limit: the zero value. No decode: the node decodes nothing,
// since Prysm's accept path rebuilds the payload.
func PayloadParams(uplinkMbps int) seacast.TypeParams {
	r := pushBudget
	if uplinkMbps >= fastUplinkMbps {
		r = pushBudgetFast
	}
	return seacast.TypeParams{
		RNode: r,
		// The source's budget: seacast-lite.md §5.1 has the source push each chunk to R peers
		// whatever its uplink. This port keeps the source at its class's budget, R_FAST at
		// FAST_UPLINK or more, until that rule is measured.
		RSource: r,
		// FAN_IN (seacast-lite.md §8): one other pusher assumed as fast as this node, so the projection
		// counts what was sent to a peer and not yet confirmed twice (§7.2).
		ProjectFanIn: projectFanIn,
	}
}
