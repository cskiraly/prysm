package segmentgossip

import (
	"math"
	"time"
)

// The payload path's values from seacast-lite.md §8's defaults, and its uplink threshold.
const (
	iwantWindow   = 200 * time.Millisecond // IWANT_WINDOW: one ask in flight per id, then move on
	promiseWait   = 400 * time.Millisecond // PROMISE: an unanswered ask past this parks the peer
	parkTTL       = 30 * time.Second       // PARK_TTL, per group
	paceTicks     = 16                     // the pace tick: a heartbeat over 16
	rttRef        = 112 * time.Millisecond // RTT_REF
	queueTarget   = 20 * time.Millisecond  // TARGET
	chunkBytes    = 12000                  // CHUNK_BYTES, ≈ 12 KB: a coded chunk at 1 MiB
	windowTimeout = 500 * time.Millisecond // WINDOW_TIMEOUT: a lost acknowledgement frees its slot
	askUplinkMbps = 50                     // ASK_UPLINK (seacast.md §4.13): below it the ask window stretches
)

// Window is seacast-lite.md §7.1's W for an uplink of mbps: what the uplink sends in RTT_REF + TARGET,
// in chunks of CHUNK_BYTES, one window per node: 69 at 50 Mbps.
func Window(mbps int) int {
	bytesPerSecond := float64(mbps) * 1e6 / 8
	return int(math.Ceil(bytesPerSecond * (rttRef + queueTarget).Seconds() / chunkBytes))
}
