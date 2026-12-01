package p2p

import (
	"strings"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/sirupsen/logrus"
	logTest "github.com/sirupsen/logrus/hooks/test"
)

func TestSegmentGossipParams(t *testing.T) {
	stock := pubsubGossipParam()
	require.Equal(t, pubsub.DefaultGossipSubParams().MaxIHaveMessages, stock.MaxIHaveMessages)

	reset := features.InitWithReset(&features.Flags{EnableSegmentedPayloadGossip: true})
	defer reset()
	on := pubsubGossipParam()
	require.Equal(t, segmentgossip.MaxIHaveMessages, on.MaxIHaveMessages)
}

const segmentGroupNoted = "Payload segment group noted"

// segmentGroupLines returns the hook's lines of a group's first noting.
func segmentGroupLines(hook *logTest.Hook) []*logrus.Entry {
	var lines []*logrus.Entry
	for _, e := range hook.AllEntries() {
		if e.Message == segmentGroupNoted {
			lines = append(lines, e)
		}
	}
	return lines
}

// TestSegmentGroupSeenLogsTheFirstNoting: with the payload's path on, a group's first noting logs
// one Info line with its root, the slot the type keyed it by (the slot last advanced to, here 9, not
// the clock's 7), its threshold, count and topic. A second noting of the group logs none, and with
// the path off nothing is logged.
func TestSegmentGroupSeenLogsTheFirstNoting(t *testing.T) {
	const topic = "/eth2/ffffffff/execution_payload_segment/ssz_snappy"
	root := [32]byte{0xab, 0x01}
	hook := logTest.NewGlobal()

	off := &Service{}
	off.SegmentGroupSeen(root, topic, 64, 32)
	require.Equal(t, 0, len(segmentGroupLines(hook)), "lines with the path off")

	svc := &Service{
		segmentPayloadType: segmentgossip.NewPayloadType(segmentgossip.PayloadConfig{
			CurrentTopic: func() string { return topic },
			CurrentSlot:  func() uint64 { return 7 },
			UplinkMbps:   100,
		}),
	}
	svc.segmentPayloadType.Advance(9)
	svc.SegmentGroupSeen(root, topic, 64, 32)
	require.Equal(t, 1, len(segmentGroupLines(hook)), "lines after the first noting")
	svc.SegmentGroupSeen(root, topic, 64, 32)
	lines := segmentGroupLines(hook)
	require.Equal(t, 1, len(lines), "lines after the second noting of the group")
	e := lines[0]
	require.Equal(t, logrus.InfoLevel, e.Level)
	require.Equal(t, "0xab01"+strings.Repeat("0", 60), e.Data["group"])
	require.Equal(t, uint64(9), e.Data["slot"])
	require.Equal(t, 32, e.Data["k"])
	require.Equal(t, 64, e.Data["n"])
	require.Equal(t, topic, e.Data["topic"])
}
