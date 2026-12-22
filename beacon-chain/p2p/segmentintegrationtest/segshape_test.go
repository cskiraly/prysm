package segmentintegrationtest

import (
	"fmt"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/encoder"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/consensus-types/primitives"
	"github.com/OffchainLabs/prysm/v7/crypto/bls"
	"github.com/OffchainLabs/prysm/v7/testing/gossipsim"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/golang/snappy"
)

// TestGroupShapePerKind is SMSG_SEG_SHAPES's known answer: each kind cut to its own shape in one
// cell, as cell.sh asks for it. K is the kind's bytes over a 16,384 B unit, rounded up, and the
// parity K again (N = 2K). The payload is compressed first, as the SEACAST arms' is, so a fixed
// unit of 16,384 B would cut a 1 MiB payload into 65 chunks (the aggregate stays at 17); the unit
// follows the compressed length instead. A vote stays one uncoded chunk.
func TestGroupShapePerKind(t *testing.T) {
	params.SetupTestConfigCleanup(t)
	t.Setenv("SEGMENT_RS_CODE", "leo8")
	t.Setenv("SEGMENT_STRUCTURED_IDS", "1")
	sk, err := bls.RandKey()
	require.NoError(t, err)
	const unit = 16384
	for _, c := range []struct {
		name         string
		bytes, k, nN int
		fixedK       int // a fixed 16,384 B unit's chunk count on the compressed bytes
	}{
		{"payload", 1 << 20, 64, 128, 65},
		{"aggregates", 266240, 17, 34, 17},
	} {
		k := (c.bytes + unit - 1) / unit
		require.Equal(t, c.k, k, c.name)
		wp := snappy.Encode(nil, gossipsim.HighEntropyPayload(c.bytes, 7))
		require.Equal(t, true, len(wp) > c.bytes, c.name+": compression grows high-entropy bytes")
		require.Equal(t, c.fixedK, (len(wp)+unit-1)/unit, c.name+": a fixed unit's count")
		arm := shapedArm(t, wp, primitives.Slot(10000), groupShape{k: k, parity: k}, sk, structuredIDsEnabled())
		require.Equal(t, c.nN, len(arm.msgs), c.name)
		require.Equal(t, c.k, arm.completeAt(), c.name)
		require.Equal(t, c.nN, len(arm.known), c.name+": every frame its own digest")
		t.Logf("%s: %d B, compressed %d B, cut %s: %d frames, %d B on the wire, complete at %d", c.name, c.bytes, len(wp),
			groupShape{k: k, parity: k}, len(arm.msgs), arm.total, arm.completeAt())
	}
	vote := snappy.Encode(nil, gossipsim.HighEntropyPayload(2548, 7))
	arm := segmentedArm(t, vote, len(vote), sk, primitives.Slot(10000))
	require.Equal(t, 1, len(arm.msgs), "vote")
	require.Equal(t, 1, arm.completeAt(), "vote")

	// The projection's need by topic, on the topics kindTopic makes: each shaped kind's K, 1 on
	// the vote subnets when the votes are SEACAST's (0 without), 0 (the arm's need) on a seg
	// kind without a shape and on a kind sent whole.
	cfg := smallConfig{segVotes: true, segShapes: map[string]groupShape{"payload": {64, 64}, "aggregates": {17, 17}}}
	whole := func(name string) string {
		return fmt.Sprintf(p2p.GossipProtocolAndDigest+"smsg_%s_0", params.ForkDigest(params.BeaconConfig().FuluForkEpoch), name) +
			encoder.SszNetworkEncoder{}.ProtocolSuffix()
	}
	for _, c := range []struct {
		topic         string
		need, noVotes uint32
	}{
		{segmentTopicIndexed(0), 1, 0},
		{segmentTopicIndexed(1), 1, 0},
		{segmentTopic(), 1, 0},
		{segmentTopic() + "/smsg_payload_0", 64, 64},
		{segmentTopic() + "/smsg_aggregates_0", 17, 17},
		{segmentTopic() + "/smsg_other_0", 0, 0},
		{whole("block"), 0, 0},
		{whole("payload"), 0, 0},
	} {
		require.Equal(t, c.need, smallProjectionNeed(cfg)(c.topic), c.topic)
		noVotes := cfg
		noVotes.segVotes = false
		require.Equal(t, c.noVotes, smallProjectionNeed(noVotes)(c.topic), c.topic+" (votes whole)")
	}
}

// TestSegShapesCoded checks which SMSG_SEG_SHAPES values give a kind parity, the coded group that lets SEGMENT_RS_CODE
// run beside an arm without SEGMENT_PARITY (the SEACAST row's 17+17 beside the whole arm).
func TestSegShapesCoded(t *testing.T) {
	for spec, want := range map[string]bool{
		"":                              false,
		"aggregates:17+17":              true,
		"aggregates:64+0":               false,
		"payload:64+64,aggregates:17+0": true,
		"payload:64+0,aggregates:17+1":  true,
		"aggregates:17":                 false,
		"aggregates17+17":               false,
		"aggregates:17+x":               false,
	} {
		require.Equal(t, want, segShapesCoded(spec), spec)
	}
}
