package segmentgossip_test

import (
	"bytes"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/golang/snappy"
)

// The aggregates' admission on gossipsub (gossipAggregate.Read, admitAttachment), as pq-silver
// f06eaec1c2 takes a chunk (read_chunk, mod.rs:579-591): "An aggregate's group opens with its claim.
// A chunk without one is of a sender that took this node to have it: not taken, and no fault of the
// sender." The driver drops a refused copy without a fault, so a later copy with the claim can open
// the group.
//
// Silver reads a chunk to the end before it takes the next. The driver admits every chunk of what it
// read before level 1 runs on any, so the claim a copy carries is noted at its admission: a claimless
// copy of the group that comes after it, in the same RPC or before the claimed copy's validation
// opened the record, is taken, and the record opens with the noted claim.

// A claimless chunk of a group the type has no record of is refused at admission, and named all
// the same; a copy with the claim is taken, and its claim noted; a claimless copy of a noted group is
// then taken, and the record opens with the noted claim. The first claim noted stands. A group with
// a record takes any copy; a freed group's copies, claimed or not, are refused. A message that is no
// attached message is an error, which the router charges its sender for; a claim of another version
// is no claim, and its copy is refused without one.
func TestAggregateTypeAdmit(t *testing.T) {
	v := loadAggregateVectors(t)
	n := newRuleType(v, segmentgossip.AggregateRuleSilver)
	g := newRuleGroup(t, v, 0b111, 0, false)

	admit := func(data []byte) bool {
		t.Helper()
		c, ok, err := n.read(ruleSender, data)
		require.NoError(t, err)
		require.Equal(t, g.id(), c.Group, "the copy names its group")
		return ok
	}
	require.Equal(t, false, admit(g.message(1, nil)), "a claimless chunk of an unknown group")
	require.Equal(t, false, n.t.Known(g.root), "a refused copy's group noted")
	require.Equal(t, true, admit(g.message(0, g.claim)), "a chunk with the claim")
	require.Equal(t, true, admit(g.message(1, nil)), "a claimless chunk of a noted group")
	other := claimWith(t, v, 0b011)
	require.Equal(t, true, admit(g.message(2, other)), "a second claim")
	require.Equal(t, true, n.t.Open(g.root, v.Topic, nil, g.n, g.k, ruleSender), "the record opens with the noted claim")
	require.DeepEqual(t, g.claim, n.t.ClaimOf(g.root), "the first claim noted stands")
	require.Equal(t, true, admit(g.message(3, nil)), "a claimless chunk of a recorded group")

	h := newRuleGroup(t, v, 0b011, 1, false)
	require.Equal(t, false, n.t.Open(h.root, v.Topic, nil, h.n, h.k, ruleSender), "no claim given and none noted")
	_, ok := n.t.Held(h.root)
	require.Equal(t, false, ok)

	ended := n.t.Ending(v.Input.Slot + 1)
	require.DeepEqual(t, []string{g.root}, ended)
	n.t.Advance(v.Input.Slot+1, ended)
	require.Equal(t, false, admit(g.message(0, g.claim)), "a freed group's chunk with the claim")
	require.Equal(t, false, admit(g.message(1, nil)), "a freed group's claimless chunk")

	_, ok, err := n.read(ruleSender, []byte{0xff, 0xff, 0xff})
	require.ErrorIs(t, err, segmentgossip.ErrAggregateMessage, "a message that does not decode")
	require.Equal(t, false, ok)
	_, ok, err = n.read(ruleSender, snappy.Encode(nil, []byte{9, 0, 1}))
	require.ErrorIs(t, err, segmentgossip.ErrAggregateMessage, "a message that does not split")
	require.Equal(t, false, ok)
	wrong := bytes.Clone(h.claim)
	wrong[0] = 2
	c, ok, err := n.read(ruleSender, h.message(0, wrong))
	require.NoError(t, err)
	require.Equal(t, false, ok, "a claim of another version is no claim")
	require.Equal(t, h.id(), c.Group)
	require.Equal(t, false, n.t.Known(h.root))
}

// The noted claims are a ring of 256, as the freed keys are: of 257 groups noted in order, the
// first is forgotten and its claimless copy refused again, and the second's is taken. Each group's
// chunk is g's frame under the group's key.
func TestAggregateTypeAdmitNotedRing(t *testing.T) {
	v := loadAggregateVectors(t)
	n := newRuleType(v, segmentgossip.AggregateRuleSilver)
	g := newRuleGroup(t, v, 0b111, 0, false)
	message := func(root string, i int, attachment []byte) []byte {
		frame := bytes.Clone(g.frames[i])
		copy(frame, root)
		return snappy.Encode(nil, segmentgossip.Attach(attachment, frame))
	}
	admit := func(root string, data []byte) bool {
		t.Helper()
		c, ok, err := n.read(ruleSender, data)
		require.NoError(t, err)
		require.Equal(t, aggregateGroupID(root), c.Group)
		return ok
	}
	roots := make([]string, 257)
	for i := range roots {
		roots[i] = string(append(bytes.Repeat([]byte{0xE5}, 30), byte(i>>8), byte(i)))
		require.Equal(t, true, admit(roots[i], message(roots[i], 0, g.claim)), "group %d", i)
	}
	require.Equal(t, false, admit(roots[0], message(roots[0], 1, nil)), "the forgotten group")
	require.Equal(t, true, admit(roots[1], message(roots[1], 1, nil)), "a group still noted")
}
