package segmentgossip_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p/internal/segmentgossip"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/libp2p/go-libp2p/core/peer"
)

// The aggregates' expiry, as pq-silver f06eaec1c2 has it: a group opens at the wall slot of its first
// chunk (mod.rs:579), and is freed at the end of that slot (store.rs:600-617), its put-off writes
// with it. A freed key opens nothing again while it is in a ring of 256 (4 * 64, the store's freed).

// newClockType is a node whose type's clock reads *clock until its first advance.
func newClockType(v *aggregateVectors, clock *uint64) *ruleNode {
	return newRuleNode(v, segmentgossip.AggregateConfig{CurrentSlot: func() uint64 { return *clock }})
}

// A group's record is keyed by the wall slot of its first chunk, not by its claim's slot:
// before the type's first advance the clock's slot, and after it the type's own.
func TestAggregateTypeWallSlot(t *testing.T) {
	v := loadAggregateVectors(t)
	clock := uint64(40)
	n := newClockType(v, &clock)
	a, b := newRuleGroup(t, v, 0b111, 0, false), newRuleGroup(t, v, 0b011, 1, false)
	require.Equal(t, true, n.t.Open(a.root, v.Topic, a.claim, a.n, a.k, ruleSender))
	slot, ok := n.t.SlotOf(a.root)
	require.Equal(t, true, ok)
	require.Equal(t, uint64(40), slot, "not the claim's %d", v.Input.Slot)
	n.t.Advance(45, nil)
	clock = 99
	require.Equal(t, true, n.t.Open(b.root, v.Topic, b.claim, b.n, b.k, ruleSender))
	slot, ok = n.t.SlotOf(b.root)
	require.Equal(t, true, ok)
	require.Equal(t, uint64(45), slot)
}

// Silver's a_freed_group_is_not_opened_again: a group is due at the end of its slot and not
// before. Once freed, its record is gone (no topic, no slot, no held state, no place for its key), a
// late chunk of it, claim and all, is refused and opens nothing, the group is not offered, and a
// chunk of it queued for a peer is not written. A group opened in the next slot is due at that
// slot's end.
func TestAggregateTypeFreedGroupIsNotOpenedAgain(t *testing.T) {
	v := loadAggregateVectors(t)
	clock := uint64(40)
	n := newClockType(v, &clock)
	g := newRuleGroup(t, v, 0b111, 0, false)
	receive(t, n, g, 0, 1)
	require.Equal(t, 0, len(n.t.Ending(40)))
	ended := n.t.Ending(41)
	require.DeepEqual(t, []string{g.root}, ended)
	require.Equal(t, false, n.t.Freed(g.root))
	n.t.Advance(41, ended)
	require.Equal(t, true, n.t.Freed(g.root))
	_, ok := n.t.Held(g.root)
	require.Equal(t, false, ok, "a freed group's record stands")
	_, ok = n.t.TopicOf(g.root)
	require.Equal(t, false, ok)
	_, ok = n.t.SlotOf(g.root)
	require.Equal(t, false, ok)
	require.Equal(t, false, n.a.Places([32]byte([]byte(g.root))), "a freed group placed")
	_, ok, err := n.read(ruleSender, g.message(2, g.claim))
	require.NoError(t, err)
	require.Equal(t, false, ok, "a freed group's late chunk admitted")
	require.Equal(t, false, n.t.Openable(g.root, g.claim))
	require.Equal(t, false, n.t.Open(g.root, v.Topic, g.claim, g.n, g.k, ruleSender), "a freed group opened again")
	_, ok = n.t.Held(g.root)
	require.Equal(t, false, ok)
	require.Equal(t, false, n.a.Offerable(g.id()), "a freed group offered")
	_, ok = n.write(g, 0, peer.ID("t-peer"))
	require.Equal(t, false, ok, "a freed group's chunk written")

	h := newRuleGroup(t, v, 0b011, 1, false)
	receive(t, n, h, 0)
	require.Equal(t, 0, len(n.t.Ending(41)))
	require.DeepEqual(t, []string{h.root}, n.t.Ending(42))
}

// The freed keys are a ring of 256, as Silver's: of 257 groups freed in the order opened, the
// first is forgotten and opens again, and the second does not.
func TestAggregateTypeFreedRing(t *testing.T) {
	v := loadAggregateVectors(t)
	clock := uint64(40)
	n := newClockType(v, &clock)
	g := newRuleGroup(t, v, 0b111, 0, false)
	roots := make([]string, 257)
	for i := range roots {
		roots[i] = string(append(bytes.Repeat([]byte{0xF7}, 30), byte(i>>8), byte(i)))
		require.Equal(t, true, n.t.Open(roots[i], v.Topic, g.claim, g.n, g.k, ruleSender), "group %d", i)
	}
	ended := n.t.Ending(41)
	require.DeepEqual(t, roots, ended)
	n.t.Advance(41, ended)
	require.Equal(t, false, n.t.Freed(roots[0]))
	require.Equal(t, true, n.t.Freed(roots[1]))
	require.Equal(t, true, n.t.Open(roots[0], v.Topic, g.claim, g.n, g.k, ruleSender), "the forgotten key")
	require.Equal(t, false, n.t.Open(roots[1], v.Topic, g.claim, g.n, g.k, ruleSender), "a key still in the ring")
}

// A freed group's writes go with it: those put off, and those given back but not yet taken.
// Only the groups named at the advance are freed: a group due but not named stays, to go at the next
// advance that names it.
func TestAggregateTypeFreedGroupDropsItsWrites(t *testing.T) {
	v := loadAggregateVectors(t)
	clock := uint64(40)
	n := newClockType(v, &clock)
	best, covered, other := newRuleGroup(t, v, 0b111, 0, false), newRuleGroup(t, v, 0b011, 1, false), newRuleGroup(t, v, 0b001, 2, false)
	receive(t, n, best, 0)
	receive(t, n, covered, 0)
	receive(t, n, other, 0)
	require.DeepEqual(t, []bool{false, true, true}, heldStates(t, n, best, covered, other))
	for i := range 3 {
		_, ok := n.write(covered, 0, peer.ID(fmt.Sprintf("t-%d", i)))
		require.Equal(t, false, ok)
		_, ok = n.write(other, 0, peer.ID(fmt.Sprintf("t-%d", i)))
		require.Equal(t, false, ok)
	}
	n.t.Settle(covered.root, true)
	require.Equal(t, 3, n.t.PutOffCount(other.root))
	n.t.Advance(41, []string{best.root, covered.root, other.root})
	require.Equal(t, 0, len(n.t.Released()), "a freed group's writes given back")
	require.Equal(t, 0, n.t.PutOffCount(other.root))

	d := newRuleGroup(t, v, 0b111, 3, false)
	receive(t, n, d, 0)
	ended := n.t.Ending(42)
	require.DeepEqual(t, []string{d.root}, ended)
	n.t.Advance(42, nil)
	_, ok := n.t.Held(d.root)
	require.Equal(t, true, ok, "a group freed that the advance did not name")
	n.t.Advance(43, n.t.Ending(43))
	_, ok = n.t.Held(d.root)
	require.Equal(t, false, ok)
}
