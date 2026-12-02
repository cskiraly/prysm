package segments

import (
	"errors"
	"testing"

	"github.com/OffchainLabs/prysm/v7/testing/require"
)

// TestReassemblerAdmit: Admit verifies a segment and opens its group as Add does, authenticating the
// descriptor once, but buffers nothing and delivers nothing; Add then takes nothing of that group.
func TestReassemblerAdmit(t *testing.T) {
	h := testHasher(t)
	msgs, err := BuildCodedSegmentMessages(msgOfLen(4*64+7), 64, 4, h)
	require.NoError(t, err)
	groupID := msgs[0].Descriptor.GroupID(h)

	t.Run("a bad proof opens nothing", func(t *testing.T) {
		r := newTestReassembler(t, ReassemblerConfig{})
		bad := *msgs[0]
		bad.Data = append([]byte{}, msgs[0].Data...)
		bad.Data[0] ^= 0xff
		require.ErrorIs(t, r.Admit(h, &bad), ErrRootMismatch)
		require.Equal(t, 0, r.Groups())
	})
	t.Run("an unauthenticated descriptor opens nothing", func(t *testing.T) {
		r := newTestReassembler(t, ReassemblerConfig{Auth: &countingAuth{fail: errors.New("nope")}})
		require.ErrorIs(t, r.Admit(h, msgs[0]), ErrUnauthenticatedDescriptor)
		require.Equal(t, 0, r.Groups())
		require.Equal(t, false, r.Has(groupID))
	})
	t.Run("the group cap holds", func(t *testing.T) {
		other, err := BuildCodedSegmentMessages(msgOfLen(3*64), 64, 3, h)
		require.NoError(t, err)
		r := newTestReassembler(t, ReassemblerConfig{MaxGroups: 1})
		require.NoError(t, r.Admit(h, msgs[0]))
		require.ErrorIs(t, r.Admit(h, other[0]), ErrTooManyGroups)
	})
	t.Run("every segment admitted, none buffered, nothing delivered", func(t *testing.T) {
		auth := &countingAuth{}
		r := newTestReassembler(t, ReassemblerConfig{Auth: auth})
		for _, m := range msgs {
			require.NoError(t, r.Admit(h, m))
		}
		require.Equal(t, 1, auth.calls)
		require.Equal(t, true, r.Has(groupID))
		require.Equal(t, false, r.Complete(groupID))
		require.Equal(t, 0, r.Bytes())
		for i, m := range msgs {
			out, err := r.Add(h, m)
			require.NoError(t, err)
			require.Equal(t, true, out == nil, "Add delivered at segment %d", i)
		}
		require.Equal(t, 0, r.Bytes())
		require.Equal(t, 1, auth.calls)
	})
	t.Run("a group Add opened buffers nothing more through Admit", func(t *testing.T) {
		r := newTestReassembler(t, ReassemblerConfig{})
		_, err := r.Add(h, msgs[0])
		require.NoError(t, err)
		before := r.Bytes()
		require.NoError(t, r.Admit(h, msgs[1]))
		require.Equal(t, before, r.Bytes())
	})
}
