package pubsub

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/host"
)

// TestGroupHeaders is WithGroupHeaders' known answer on a line A - B - C, with a header "H1" on
// topic "h" and its chunk "C1" on topic "c", ids the data, and a lone header "H2".
//   - Link: A sends H1 to B only ahead of C1, and B to C ahead of its forward of C1; H2, with no
//     chunk, reaches no one; nothing is sent twice.
//   - Mesh: H1 and H2 reach B and C as gossipsub forwards them; no header goes ahead of a chunk,
//     since every chunk peer already holds it.
//
// Every node receives every message it should, and B and C receive H1 before C1 in both modes.
func TestGroupHeaders(t *testing.T) {
	type result struct {
		stats [3]*GroupHeaderStats
		got   [3]map[string]bool
		order [3][]string // the messages each node received, in the order of its RPCs
	}
	run := func(t *testing.T, mode GroupHeaderMode) result {
		var r result
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hosts := getDefaultHosts(t, 3)
			idFn := func(m *pb.Message) string { return string(m.GetData()) }
			headerOf := func(mid string) (string, bool) {
				if strings.HasPrefix(mid, "C") {
					return "H" + mid[1:], true
				}
				return "", false
			}
			var mu sync.Mutex
			psubs := getGossipsubsOptFn(ctx, hosts, func(i int, h host.Host) []Option {
				r.stats[i] = new(GroupHeaderStats)
				recv := &mockRawTracer{onRecvRPC: func(rpc *RPC) {
					mu.Lock()
					defer mu.Unlock()
					for _, m := range rpc.Publish {
						r.order[i] = append(r.order[i], string(m.GetData()))
					}
				}}
				return []Option{WithMessageIdFn(idFn), WithRawTracer(recv),
					WithGroupHeaders(mode, func(topic string) bool { return topic == "h" }, headerOf, r.stats[i])}
			})
			var subs [3][2]*Subscription
			for i, ps := range psubs {
				for j, topic := range []string{"h", "c"} {
					s, err := ps.Subscribe(topic)
					if err != nil {
						t.Fatal(err)
					}
					subs[i][j] = s
				}
			}
			connect(t, hosts[0], hosts[1])
			connect(t, hosts[1], hosts[2])
			time.Sleep(2 * time.Second)

			for _, m := range []struct{ topic, data string }{{"h", "H1"}, {"c", "C1"}, {"h", "H2"}} {
				if err := psubs[0].Publish(m.topic, []byte(m.data)); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(3 * time.Second) // past heartbeats: no gossip brings what was not sent

			for i := range psubs {
				r.got[i] = make(map[string]bool)
				for j := range 2 {
					for {
						rctx, rcancel := context.WithTimeout(ctx, 10*time.Millisecond)
						msg, err := subs[i][j].Next(rctx)
						rcancel()
						if err != nil {
							break
						}
						r.got[i][string(msg.GetData())] = true
					}
				}
			}
		})
		return r
	}
	want := func(t *testing.T, r result, node int, data string, wantGot bool) {
		t.Helper()
		if r.got[node][data] != wantGot {
			t.Errorf("node %d holds %s: %v, want %v", node, data, r.got[node][data], wantGot)
		}
	}
	first := func(t *testing.T, r result, node int) {
		t.Helper()
		if i, j := slices.Index(r.order[node], "H1"), slices.Index(r.order[node], "C1"); i < 0 || j < 0 || i > j {
			t.Errorf("node %d received %v: want H1 before C1", node, r.order[node])
		}
	}
	stats := func(t *testing.T, r result, node int, fwd, ahead, missing int64) {
		t.Helper()
		s := r.stats[node]
		if s.Forwarded.Load() != fwd || s.AheadOfChunk.Load() != ahead || s.Missing.Load() != missing {
			t.Errorf("node %d: forwarded %d, ahead of a chunk %d, missing %d; want %d, %d, %d", node,
				s.Forwarded.Load(), s.AheadOfChunk.Load(), s.Missing.Load(), fwd, ahead, missing)
		}
		t.Logf("node %d: chunks held for their header %d, headers left out as known %d", node, s.Held.Load(), s.Known.Load())
	}

	t.Run("link", func(t *testing.T) {
		r := run(t, GroupHeaderLink)
		for node := 1; node < 3; node++ {
			want(t, r, node, "H1", true)
			want(t, r, node, "C1", true)
			want(t, r, node, "H2", false)
			first(t, r, node)
		}
		stats(t, r, 0, 0, 1, 0)
		stats(t, r, 1, 0, 1, 0)
		stats(t, r, 2, 0, 0, 0)
	})
	t.Run("mesh", func(t *testing.T) {
		r := run(t, GroupHeaderMesh)
		for node := 1; node < 3; node++ {
			for _, data := range []string{"H1", "C1", "H2"} {
				want(t, r, node, data, true)
			}
			first(t, r, node)
		}
		stats(t, r, 0, 2, 0, 0)
		stats(t, r, 1, 2, 0, 0)
		stats(t, r, 2, 0, 0, 0)
	})
}
