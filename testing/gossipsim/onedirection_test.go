package gossipsim

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	simlibp2p "github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// TestOneDirectionHidesBothEnds reproduces the shape of the partitioned runs' one K1 failure (2a's K=8
// run): two connected nodes, each missing the other from ListPeers on every topic both share.
// ListPeers lists the peers a node has a writer to (p.peers) that have announced the topic
// (p.topics). If node A never gets a writer to B, A does not list B, though it records B's
// subscriptions from B's stream; and B never receives A's hello with A's subscriptions, so B does
// not list A. One direction is enough for both misses. Two ways lead there, one subtest each, in one
// bubble, with a control:
//   - A's first pubsub stream to B fails to open: the newPeerError case deletes B from A's peers,
//     and nothing retries while the connection stays up;
//   - A's Identify of B fails (B's reply stalls past Identify's timeout): pubsub adds a peer only on
//     a completed identification or a protocols update, so A never opens a stream to B.
func TestOneDirectionHidesBothEnds(t *testing.T) {
	topics := []string{"/simpar/onedir/a", "/simpar/onedir/b", "/simpar/onedir/c"}
	for _, tc := range []struct {
		name string
		// failFirstOpen makes A's first pubsub NewStream to B fail.
		failFirstOpen bool
		// stallIdentify replaces B's Identify handler with one that answers nothing for twice
		// Identify's timeout, so A's identification of B fails; B's of A succeeds.
		stallIdentify bool
	}{
		{name: "control"},
		{name: "first open fails", failFirstOpen: true},
		{name: "identify stalls", stallIdentify: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hosts, pss, opens, stop := oneEdge(t, tc.failFirstOpen, tc.stallIdentify)
				defer stop()
				a, b := hosts[0], hosts[1]
				var subs []*pubsub.Subscription
				for _, ps := range pss {
					for _, name := range topics {
						tp, err := ps.Join(name)
						require.NoError(t, err)
						s, err := tp.Subscribe()
						require.NoError(t, err)
						subs = append(subs, s)
					}
				}
				defer func() {
					for _, s := range subs {
						s.Cancel()
					}
				}()
				// Well past Identify's timeout and the mesh's formation: nothing retries after it.
				time.Sleep(2*identify.DefaultTimeout + MeshFormation)
				synctest.Wait()

				require.Equal(t, network.Connected, a.Network().Connectedness(b.ID()), "A to B")
				require.Equal(t, network.Connected, b.Network().Connectedness(a.ID()), "B to A")
				aKnowsB := supportsPubsub(t, a, b.ID())
				bKnowsA := supportsPubsub(t, b, a.ID())
				aAll := slices.Contains(pss[0].ListPeers(""), b.ID())
				bAll := slices.Contains(pss[1].ListPeers(""), a.ID())
				t.Logf("A's pubsub opens to B %d; A knows B's pubsub protocols %v, B knows A's %v; A's writers include B %v, B's include A %v",
					opens.Load(), aKnowsB, bKnowsA, aAll, bAll)
				for _, name := range topics {
					aListsB := slices.Contains(pss[0].ListPeers(name), b.ID())
					bListsA := slices.Contains(pss[1].ListPeers(name), a.ID())
					wantListed := !tc.failFirstOpen && !tc.stallIdentify
					require.Equal(t, wantListed, aListsB, fmt.Sprintf("topic %s: A lists B", name))
					require.Equal(t, wantListed, bListsA, fmt.Sprintf("topic %s: B lists A", name))
				}
				// B always has a writer to A and knows A's protocols: the failure is one-sided.
				require.Equal(t, true, bKnowsA, "B knows A's pubsub protocols")
				require.Equal(t, true, bAll, "B has a writer to A")
				switch {
				case tc.failFirstOpen:
					// Identify succeeded, one open was tried and failed, and none followed it.
					require.Equal(t, true, aKnowsB, "A knows B's pubsub protocols")
					require.Equal(t, int64(1), opens.Load(), "A's pubsub opens to B")
					require.Equal(t, false, aAll, "A has a writer to B")
				case tc.stallIdentify:
					// No identification, so no open was even tried.
					require.Equal(t, false, aKnowsB, "A knows B's pubsub protocols")
					require.Equal(t, int64(0), opens.Load(), "A's pubsub opens to B")
					require.Equal(t, false, aAll, "A has a writer to B")
				default:
					require.Equal(t, true, aKnowsB, "A knows B's pubsub protocols")
					require.Equal(t, int64(1), opens.Load(), "A's pubsub opens to B")
					require.Equal(t, true, aAll, "A has a writer to B")
				}
			})
		})
	}
}

// oneEdge brings up nodes A (0) and B (1) on simnet, with gossipsub on each and one connection
// dialled by A, as New does for one edge. A's pubsub sees its host through openCounter, which
// counts (and, with failFirst, fails the first of) its stream opens to B.
func oneEdge(t *testing.T, failFirst, stallIdentify bool) ([]host.Host, []*pubsub.PubSub, *atomic.Int64, func()) {
	t.Helper()
	links := stampBurstWindow(UniformLinks(2, 50_000_000), false)
	sim, meta, err := simlibp2p.SimpleLibp2pNetwork(links, simnet.StaticLatency(DefaultLatency),
		simlibp2p.NetworkSettings{UseBlankHost: true})
	require.NoError(t, err)
	sim.Start()
	Settle(false)
	a, b := meta.Nodes[0], meta.Nodes[1]
	if stallIdentify {
		b.SetStreamHandler(identify.ID, func(s network.Stream) {
			time.Sleep(2 * identify.DefaultTimeout)
			_ = s.Reset()
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	opts := append([]pubsub.Option{pubsub.WithMessageSigning(false), pubsub.WithStrictSignatureVerification(false)},
		ProductionPubsubOptsWith(NewOverrides())...)
	oc := &openCounter{Host: a, to: b.ID(), failFirst: failFirst}
	psA, err := pubsub.NewGossipSub(ctx, oc, opts...)
	require.NoError(t, err)
	psB, err := pubsub.NewGossipSub(ctx, b, opts...)
	require.NoError(t, err)
	require.NoError(t, a.Connect(context.Background(), peer.AddrInfo{ID: b.ID(), Addrs: b.Addrs()}))
	Settle(false)
	stop := func() {
		cancel()
		_ = a.Close()
		_ = b.Close()
		sim.Close()
		Settle(false)
	}
	return meta.Nodes, []*pubsub.PubSub{psA, psB}, &oc.opens, stop
}

// openCounter is A's host as A's pubsub sees it: every other call goes to the host.
type openCounter struct {
	host.Host
	to        peer.ID
	failFirst bool
	opens     atomic.Int64
}

func (h *openCounter) NewStream(ctx context.Context, p peer.ID, pids ...protocol.ID) (network.Stream, error) {
	if p == h.to {
		if n := h.opens.Add(1); n == 1 && h.failFirst {
			return nil, errors.New("injected: the first pubsub stream open to this peer fails")
		}
	}
	return h.Host.NewStream(ctx, p, pids...)
}

// supportsPubsub says whether h's peerstore lists one of gossipsub's protocols for p, which
// Identify fills in.
func supportsPubsub(t *testing.T, h host.Host, p peer.ID) bool {
	t.Helper()
	protos, err := h.Peerstore().SupportsProtocols(p, pubsub.GossipSubDefaultProtocols...)
	require.NoError(t, err)
	return len(protos) > 0
}
