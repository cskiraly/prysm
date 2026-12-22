package gossipsim

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/marcopolo/simnet"
)

func simparEnv(name string, def int) int {
	v, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		return def
	}
	return v
}

// TestPartitionedGossip runs gossipsub over a network split into partitions,
// and reports deliveries, latencies, wall time and the exchange's counters on one line, so that runs
// with different numbers of partitions can be compared. It runs only with SIMPAR_N set.
//
//	SIMPAR_N        nodes
//	SIMPAR_K        partitions; 0 (default) is one bubble with no exchange, the reference
//	SIMPAR_D        degree of the random regular topology (default 8)
//	SIMPAR_SEED     seed of the topology, the geo latencies, the identities and the publishers (1)
//	SIMPAR_MSGS     messages, one every SIMPAR_GAP_MS (200) from 10 s, each from a node drawn by seed (20)
//	SIMPAR_SIZE     bytes a message (4096)
//	SIMPAR_MBPS     every node's uplink and downlink (50)
//	SIMPAR_WINDOW_US the exchange's window (6000); must be below every latency between partitions
//
// Node i is in partition i % K. Each partition builds, dials from and publishes from its own nodes
// only; every receipt is recorded with its virtual time.
func TestPartitionedGossip(t *testing.T) {
	n := simparEnv("SIMPAR_N", 0)
	if n == 0 {
		t.Skip("SIMPAR_N not set")
	}
	parts := simparEnv("SIMPAR_K", 0)
	d := simparEnv("SIMPAR_D", 8)
	seed := uint64(simparEnv("SIMPAR_SEED", 1)) // lint:ignore uintcast -- a seed.
	msgs := simparEnv("SIMPAR_MSGS", 20)
	gap := time.Duration(simparEnv("SIMPAR_GAP_MS", 200)) * time.Millisecond
	size := simparEnv("SIMPAR_SIZE", 4096)
	mbps := simparEnv("SIMPAR_MBPS", 50)
	window := time.Duration(simparEnv("SIMPAR_WINDOW_US", 6000)) * time.Microsecond
	// An eth2 topic with a fork digest: Prysm's message ID reads it, and for a topic without one it
	// gives every message the same ID.
	topic := fmt.Sprintf("/eth2/%x/simpar/ssz_snappy", params.ForkDigest(params.BeaconConfig().FuluForkEpoch))
	const pub0 = 10 * time.Second
	end := pub0 + time.Duration(msgs)*gap + 5*time.Second

	edges, err := RandomRegular(n, d, seed)
	require.NoError(t, err)
	lat, summary, pair := GeoLatencyPair(t, seed, n)
	links := UniformLinks(n, mbps*1_000_000)[0].LinkSettings
	partOf := func(i int) int {
		if parts == 0 {
			return 0
		}
		return i % parts
	}
	if parts > 0 {
		minCross := time.Hour
		for i := range n {
			for j := range n {
				if partOf(i) != partOf(j) {
					minCross = min(minCross, pair(i, j))
				}
			}
		}
		require.Equal(t, true, window < minCross, fmt.Sprintf("window %v not below the smallest latency between partitions, %v", window, minCross))
		t.Logf("smallest latency between partitions %v, window %v", minCross, window)
	}
	publisher := make([]int, msgs)
	for m := range publisher {
		publisher[m] = int(GeoMix(seed^0x9b1_5e7^uint64(m)) % uint64(n)) // lint:ignore uintcast -- bounded by n.
	}
	// recv[m*n+i] is node i's receipt of message m, virtual ns since the bubbles' start; 0 is none.
	recv := make([]atomic.Int64, msgs*n)
	var dups, strays atomic.Int64
	var dialFail atomic.Int64
	var dialLast atomic.Int64

	var x *simnet.Exchange
	if parts > 0 {
		x = simnet.NewExchange(parts, window, func(a net.Addr) int {
			i := NodeIndex(a)
			if i < 0 || i >= n {
				return -1
			}
			return partOf(i)
		})
	}
	body := func(t *testing.T, p int) {
		start := time.Now()
		nw := &simnet.Simnet{LatencyFunc: lat}
		if x != nil {
			nw.Exchange, nw.Part = x, p
		}
		nw.Start()
		ctx, cancel := context.WithCancel(context.Background())
		var mine []int
		for i := range n {
			if partOf(i) == p {
				mine = append(mine, i)
			}
		}
		opts := append([]pubsub.Option{pubsub.WithMessageSigning(false), pubsub.WithStrictSignatureVerification(false)}, ProductionPubsubOpts()...)
		hosts := map[int]host.Host{}
		topics := map[int]*pubsub.Topic{}
		pss := map[int]*pubsub.PubSub{}
		var wg sync.WaitGroup
		for _, i := range mine {
			h, err := NewSimHost(seed, i, nw, links)
			require.NoError(t, err)
			hosts[i] = h
		}
		// identify's Start takes its snapshot of the host's protocols at once, but subscribes to later
		// changes from a goroutine of its own. A protocol registered before that goroutine runs is
		// never advertised (go-libp2p v0.48.0, identify/id.go), and peers then never open pubsub
		// streams to this host. So let every host's identify settle before gossipsub registers.
		synctest.Wait()
		for _, i := range mine {
			ps, err := pubsub.NewGossipSub(ctx, hosts[i], opts...)
			require.NoError(t, err)
			pss[i] = ps
		}
		// Each edge is dialled from its lower end, all at once.
		var dials sync.WaitGroup
		for _, e := range edges {
			if partOf(e.A) != p {
				continue
			}
			dial := func() {
				if err := hosts[e.A].Connect(ctx, HostInfo(seed, e.B)); err != nil {
					dialFail.Add(1)
					return
				}
				at := int64(time.Since(start))
				for {
					old := dialLast.Load()
					if at <= old || dialLast.CompareAndSwap(old, at) {
						break
					}
				}
			}
			if os.Getenv("SIMPAR_SEQ") != "" {
				dial()
				continue
			}
			dials.Add(1)
			go func() {
				defer dials.Done()
				dial()
			}()
		}
		dials.Wait()
		// Subscribed once connected, as JoinAndSubscribe does.
		for _, i := range mine {
			tp, err := pss[i].Join(topic)
			require.NoError(t, err)
			sub, err := tp.Subscribe(pubsub.WithBufferSize(SubscriptionBuffer))
			require.NoError(t, err)
			topics[i] = tp
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					msg, err := sub.Next(ctx)
					if err != nil {
						return
					}
					if len(msg.Data) < 8 {
						strays.Add(1)
						continue
					}
					m := int(binary.LittleEndian.Uint64(msg.Data)) // lint:ignore uintcast -- our own index.
					if m < 0 || m >= msgs {
						strays.Add(1)
						continue
					}
					if !recv[m*n+i].CompareAndSwap(0, int64(time.Since(start))) {
						dups.Add(1)
					}
				}
			}()
		}
		if os.Getenv("SIMPAR_DEBUG") != "" {
			time.Sleep(time.Until(start.Add(pub0 - time.Second)))
			for _, i := range mine {
				t.Logf("node %d at %v: %d conns, %d topic peers", i, time.Since(start), len(hosts[i].Network().Conns()), len(topics[i].ListPeers()))
			}
		}
		for m := range msgs {
			if partOf(publisher[m]) != p {
				continue
			}
			time.Sleep(time.Until(start.Add(pub0 + time.Duration(m)*gap)))
			data := make([]byte, size)
			for k := range data {
				data[k] = byte(GeoMix(seed ^ uint64(m)<<32 ^ uint64(k))) // lint:ignore uintcast -- test bytes.
			}
			binary.LittleEndian.PutUint64(data, uint64(m)) // lint:ignore uintcast -- a message index.
			require.NoError(t, topics[publisher[m]].Publish(ctx, data))
		}
		time.Sleep(time.Until(start.Add(end)))
		cancel()
		for _, h := range hosts {
			_ = h.Close()
		}
		nw.Close()
		wg.Wait()
		synctest.Wait()
	}

	wall := time.Now()
	if parts == 0 {
		synctest.Test(t, func(t *testing.T) { body(t, 0) })
	} else {
		var pw sync.WaitGroup
		for p := range parts {
			pw.Add(1)
			go func() {
				defer pw.Done()
				synctest.Test(t, func(t *testing.T) { body(t, p) })
			}()
		}
		pw.Wait()
	}
	took := time.Since(wall)

	var lats []time.Duration
	missing := 0
	var lastNode []time.Duration
	for m := range msgs {
		sent := pub0 + time.Duration(m)*gap
		var last time.Duration
		for i := range n {
			at := recv[m*n+i].Load()
			if at == 0 {
				missing++
				continue
			}
			if i != publisher[m] {
				l := time.Duration(at) - sent
				lats = append(lats, l)
				last = max(last, l)
			}
		}
		lastNode = append(lastNode, last)
		if os.Getenv("SIMPAR_DEBUG") != "" {
			got := 0
			for i := range n {
				if recv[m*n+i].Load() != 0 {
					got++
				}
			}
			t.Logf("message %d from node %d: %d of %d, last %v", m, publisher[m], got, n, last)
		}
	}
	slices.Sort(lats)
	slices.Sort(lastNode)
	q := func(s []time.Duration, f float64) time.Duration {
		if len(s) == 0 {
			return 0
		}
		return s[int(f*float64(len(s)-1))]
	}
	var st simnet.ExchangeStats
	if x != nil {
		st = x.Stats()
	}
	t.Logf("latency model: %s", summary)
	t.Logf("simpar n=%d k=%d d=%d seed=%d msgs=%d size=%d mbps=%d window=%v gomaxprocs=%d: delivered %d of %d, missing %d, dups %d, strays %d, dial failures %d, dials done by %v; "+
		"latency p50 %v p90 %v p99 %v max %v; last node p50 %v max %v; wall %v; windows %d crossed %d dropped %d early %d late %d waited %v",
		n, parts, d, seed, msgs, size, mbps, window, runtime.GOMAXPROCS(0), msgs*n-missing, msgs*n, missing, dups.Load(), strays.Load(), dialFail.Load(), time.Duration(dialLast.Load()),
		q(lats, 0.5), q(lats, 0.9), q(lats, 0.99), q(lats, 1), q(lastNode, 0.5), q(lastNode, 1), took.Round(time.Millisecond),
		st.Windows, st.Crossed, st.Dropped, st.Early, st.Late, st.Waited)
	require.Equal(t, 0, missing, "messages not delivered")
	require.Equal(t, int64(0), dialFail.Load(), "dial failures")
	require.Equal(t, true, time.Duration(dialLast.Load()) < pub0, "dials still running at the first publication")
	require.Equal(t, int64(0), st.Early, "packets between partitions due within one window")
	require.Equal(t, int64(0), st.Late, "packets delivered after their time")
}

// TestPartitionedBuild: Partitioned.Build, JoinAndSubscribe and AwaitMeshOn on a partitioned
// network. Every partition stops waiting for the mesh at the same instant, a message from node 0
// reaches every node, and no packet crosses within a window or arrives late.
func TestPartitionedBuild(t *testing.T) {
	const n, parts = 24, 3
	const seed = 7
	edges, err := RandomRegular(n, 10, seed)
	require.NoError(t, err)
	lat, _, _ := GeoLatencyPair(t, seed, n)
	tracers := make([]*RecordingTracer, n)
	for i := range tracers {
		tracers[i] = NewRecordingTracer()
	}
	topic := fmt.Sprintf("/eth2/%x/simpar/ssz_snappy", params.ForkDigest(params.BeaconConfig().FuluForkEpoch))
	pn := NewPartitioned(n, parts, 6*time.Millisecond, seed)
	var got [n]atomic.Int64
	var settledAt [parts]time.Duration
	var pw sync.WaitGroup
	for p := range parts {
		pw.Add(1)
		go func() {
			defer pw.Done()
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				nw, stop := pn.Build(t, p, NetworkConfig{Links: UniformLinks(n, 50_000_000), Edges: edges, Latency: lat,
					PerNodeOpts: func(i int) []pubsub.Option { return []pubsub.Option{pubsub.WithRawTracer(tracers[i])} }})
				defer stop()
				topics, subs, cancel := JoinAndSubscribe(t, nw, topic, false)
				defer cancel()
				AwaitMeshOn(t, nw, tracers, false, MeshParams(-1, -1))
				settledAt[p] = time.Since(start)
				ctx, done := context.WithTimeout(context.Background(), 3*time.Second)
				defer done()
				var wg sync.WaitGroup
				for i, s := range subs {
					if !nw.Owns(i) {
						continue
					}
					wg.Add(1)
					go func() {
						defer wg.Done()
						if _, err := s.Next(ctx); err == nil {
							got[i].Store(int64(time.Since(start)))
						}
					}()
				}
				if nw.Owns(0) {
					require.NoError(t, topics[0].Publish(ctx, []byte("partitioned build")))
				}
				wg.Wait()
			})
		}()
	}
	pw.Wait()
	for p := range parts {
		if settledAt[p] != settledAt[0] || settledAt[p] < DialsBy+MeshFormation {
			t.Fatalf("partitions settled at %v", settledAt)
		}
	}
	for i := range got {
		if got[i].Load() == 0 {
			t.Fatalf("node %d did not receive the message", i)
		}
	}
	st := pn.Stats()
	require.Equal(t, int64(0), st.Early+st.Late)
	t.Logf("%d nodes in %d partitions: mesh settled at %v in each, the message at every node; %d windows, %d crossed", n, parts, settledAt[0], st.Windows, st.Crossed)
}
