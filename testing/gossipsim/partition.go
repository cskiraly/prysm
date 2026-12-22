package gossipsim

// Partitioned networks. A partitioned run splits the nodes among several Simnets,
// each in its own synctest bubble and joined by a simnet.Exchange (third_party/simnet/partition.go),
// so one cell runs on several cores. Each partition builds only its own hosts, and a host must be
// dialable from every partition before any of them exists, so identities are derived from the seed
// and the node index rather than drawn at random.

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OffchainLabs/prysm/v7/testing/require"
	pubsub "github.com/libp2p/go-libp2p-pubsub"

	"github.com/libp2p/go-libp2p/config"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	blankhost "github.com/libp2p/go-libp2p/p2p/host/blank"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	"github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoremem"
	"github.com/libp2p/go-libp2p/p2p/net/connmgr"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	"github.com/marcopolo/simnet"
	"github.com/multiformats/go-multiaddr"
)

// HostKey is node idx's identity under seed: the same in every partition and in every run.
func HostKey(seed uint64, idx int) crypto.PrivKey {
	var in [16]byte
	binary.LittleEndian.PutUint64(in[:8], seed)
	binary.LittleEndian.PutUint64(in[8:], uint64(idx)) // lint:ignore uintcast -- a node index.
	s := sha256.Sum256(in[:])
	k, err := crypto.UnmarshalEd25519PrivateKey(ed25519.NewKeyFromSeed(s[:]))
	if err != nil {
		panic(err) // lint:nopanic -- A 64-byte ed25519 key always unmarshals.
	}
	return k
}

// HostAddr is node idx's listen address, the one simlibp2p's networks use.
func HostAddr(idx int) multiaddr.Multiaddr {
	return multiaddr.StringCast(fmt.Sprintf("/ip4/%s/udp/8000/quic-v1", simnet.IntToPublicIPv4(idx)))
}

// HostInfo is how any partition dials node idx.
func HostInfo(seed uint64, idx int) peer.AddrInfo {
	id, err := peer.IDFromPrivateKey(HostKey(seed, idx))
	if err != nil {
		panic(err) // lint:nopanic -- An ed25519 key always gives a peer ID.
	}
	return peer.AddrInfo{ID: id, Addrs: []multiaddr.Multiaddr{HostAddr(idx)}}
}

// NodeIndex recovers a node's index from its simnet address (IntToPublicIPv4: the low three octets
// carry index+1), or -1.
func NodeIndex(a net.Addr) int {
	var ip net.IP
	switch v := a.(type) {
	case *net.UDPAddr:
		ip = v.IP.To4()
	default:
		h, _, err := net.SplitHostPort(a.String())
		if err != nil {
			return -1
		}
		ip = net.ParseIP(h).To4()
	}
	if ip == nil {
		return -1
	}
	return (int(ip[1])<<16 | int(ip[2])<<8 | int(ip[3])) - 1
}

// simHost is simlibp2p's blank host with its parts, so that Close closes them all.
type simHost struct {
	*blankhost.BlankHost
	ps      interface{ Close() error }
	quicCM  *quicreuse.ConnManager
	id      identify.IDService
	connMgr *connmgr.BasicConnMgr
}

func (h *simHost) Close() error {
	_ = h.BlankHost.Close()
	_ = h.ps.Close()
	_ = h.quicCM.Close()
	_ = h.id.Close()
	_ = h.connMgr.Close()
	return nil
}

// NewSimHost builds node idx's host on nw, as simlibp2p's blank host (UseBlankHost) does, with the
// identity HostKey(seed, idx). Call it inside nw's bubble.
func NewSimHost(seed uint64, idx int, nw *simnet.Simnet, links simnet.NodeBiDiLinkSettings) (host.Host, error) {
	priv := HostKey(seed, idx)
	id, err := peer.IDFromPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	ps, err := pstoremem.NewPeerstore()
	if err != nil {
		return nil, err
	}
	if err := ps.AddPrivKey(id, priv); err != nil {
		return nil, err
	}
	eb := eventbus.NewBus()
	sw, err := swarm.NewSwarm(id, ps, eb)
	if err != nil {
		return nil, err
	}
	resetKey, err := config.PrivKeyToStatelessResetKey(priv)
	if err != nil {
		return nil, err
	}
	tokenKey, err := config.PrivKeyToTokenGeneratorKey(priv)
	if err != nil {
		return nil, err
	}
	src := &simlibp2pSourceIP{ip: simnet.IntToPublicIPv4(idx)}
	quicCM, err := quicreuse.NewConnManager(resetKey, tokenKey,
		quicreuse.OverrideSourceIPSelector(func() (quicreuse.SourceIPSelector, error) { return src, nil }),
		quicreuse.OverrideListenUDP(func(_ string, address *net.UDPAddr) (net.PacketConn, error) {
			return nw.NewEndpoint(address, links), nil
		}))
	if err != nil {
		return nil, err
	}
	tr, err := libp2pquic.NewTransport(priv, quicCM, nil, nil, &network.NullResourceManager{})
	if err != nil {
		return nil, err
	}
	if err := sw.AddTransport(tr); err != nil {
		return nil, err
	}
	if err := sw.Listen(HostAddr(idx)); err != nil {
		return nil, err
	}
	cm, err := connmgr.NewConnManager(100, 200, connmgr.WithGracePeriod(10e9))
	if err != nil {
		return nil, err
	}
	bh := blankhost.NewBlankHost(sw, blankhost.WithEventBus(eb), blankhost.WithConnectionManager(cm))
	ids, err := identify.NewIDService(bh)
	if err != nil {
		return nil, err
	}
	ids.Start()
	return &simHost{BlankHost: bh, ps: ps, quicCM: quicCM, id: ids, connMgr: cm}, nil
}

// simlibp2pSourceIP answers quic-go's source address question with the node's own address.
type simlibp2pSourceIP struct{ ip net.IP }

func (s *simlibp2pSourceIP) PreferredSourceIPForDestination(*net.UDPAddr) (net.IP, error) {
	return s.ip, nil
}

// Partitioned is a network split into partitions, node i in partition i % parts, each built and
// run in its own synctest bubble and joined by a simnet.Exchange. Make it outside the bubbles;
// then each partition calls Build at its bubble's start. Every partition's view (the Network that
// Build returns) shares Hosts and Pubsubs, which hold every node once all have built.
type Partitioned struct {
	n, parts int
	seed     uint64
	x        *simnet.Exchange
	mine     [][]int
	hosts    []host.Host
	pubsubs  []*pubsub.PubSub
	sims     []*simnet.Simnet

	mu      sync.Mutex
	settled int
	sizes   []int
}

// PartView is one partition's side of a Partitioned network.
type PartView struct {
	pn   *Partitioned
	part int
}

func (v *PartView) owns(i int) bool { return i%v.pn.parts == v.part }

// Index is the partition's number.
func (v *PartView) Index() int { return v.part }

// DialsBy is the virtual time, from the bubbles' start, by which every partition has dialled its
// edges. Every partition goes on from that instant, so the steps after it happen at the same
// instants in all of them.
const DialsBy = 10 * time.Second

// NewPartitioned makes a network of n nodes in parts partitions advancing in windows of w, which
// must be below every one-way latency between two nodes of different partitions. seed gives the
// nodes' identities (HostKey).
func NewPartitioned(n, parts int, w time.Duration, seed uint64) *Partitioned {
	pn := &Partitioned{n: n, parts: parts, seed: seed, mine: make([][]int, parts),
		hosts: make([]host.Host, n), pubsubs: make([]*pubsub.PubSub, n), sims: make([]*simnet.Simnet, parts)}
	for i := range n {
		pn.mine[i%parts] = append(pn.mine[i%parts], i)
	}
	pn.x = simnet.NewExchange(parts, w, func(a net.Addr) int {
		i := NodeIndex(a)
		if i < 0 || i >= n {
			return -1
		}
		return i % parts
	})
	return pn
}

// Parts is the number of partitions.
func (pn *Partitioned) Parts() int { return pn.parts }

// Stats is the exchange's counters.
func (pn *Partitioned) Stats() simnet.ExchangeStats { return pn.x.Stats() }

// Build brings up part's nodes as New brings up a whole network: their hosts (with identities
// from the seed, so that any partition can dial any node), gossipsub on each, and a dial of every
// edge whose lower end is the partition's, all at once rather than one after another. It returns
// once every partition has built and dialled, at DialsBy. Call it in part's bubble at its start;
// defer the returned stop in the bubble.
func (pn *Partitioned) Build(t *testing.T, part int, cfg NetworkConfig) (*Network, func()) {
	t.Helper()
	start := time.Now()
	links := make([]simnet.NodeBiDiLinkSettings, 0, pn.n)
	for _, l := range cfg.Links {
		for range l.Count {
			links = append(links, l.LinkSettings)
		}
	}
	require.Equal(t, pn.n, len(links), "links for every node")
	require.Equal(t, false, cfg.WallClock, "a partitioned network runs on virtual time")
	latency := cfg.Latency
	if latency == nil {
		latency = simnet.StaticLatency(DefaultLatency)
	}
	sim := &simnet.Simnet{LatencyFunc: latency, Exchange: pn.x, Part: part}
	if tap := cfg.LinkTap; tap != nil {
		sim.LinkTap = func(a net.Addr, up bool, bytes int) { tap(NodeIndex(a), up, bytes) }
	}
	sim.Start()
	pn.sims[part] = sim // read by other partitions' Global steps, after the meeting below
	for _, i := range pn.mine[part] {
		h, err := NewSimHost(pn.seed, i, sim, links[i])
		require.NoError(t, err)
		pn.hosts[i] = h
		if cfg.OnHost != nil {
			cfg.OnHost(i, h)
		}
	}
	require.Equal(t, len(pn.mine[part]), len(sim.LinkStats()), "one endpoint a host")
	// identify's loops subscribe to protocol changes before gossipsub registers its own (memory
	// identify-loop-subscribes-late), as New's Settle after Start does.
	Settle(false)

	ctx, cancel := context.WithCancel(context.Background())
	opts := []pubsub.Option{
		pubsub.WithMessageSigning(false),
		pubsub.WithStrictSignatureVerification(false),
	}
	if !cfg.LibraryDefaults {
		overrides := cfg.Overrides
		if overrides == (Overrides{}) {
			overrides = NewOverrides()
		}
		opts = append(opts, ProductionPubsubOptsWith(overrides)...)
	}
	opts = append(opts, cfg.PubsubOpts...)
	for _, i := range pn.mine[part] {
		nodeOpts := opts
		if cfg.PerNodeOpts != nil {
			nodeOpts = append(append([]pubsub.Option{}, opts...), cfg.PerNodeOpts(i)...)
		}
		ps, err := pubsub.NewGossipSub(ctx, pubsubHost(cfg, i, pn.hosts[i]), nodeOpts...)
		require.NoError(t, err)
		pn.pubsubs[i] = ps
	}

	var dials sync.WaitGroup
	var failed atomic.Int64
	for _, e := range cfg.Edges {
		if e.A%pn.parts != part {
			continue
		}
		dials.Add(1)
		go func() {
			defer dials.Done()
			if err := pn.hosts[e.A].Connect(ctx, HostInfo(pn.seed, e.B)); err != nil {
				failed.Add(1)
			}
		}()
	}
	dials.Wait()
	require.Equal(t, int64(0), failed.Load(), "dial failures")
	require.Equal(t, true, time.Since(start) < DialsBy, fmt.Sprintf("dials took %v, past %v", time.Since(start), DialsBy))
	time.Sleep(time.Until(start.Add(DialsBy)))
	Settle(false)

	view := &Network{Hosts: pn.hosts, Pubsubs: pn.pubsubs, Sim: pn, Part: &PartView{pn: pn, part: part}}
	view.Global(func() {}) // from here on every partition's hosts and pubsubs exist
	stop := func() {
		cancel()
		for _, i := range pn.mine[part] {
			_ = pn.hosts[i].Close()
		}
		sim.Close()
		Settle(false)
	}
	return view, stop
}

// LinkStats is every node's link counters, in node order.
func (pn *Partitioned) LinkStats() []simnet.LinkStats {
	out := make([]simnet.LinkStats, pn.n)
	for p, sim := range pn.sims {
		if sim == nil {
			continue
		}
		for j, s := range sim.LinkStats() {
			out[pn.mine[p][j]] = s
		}
	}
	return out
}

// ConnStats is every node's socket counters, in node order.
func (pn *Partitioned) ConnStats() []simnet.ConnStats {
	out := make([]simnet.ConnStats, pn.n)
	for p, sim := range pn.sims {
		if sim == nil {
			continue
		}
		for j, s := range sim.ConnStats() {
			out[pn.mine[p][j]] = s
		}
	}
	return out
}

// putMesh and getMesh pass AwaitMeshOn's check from the partition that led it to all.
func (pn *Partitioned) putMesh(settled int, sizes []int) {
	pn.mu.Lock()
	defer pn.mu.Unlock()
	pn.settled, pn.sizes = settled, append(pn.sizes[:0], sizes...)
}

func (pn *Partitioned) getMesh(sizes []int) int {
	pn.mu.Lock()
	defer pn.mu.Unlock()
	copy(sizes, pn.sizes)
	return pn.settled
}
