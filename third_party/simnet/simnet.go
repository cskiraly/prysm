package simnet

import (
	"log/slog"
	"net"
	"sync"
	"time"
)

func StaticLatency(duration time.Duration) func(*Packet) time.Duration {
	return func(*Packet) time.Duration {
		return duration
	}
}

// Simnet is a simulated network that manages connections between nodes
// with configurable network conditions.
type Simnet struct {
	// LatencyFunc defines the latency added when routing a given packet.
	// The latency is allowed to be dynamic and change packet to packet (which
	// could lead to packet reordering).
	//
	// A simple use case can use `StaticLatency(duration)` to set a static
	// latency for all packets.
	//
	// More complex use cases can define a latency map between endpoints and
	// have this function return the expected latency.
	LatencyFunc func(*Packet) time.Duration

	// Optional, if unset will use the default slog logger.
	Logger *slog.Logger

	// Exchange and Part make this Simnet one partition of a partitioned network (partition.go,
	// local change): it routes its own nodes' packets and passes the rest through the exchange.
	// Start it inside its own synctest bubble, in the bubble's first window.
	Exchange *Exchange
	Part     int

	// LinkTap, when set, is called with each packet's size as it leaves an endpoint's uplink (up,
	// after the rate limit, before the router's latency) and as it leaves the endpoint's downlink
	// (down, as it reaches the endpoint), with the endpoint's address: what the access link carried,
	// when it carried it (local change). It runs on the link's goroutine, so it must be quick. Set it
	// before the first NewEndpoint.
	LinkTap func(addr net.Addr, up bool, bytes int)

	started     bool
	closeSignal chan struct{}
	closeOnce   sync.Once
	wg          sync.WaitGroup
	router      VariableLatencyRouter
	links       []*Simlink
	conns       []*SimConn
}

// NodeBiDiLinkSettings defines the bidirectional link settings for a network node.
// It specifies separate configurations for downlink (incoming) and uplink (outgoing)
// traffic, allowing asymmetric network conditions to be simulated.
type NodeBiDiLinkSettings struct {
	// Downlink configures the settings for incoming traffic to this node
	Downlink LinkSettings
	// Uplink configures the settings for outgoing traffic from this node
	Uplink LinkSettings
}

// Start starts the simulated network and related goroutines
func (n *Simnet) Start() {
	n.init()
	n.started = true
	if n.Logger == nil {
		n.Logger = slog.Default()
	}
	// Log whenever the router fails to route a packet (likely a test setup bug).
	n.router.OnDrop = LogOnDrop(n.Logger)
	n.router.LatencyFunc = n.LatencyFunc
	n.router.CloseSignal = n.closeSignal
	n.router.exchange, n.router.part = n.Exchange, n.Part
	n.router.Start(&n.wg)
	if n.Exchange != nil {
		wgGo(&n.wg, func() { n.Exchange.gate(n.Part, &n.router, n.closeSignal) })
	}
	for _, link := range n.links {
		link.Start(&n.wg)
	}
}

func (n *Simnet) Close() {
	n.init()
	n.closeOnce.Do(func() {
		close(n.closeSignal)
		n.wg.Wait()
	})
}

func (n *Simnet) init() {
	if n.closeSignal == nil {
		n.closeSignal = make(chan struct{})
	}
}

// LinkStats returns every endpoint's queue counters in NewEndpoint order, which is node index
// order for a network built by simlibp2p. Call it once the topology is up; it does not lock
// against a concurrent NewEndpoint.
func (n *Simnet) LinkStats() []LinkStats {
	stats := make([]LinkStats, len(n.links))
	for i, link := range n.links {
		stats[i] = link.Stats()
	}
	return stats
}

// ConnStats returns every endpoint's socket counters in NewEndpoint order (node index order for a
// network built by simlibp2p): what each socket sent and what its downlink delivered to it. Unlike a
// queue's enqueued bytes, BytesRcvd excludes what still waits in the downlink. Call it once the
// topology is up; it does not lock against a concurrent NewEndpoint.
func (n *Simnet) ConnStats() []ConnStats {
	stats := make([]ConnStats, len(n.conns))
	for i, c := range n.conns {
		stats[i] = c.Stats()
	}
	return stats
}

func (n *Simnet) NewEndpoint(addr *net.UDPAddr, linkSettings NodeBiDiLinkSettings) *SimConn {
	n.init()
	c := NewBlockingSimConn(addr)
	n.conns = append(n.conns, c)
	var up, down PacketReceiver = &n.router, c
	if n.LinkTap != nil {
		up = &tapReceiver{next: up, tap: n.LinkTap, addr: addr, up: true}
		down = &tapReceiver{next: down, tap: n.LinkTap, addr: addr}
	}
	link := NewSimlink(
		n.closeSignal,
		linkSettings,
		up,
		down,
	)
	c.SetUpPacketReceiver(link.up)
	c.setCancelSignal(n.closeSignal)
	n.router.AddNode(addr, link.down)

	n.links = append(n.links, link)
	if n.started {
		link.Start(&n.wg)
	}

	return c
}

// tapReceiver reports each packet to a LinkTap, then passes it on.
type tapReceiver struct {
	next PacketReceiver
	tap  func(addr net.Addr, up bool, bytes int)
	addr net.Addr
	up   bool
}

func (r *tapReceiver) RecvPacket(p *Packet) {
	r.tap(r.addr, r.up, len(p.buf))
	r.next.RecvPacket(p)
}
