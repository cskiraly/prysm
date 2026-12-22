package segmentintegrationtest

import (
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/quic-go/quic-go"
)

// The wire lines: where a slot's downlink bytes went, below the tracer's data and control. Per node,
// over the slot:
//   - link: what the downlink's queue took in, less CoDel's drops (downlinkBytes);
//   - socket: what the downlink handed the node's socket (socketBytes), in bytes and packets; link
//     less socket is the change in what waits in the queue or on the wire;
//   - CoDel's drops on the node's downlink and on its uplink;
//   - QUIC: the bytes the node's connections received (quic-go counts duplicate stream data in it),
//     the bytes its peers declared lost on their connections to it, and the bytes it declared lost on
//     its own. quic-go only ever adds to BytesLost, so a packet declared lost and then delivered stays
//     counted: declared losses toward a node above what CoDel dropped on the way were needless resends.
//   - the fork's read counters: what the node's stream readers pulled from QUIC, the bytes of whole RPCs
//     and of RPCs cut short, and what they hold of RPCs still arriving at the slot's end;
//   - the tracer's data and control, in tier sums.
// So a tier's gap splits exactly, over the slot: link - traced = (link - socket) + (socket - QUIC received)
// + (QUIC received - pulled) + (pulled - whole - cut) + cut + (whole - traced).
// The lines read counters only; they change nothing a cell does.

// wireConn is one QUIC connection's counters at a slot's start, with its two ends as node indices
// (remote is -1 for a peer outside the network).
type wireConn struct {
	owner, remote int
	at            quic.ConnectionStats
}

// wireTraced is what each node's tracer counted in the slot, by node index: data (the payload of every
// rpc.Publish received, duplicates included), control (the protobuf size of every control message received)
// and data frames received. The wire lines give their tier sums beside the link's, so a tier's gap,
// link - (data + control), is a difference of sums.
type wireTraced struct{ data, ctrl, frames []int64 }

// wireSnap is the counters at a slot's start. The read counters are the fork's (ReadStats): what each
// node's stream readers pulled from QUIC, the bytes of whole RPCs, and of RPCs cut short by a read
// error, with their count; pulled - whole - cut since the node's start is what its readers hold of RPCs
// still arriving.
type wireSnap struct {
	link, sock, sockPk, downDrop, upDrop []uint64
	pulled, whole, cut, cuts             []uint64
	conns                                map[*quic.Conn]wireConn
}

func takeWireSnap(nw *simNetwork) wireSnap {
	s := wireSnap{conns: map[*quic.Conn]wireConn{}}
	if nw == nil || nw.Sim == nil {
		return s
	}
	for _, l := range nw.Sim.LinkStats() {
		s.link = append(s.link, l.Downlink.BytesEnqueued-l.Downlink.BytesDropped)
		s.downDrop = append(s.downDrop, l.Downlink.BytesDropped)
		s.upDrop = append(s.upDrop, l.Uplink.BytesDropped)
	}
	for _, c := range nw.Sim.ConnStats() {
		s.sock = append(s.sock, uint64(c.BytesRcvd))       // lint:ignore uintcast -- a counter that only grows.
		s.sockPk = append(s.sockPk, uint64(c.PacketsRcvd)) // lint:ignore uintcast -- a counter that only grows.
	}
	for _, ps := range nw.Pubsubs {
		r := ps.ReadStats()
		s.pulled, s.whole = append(s.pulled, uint64(r.Pulled)), append(s.whole, uint64(r.Whole)) // lint:ignore uintcast -- counters that only grow.
		s.cut, s.cuts = append(s.cut, uint64(r.Cut)), append(s.cuts, uint64(r.Cuts))             // lint:ignore uintcast -- counters that only grow.
	}
	idx := make(map[peer.ID]int, len(nw.Hosts))
	for j, h := range nw.Hosts {
		idx[h.ID()] = j
	}
	for i, h := range nw.Hosts {
		for _, c := range h.Network().Conns() {
			var qc *quic.Conn
			if !c.As(&qc) || qc == nil {
				continue
			}
			remote, ok := idx[c.RemotePeer()]
			if !ok {
				remote = -1
			}
			s.conns[qc] = wireConn{owner: i, remote: remote, at: qc.ConnectionStats()}
		}
	}
	return s
}

// wireSince is a counter's growth; a counter that went down (quic-go's comment allows it for
// BytesLost) counts as no growth, and the caller counts the case.
func wireSince(now, then uint64, backwards *int) int64 {
	if now < then {
		*backwards++
		return 0
	}
	return int64(now - then) // lint:ignore uintcast -- a slot's growth of one counter.
}

// wireReport logs the wire lines for the slot that began at base.
func wireReport(t *testing.T, nw *simNetwork, w smallWorkload, base wireSnap, traced wireTraced) {
	t.Helper()
	now := takeWireSnap(nw)
	n := len(nw.Hosts)
	if len(base.link) != n || len(now.link) != n || len(base.sock) != n || len(now.sock) != n {
		t.Logf("        wire: no simnet counters (%d nodes, %d and %d links, %d and %d sockets)", n, len(base.link), len(now.link), len(base.sock), len(now.sock))
		return
	}
	if len(traced.data) != n || len(traced.ctrl) != n || len(traced.frames) != n {
		t.Logf("        wire: tracer counts for %d, %d and %d of %d nodes", len(traced.data), len(traced.ctrl), len(traced.frames), n)
		return
	}
	if len(base.pulled) != n || len(now.pulled) != n {
		t.Logf("        wire: read counters for %d and %d of %d nodes", len(base.pulled), len(now.pulled), n)
		return
	}
	backwards := 0
	quicRx, quicTx, lostOwn, lostToward := make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)
	outside, closed, opened := int64(0), 0, 0
	add := func(c wireConn, then, cur quic.ConnectionStats) {
		quicRx[c.owner] += wireSince(cur.BytesReceived, then.BytesReceived, &backwards)
		quicTx[c.owner] += wireSince(cur.BytesSent, then.BytesSent, &backwards)
		lost := wireSince(cur.BytesLost, then.BytesLost, &backwards)
		lostOwn[c.owner] += lost
		if c.remote >= 0 {
			lostToward[c.remote] += lost
		} else {
			outside += lost
		}
	}
	for qc, c := range now.conns {
		if b, ok := base.conns[qc]; ok {
			add(c, b.at, c.at)
		} else {
			opened++
			add(c, quic.ConnectionStats{}, c.at)
		}
	}
	for qc, b := range base.conns {
		if _, ok := now.conns[qc]; !ok {
			closed++ // closed in the slot: its counters still read, from the pointer held since the start
			add(b, b.at, qc.ConnectionStats())
		}
	}

	type row struct {
		link, sock, sockPk, downDrop, upDrop, quicRx, lostToward, lostOwn []int64
		data, ctrl, frames                                                []int64
		pulled, whole, cut, cuts, held                                    []int64
	}
	rows := map[string]*row{}
	for _, c := range w.classes {
		rows[c] = &row{}
	}
	overLink, overPulled := 0, 0
	var netLink, netSock, netDown, netUp, netQRx, netQTx, netLostOwn, netLostToward, netData, netCtrl int64
	for i := range n {
		r := rows[w.class[i]]
		if r == nil {
			continue
		}
		if now.sock[i] > now.link[i] {
			overLink++ // KA-W2: a byte cannot leave a queue it never entered
		}
		l := wireSince(now.link[i], base.link[i], &backwards)
		so := wireSince(now.sock[i], base.sock[i], &backwards)
		pk := wireSince(now.sockPk[i], base.sockPk[i], &backwards)
		dd := wireSince(now.downDrop[i], base.downDrop[i], &backwards)
		ud := wireSince(now.upDrop[i], base.upDrop[i], &backwards)
		r.link, r.sock, r.sockPk = append(r.link, l), append(r.sock, so), append(r.sockPk, pk)
		r.downDrop, r.upDrop = append(r.downDrop, dd), append(r.upDrop, ud)
		r.quicRx, r.lostToward, r.lostOwn = append(r.quicRx, quicRx[i]), append(r.lostToward, lostToward[i]), append(r.lostOwn, lostOwn[i])
		r.data, r.ctrl, r.frames = append(r.data, traced.data[i]), append(r.ctrl, traced.ctrl[i]), append(r.frames, traced.frames[i])
		if now.whole[i]+now.cut[i] > now.pulled[i] {
			overPulled++ // a bound with no slack: an RPC's bytes are pulled before it is whole or cut
		}
		r.pulled, r.whole = append(r.pulled, wireSince(now.pulled[i], base.pulled[i], &backwards)), append(r.whole, wireSince(now.whole[i], base.whole[i], &backwards))
		r.cut, r.cuts = append(r.cut, wireSince(now.cut[i], base.cut[i], &backwards)), append(r.cuts, wireSince(now.cuts[i], base.cuts[i], &backwards))
		r.held = append(r.held, int64(now.pulled[i])-int64(now.whole[i])-int64(now.cut[i])) // lint:ignore uintcast -- counters well below 2^63.
		netQTx += quicTx[i]
		netLostOwn += lostOwn[i]
		netLostToward += lostToward[i]
	}
	sum := func(v []int64) int64 {
		var s int64
		for _, x := range v {
			s += x
		}
		return s
	}
	for _, name := range w.classes {
		r := rows[name]
		if len(r.sock) == 0 {
			continue
		}
		so50, so99 := smallMedianP99(r.sock)
		pk50, pk99 := smallMedianP99(r.sockPk)
		dd50, dd99 := smallMedianP99(r.downDrop)
		ud50, ud99 := smallMedianP99(r.upDrop)
		qr50, qr99 := smallMedianP99(r.quicRx)
		lt50, lt99 := smallMedianP99(r.lostToward)
		lo50, lo99 := smallMedianP99(r.lostOwn)
		he50, he99 := smallMedianP99(r.held)
		t.Logf("        wire [%s %d] per node p50/p99: socket %d/%d B in %d/%d packets; downlink drops %d/%d, uplink drops %d/%d; QUIC received %d/%d, declared lost toward it %d/%d, on its own sends %d/%d; held of RPCs still arriving at the slot's end %d/%d; tier sums: link %d, socket %d, packets %d, downlink drops %d, uplink drops %d, QUIC received %d, lost toward %d, lost own %d, traced data %d, traced control %d, data frames %d, pulled %d, whole %d, cut %d in %d RPCs, held at the end %d",
			name, len(r.sock), so50, so99, pk50, pk99, dd50, dd99, ud50, ud99, qr50, qr99, lt50, lt99, lo50, lo99, he50, he99,
			sum(r.link), sum(r.sock), sum(r.sockPk), sum(r.downDrop), sum(r.upDrop), sum(r.quicRx), sum(r.lostToward), sum(r.lostOwn),
			sum(r.data), sum(r.ctrl), sum(r.frames), sum(r.pulled), sum(r.whole), sum(r.cut), sum(r.cuts), sum(r.held))
		netLink += sum(r.link)
		netSock += sum(r.sock)
		netDown += sum(r.downDrop)
		netUp += sum(r.upDrop)
		netQRx += sum(r.quicRx)
		netData += sum(r.data)
		netCtrl += sum(r.ctrl)
	}
	// The network's link and socket again, read afresh by the run-wide helpers (nothing runs in between: the
	// report runs after synctest.Wait, and reading advances no clock). KA-W1 compares them with the tiers' sums,
	// and the declared losses by their owners with those by their remote ends.
	// What the writers wrote in the slot (the fork's upload counters, reset at the slot's start): a data frame's
	// whole publish field, topic and tags included, so written data over written frames is a frame's size on the
	// wire, against the traced data's payload alone.
	var wData, wFrames, wAll int64
	for _, ps := range nw.Pubsubs {
		u := ps.UploadStats()
		wData += u.PushBytes + u.AnswerBytes
		wFrames += u.PushFrames + u.AnswerFrames
		wAll += u.AllBytes
	}
	t.Logf("        wire, network: link %d (helper %d), socket %d (helper %d), downlink drops %d, uplink drops %d; QUIC sent %d, received %d, declared lost %d (toward nodes %d, toward peers outside %d); traced data %d, control %d; written data %d in %d frames, written in all %d; connections closed %d, opened %d; nodes with socket over link since the start %d; nodes with whole and cut over pulled %d; counters that went down %d",
		netLink, linkRxSince(nw, base.link), netSock, socketRxSince(nw, base.sock), netDown, netUp, netQTx, netQRx, netLostOwn, netLostToward, outside, netData, netCtrl, wData, wFrames, wAll, closed, opened, overLink, overPulled, backwards)
}
