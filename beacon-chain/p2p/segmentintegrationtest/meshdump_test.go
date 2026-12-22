package segmentintegrationtest

// SEGMENT_MESH_DUMP=<path|log>: each node's mesh once it has settled, with the modelled one-way
// delay of every mesh link and when it formed, for reading how local the mesh is and why. With a
// path, a gzip'd CSV, a header, then one row per mesh end:
//
//	node,peer,owd_ms,graft_ms,node_region,peer_region,mutual
//
// graft_ms is the peer's latest graft into node's mesh, either side's initiative, after node's
// join; mutual is 1 when node is also in peer's mesh. With "log" only the summary lines. A link's
// initiator is read as the end that grafted first: the other end grafts when the GRAFT arrives.

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// meshDumpOut is the dump's path, "log" for the summary alone, empty when the instrument is off.
func meshDumpOut() string { return os.Getenv("SEGMENT_MESH_DUMP") }

// meshDumpEnd is one node's view of one mesh link.
type meshDumpEnd struct {
	node, peer int
	owd        time.Duration
	graft      time.Duration // after the node's join
	at         time.Time
	mutual     bool
}

// writeMeshDump reads every node's mesh from its tracer and returns the summary lines.
func writeMeshDump(out string, nw *simNetwork, tracers []*recordingTracer, geo cellGeo) ([]string, error) {
	idx := make(map[peer.ID]int, len(nw.Hosts))
	for i, h := range nw.Hosts {
		idx[h.ID()] = i
	}
	n := len(tracers)
	inMesh := make([]map[int]bool, n)
	joins := make([]time.Time, n)
	grafts := make([]map[peer.ID]time.Time, n)
	for i, tr := range tracers {
		inMesh[i] = map[int]bool{}
		for _, p := range tr.MeshPeerIDs() {
			if j, ok := idx[p]; ok {
				inMesh[i][j] = true
			}
		}
		joins[i], grafts[i] = tr.GraftLog()
	}
	var ends []meshDumpEnd
	for i := range n {
		for j := range inMesh[i] {
			at := grafts[i][nw.Hosts[j].ID()]
			ends = append(ends, meshDumpEnd{node: i, peer: j, owd: geo.oneWay(i, j), graft: at.Sub(joins[i]), at: at, mutual: inMesh[j][i]})
		}
	}
	sort.Slice(ends, func(a, b int) bool {
		if ends[a].node != ends[b].node {
			return ends[a].node < ends[b].node
		}
		return ends[a].peer < ends[b].peer
	})

	sameRegion := func(i, j int) bool { return geo.region != nil && geo.region[i] == geo.region[j] }
	var meshOwd, connOwd []time.Duration
	meshSame, connSame := 0, 0
	for _, e := range ends {
		meshOwd = append(meshOwd, e.owd)
		if sameRegion(e.node, e.peer) {
			meshSame++
		}
	}
	for i, h := range nw.Hosts {
		for _, c := range h.Network().Conns() {
			if j, ok := idx[c.RemotePeer()]; ok {
				connOwd = append(connOwd, geo.oneWay(i, j))
				if sameRegion(i, j) {
					connSame++
				}
			}
		}
	}

	// Each mutual link once, formed when its initiator (the earlier graft) grafted it, measured
	// from the initiator's own join.
	type link struct {
		owd, formed time.Duration
	}
	var links []link
	oneSided := 0
	at := map[[2]int]meshDumpEnd{}
	for _, e := range ends {
		if !e.mutual {
			oneSided++
			continue
		}
		k := [2]int{min(e.node, e.peer), max(e.node, e.peer)}
		if prev, ok := at[k]; ok {
			first := e
			if prev.at.Before(e.at) {
				first = prev
			}
			links = append(links, link{owd: e.owd, formed: first.graft})
			continue
		}
		at[k] = e
	}
	minJoin, maxJoin := joins[0], joins[0]
	for _, j := range joins {
		if j.Before(minJoin) {
			minJoin = j
		}
		if j.After(maxJoin) {
			maxJoin = j
		}
	}

	ms := func(d time.Duration) string { return fmt.Sprintf("%.0f", float64(d.Microseconds())/1000) }
	q := func(ds []time.Duration, f float64) time.Duration {
		if len(ds) == 0 {
			return 0
		}
		s := append([]time.Duration(nil), ds...)
		sort.Slice(s, func(a, b int) bool { return s[a] < s[b] })
		return s[int(f*float64(len(s)-1))]
	}
	pct := func(k, of int) int {
		if of == 0 {
			return 0
		}
		return 100 * k / of
	}
	lines := []string{fmt.Sprintf("mesh dump: %d mesh ends over %d nodes (%d one-sided); one-way p10/p50/p90 %s/%s/%s ms against the connections' %s/%s/%s; same region %d%% against %d%%",
		len(ends), n, oneSided, ms(q(meshOwd, 0.1)), ms(q(meshOwd, 0.5)), ms(q(meshOwd, 0.9)),
		ms(q(connOwd, 0.1)), ms(q(connOwd, 0.5)), ms(q(connOwd, 0.9)), pct(meshSame, len(ends)), pct(connSame, len(connOwd)))}

	// Formation by when the link formed after its initiator's join: count and one-way p50 per band.
	bands := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond}
	var formed []time.Duration
	byBand := make([][]time.Duration, len(bands)+1)
	for _, l := range links {
		formed = append(formed, l.formed)
		b := sort.Search(len(bands), func(k int) bool { return l.formed < bands[k] })
		byBand[b] = append(byBand[b], l.owd)
	}
	var s strings.Builder
	fmt.Fprintf(&s, "mesh formation: joins span %s ms; %d links formed p10/p50/p90 %s/%s/%s ms after the initiator's join; by band (links, one-way p50):",
		ms(maxJoin.Sub(minJoin)), len(links), ms(q(formed, 0.1)), ms(q(formed, 0.5)), ms(q(formed, 0.9)))
	lo := time.Duration(0)
	for b, owds := range byBand {
		hi := "inf"
		if b < len(bands) {
			hi = ms(bands[b])
		}
		fmt.Fprintf(&s, " [%s,%s) %d %s", ms(lo), hi, len(owds), ms(q(owds, 0.5)))
		if b < len(bands) {
			lo = bands[b]
		}
	}
	lines = append(lines, s.String())

	if out == "log" {
		return lines, nil
	}
	f, err := os.Create(out)
	if err != nil {
		return nil, err
	}
	zw := gzip.NewWriter(f)
	w := bufio.NewWriterSize(zw, 1<<20)
	_, _ = fmt.Fprintln(w, "node,peer,owd_ms,graft_ms,node_region,peer_region,mutual")
	for _, e := range ends {
		m := 0
		if e.mutual {
			m = 1
		}
		_, _ = fmt.Fprintf(w, "%d,%d,%s,%s,%s,%s,%d\n", e.node, e.peer, ms(e.owd), ms(e.graft), geo.regionName(e.node), geo.regionName(e.peer), m)
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return append(lines, fmt.Sprintf("mesh dump -> %s", out)), nil
}
