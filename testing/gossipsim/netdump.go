package gossipsim

// The resolved network as a record: what a cell's network is before anything runs on it, computed
// from the cell's parameters and its seed. The segmentation harness writes it as the first record
// of its cross-check dump (SEGMENT_XC_DUMP), and the broadcast bench's catalogue is to write the
// same record from the same inputs without a run, so that the two can be compared byte for byte
// (the benchmark's phase 1 exit test). The record is protocol-neutral: the links a protocol adds on
// top of the base graph (custody floors, a source's fanout) and the fault assignment are the
// caller's records, not this one's.

import (
	"encoding/json"
	"io"
	"slices"
	"time"
)

// LinkClass is one block of nodes sharing an access link, in node order: the first Count nodes
// after the previous blocks belong to it.
type LinkClass struct {
	Name  string `json:"name"`
	Up    int    `json:"up_bps"`
	Down  int    `json:"down_bps"`
	Count int    `json:"count"`
}

// EdgeRecord is one connection of the base graph with the latency model's one-way delay.
type EdgeRecord struct {
	A   int     `json:"a"`
	B   int     `json:"b"`
	OWD float64 `json:"owd_ms"`
}

// NetworkRecord is the resolved network. Node ids are indices from 0; edges are sorted as
// SortedEdges sorts them (by A, then B); Class is each node's index into Classes.
type NetworkRecord struct {
	Kind      string       `json:"kind"`
	N         int          `json:"n"`
	Seed      uint64       `json:"seed"`
	GraphSeed uint64       `json:"graph_seed"`
	Degree    int          `json:"degree"`
	Latency   string       `json:"latency"`
	Classes   []LinkClass  `json:"classes"`
	Class     []int        `json:"class"`
	Up        []int        `json:"up_bps"`
	Down      []int        `json:"down_bps"`
	Edges     []EdgeRecord `json:"edges"`
}

// ResolvedNetwork builds the record from resolved inputs: the node count, the cell's seed and the
// graph's (the harness draws both from one seed; a catalogue may not), the connectivity degree, the
// latency model's name, the link classes in node order, the base graph's edges and the model's
// one-way delay per pair. The classes' counts must sum to n.
func ResolvedNetwork(n int, seed, graphSeed uint64, degree int, latency string, classes []LinkClass, edges []Edge, oneWay func(i, j int) time.Duration) (NetworkRecord, error) {
	rec := NetworkRecord{Kind: "network", N: n, Seed: seed, GraphSeed: graphSeed, Degree: degree, Latency: latency,
		Classes: append([]LinkClass(nil), classes...), Class: make([]int, 0, n), Up: make([]int, 0, n), Down: make([]int, 0, n)}
	for k, c := range classes {
		for range c.Count {
			rec.Class = append(rec.Class, k)
			rec.Up = append(rec.Up, c.Up)
			rec.Down = append(rec.Down, c.Down)
		}
	}
	if len(rec.Class) != n {
		return rec, &classCountError{n: n, got: len(rec.Class)}
	}
	sorted := append([]Edge(nil), edges...)
	slices.SortFunc(sorted, func(x, y Edge) int {
		if x.A != y.A {
			return x.A - y.A
		}
		return x.B - y.B
	})
	rec.Edges = make([]EdgeRecord, len(sorted))
	for i, e := range sorted {
		rec.Edges[i] = EdgeRecord{A: e.A, B: e.B, OWD: float64(oneWay(e.A, e.B).Microseconds()) / 1000}
	}
	return rec, nil
}

type classCountError struct{ n, got int }

func (e *classCountError) Error() string {
	return "gossipsim: the link classes cover " + itoa(e.got) + " nodes, the network has " + itoa(e.n)
}

func itoa(k int) string {
	if k == 0 {
		return "0"
	}
	neg := k < 0
	if neg {
		k = -k
	}
	var b []byte
	for k > 0 {
		b = append([]byte{byte('0' + k%10)}, b...)
		k /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}

// WriteNetwork writes the record as one JSON line. The encoder's output is deterministic for a
// given record (field order is the struct's, slices in order), which is what a byte comparison
// between two writers needs.
func WriteNetwork(w io.Writer, rec NetworkRecord) error {
	return json.NewEncoder(w).Encode(rec)
}
