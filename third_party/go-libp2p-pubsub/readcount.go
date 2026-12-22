package pubsub

import (
	"io"
	"sync/atomic"
)

// ReadStat is what this node's inbound stream readers have taken from their streams since the node
// started: every byte pulled from the transport (Pulled); the bytes of every RPC read whole, its length
// prefix included (Whole); and the bytes of an RPC cut short by a read error, its prefix included, with
// the count of such cuts (Cut, Cuts). A stream reset by its writer, or replaced by a newer stream from
// the same peer, ends in such a cut. Pulled - Whole - Cut is what the readers hold of RPCs still
// arriving: a node counts an RPC's bytes on its link as they arrive and in its tracer only once the
// whole RPC is in. Counters only: they change nothing the readers do.
type ReadStat struct {
	Pulled, Whole, Cut, Cuts int64
}

type readCounter struct {
	pulled, whole, cut, cuts atomic.Int64
}

// ReadStats returns this node's read counters.
func (p *PubSub) ReadStats() ReadStat {
	return ReadStat{Pulled: p.reads.pulled.Load(), Whole: p.reads.whole.Load(), Cut: p.reads.cut.Load(), Cuts: p.reads.cuts.Load()}
}

// countingReader counts the bytes one stream's reader pulls, and those since its last whole RPC. The
// varint reader reads the length prefix and then the message straight from it, with no read-ahead, so
// the bytes since the last whole RPC are the prefix and message of the RPC being read.
type countingReader struct {
	r     io.Reader
	c     *readCounter
	since int64
}

func (cr *countingReader) Read(b []byte) (int, error) {
	n, err := cr.r.Read(b)
	cr.c.pulled.Add(int64(n))
	cr.since += int64(n)
	return n, err
}

// whole records an RPC read whole.
func (cr *countingReader) whole() {
	cr.c.whole.Add(cr.since)
	cr.since = 0
}

// cutShort records the RPC a read error ended, if any of it had arrived.
func (cr *countingReader) cutShort() {
	if cr.since > 0 {
		cr.c.cut.Add(cr.since)
		cr.c.cuts.Add(1)
		cr.since = 0
	}
}
