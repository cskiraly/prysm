package segmentintegrationtest

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// With SEGMENT_REPAIR_LATE set, each rebuilt chunk a node writes (§4.6's push_rebuilt) is logged with
// its receiver and the time of the write: the fork's v2 path through the writer's WithRepairWritten,
// seacast-go's arm through its Written observer (MarkRepair). At the horizon the block's log is taken,
// and its report sets each write against its receiver's completion. Measurement only.

// repairLateOn says whether the repair writes are logged (SEGMENT_REPAIR_LATE).
func repairLateOn() bool { return os.Getenv("SEGMENT_REPAIR_LATE") != "" }

// repairWrite is one rebuilt chunk written to a peer, at a time.
type repairWrite struct {
	to peer.ID
	at time.Time
}

var repairWrites struct {
	mu sync.Mutex
	w  []repairWrite
}

// noteRepairWrite logs n rebuilt chunks written to peer to at at. Any goroutine.
func noteRepairWrite(to peer.ID, n int, at time.Time) {
	repairWrites.mu.Lock()
	defer repairWrites.mu.Unlock()
	for range n {
		repairWrites.w = append(repairWrites.w, repairWrite{to: to, at: at})
	}
}

// takeRepairWrites returns the log and empties it.
func takeRepairWrites() []repairWrite {
	repairWrites.mu.Lock()
	defer repairWrites.mu.Unlock()
	w := repairWrites.w
	repairWrites.w = nil
	return w
}

// repairLate is a block's repair writes, each by its receiver's node index and its time since the
// block's publish; a receiver that is not a node of the network has index -1.
type repairLate struct {
	to []int
	at []time.Duration
}

// resolveRepairWrites takes the block's log and places each write by its receiver among ids (the
// network's hosts, by node) and its time since start.
func resolveRepairWrites(ids []peer.ID, start time.Time) *repairLate {
	idx := make(map[peer.ID]int, len(ids))
	for i, id := range ids {
		idx[id] = i
	}
	r := &repairLate{}
	for _, w := range takeRepairWrites() {
		j, ok := idx[w.to]
		if !ok {
			j = -1
		}
		r.to = append(r.to, j)
		r.at = append(r.at, w.at.Sub(start))
	}
	return r
}

// line sets each write against its receiver's completion (compAt, since the publish; zero: none by the
// harness's timeout): written after the receiver completed, or so long before it, and the writes to the
// publisher or to a receiver that never completed apart.
func (r *repairLate) line(compAt []time.Duration, pub int) string {
	edges := []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}
	var after, toPub, never, other int
	before := make([]int, len(edges)+1)
	for k, j := range r.to {
		switch {
		case j < 0 || j >= len(compAt):
			other++
		case j == pub:
			toPub++
		case compAt[j] <= 0:
			never++
		default:
			lead := compAt[j] - r.at[k]
			if lead <= 0 {
				after++
				continue
			}
			b := len(edges)
			for e, edge := range edges {
				if lead <= edge {
					b = e
					break
				}
			}
			before[b]++
		}
	}
	return fmt.Sprintf("repairlate: rebuilt chunks written %d; after the receiver completed %d; before it by at most 50ms %d, "+
		"50-100ms %d, 100-200ms %d, more %d; to the publisher %d, to a receiver never completed %d, to no node %d",
		len(r.to), after, before[0], before[1], before[2], before[3], toPub, never, other)
}

// With SEGMENT_REPAIR_LATE set, each pop of a rebuilt chunk from a peer queue is logged too, with what the
// pop did with it and how long it waited in the queue: on the fork's v2 path through WithRepairPopped (the
// dispatch's cancel and projection), on seacast-go's arm through its writer's Popped (filter_entry's).

// repairPopKept and the others are a pop's fate, the same on both paths; only seacast-go's writer drops a chunk
// written to the peer before (repairPopSentOnce, WriterConfig.SendOnce). No arm writes that fate to this log yet: the
// WOOF arm, the one with SendOnce, runs under SMSG_SG_KINDS, which refuses SEGMENT_REPAIR_LATE; its slot line counts
// its sources' sent-once pops instead (smallSGWoofDiag).
const (
	repairPopKept = iota
	repairPopCancelled
	repairPopProjected
	repairPopSentOnce
	repairPopFates
)

// repairPopFate is the fork's fate as the log's.
func repairPopFate(f pubsub.RepairFate) int {
	switch f {
	case pubsub.RepairCancelled:
		return repairPopCancelled
	case pubsub.RepairProjected:
		return repairPopProjected
	default:
		return repairPopKept
	}
}

// armPopFate is the arm's fate as the log's.
func armPopFate(f seacast.PopFate) int {
	switch f {
	case seacast.PopCancelled:
		return repairPopCancelled
	case seacast.PopProjected:
		return repairPopProjected
	case seacast.PopSentOnce:
		return repairPopSentOnce
	default:
		return repairPopKept
	}
}

// repairPop is n rebuilt chunks popped from a peer queue with one fate, after waiting there.
type repairPop struct {
	fate, n int
	waited  time.Duration
}

var repairPops struct {
	mu sync.Mutex
	p  []repairPop
}

// noteRepairPop logs n rebuilt chunks popped with fate after waiting. Any goroutine.
func noteRepairPop(fate, n int, waited time.Duration) {
	repairPops.mu.Lock()
	defer repairPops.mu.Unlock()
	repairPops.p = append(repairPops.p, repairPop{fate: fate, n: n, waited: waited})
}

// takeRepairPops returns the pop log and empties it.
func takeRepairPops() []repairPop {
	repairPops.mu.Lock()
	defer repairPops.mu.Unlock()
	p := repairPops.p
	repairPops.p = nil
	return p
}

// repairPopLine is a block's pops of rebuilt chunks by fate, each with the chunks' wait in the queue: its
// mean and its 50th, 90th and 99th percentiles, in ms. The sent-once fate is named only when it happened, so that
// a line without it reads as before.
func repairPopLine(pops []repairPop) string {
	names := [repairPopFates]string{"kept", "cancelled", "projected", "sent once"}
	var waits [repairPopFates][]time.Duration
	total := 0
	for _, p := range pops {
		for range p.n {
			waits[p.fate] = append(waits[p.fate], p.waited)
		}
		total += p.n
	}
	ms := func(d time.Duration) string { return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond)) }
	out := fmt.Sprintf("repairpop: rebuilt chunks popped %d", total)
	for f, w := range waits {
		if f == repairPopSentOnce && len(w) == 0 {
			continue
		}
		out += fmt.Sprintf("; %s %d", names[f], len(w))
		if len(w) == 0 {
			continue
		}
		slices.Sort(w)
		var sum time.Duration
		for _, d := range w {
			sum += d
		}
		q := func(p float64) time.Duration { return w[min(len(w)-1, int(p*float64(len(w))))] }
		out += fmt.Sprintf(" (waited ms: mean %s, p50 %s, p90 %s, p99 %s)", ms(sum/time.Duration(len(w))), ms(q(0.5)), ms(q(0.9)), ms(q(0.99)))
	}
	return out
}
