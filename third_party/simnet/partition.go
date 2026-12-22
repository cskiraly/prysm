package simnet

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Partitioned simulation (local change; upstream has none). A network's nodes can be split into
// partitions, each run by its own Simnet inside its own synctest bubble, so each has its own
// virtual clock and the partitions run on separate cores. A packet's only way from one node to
// another is through the latency router, and every packet between two partitions takes longer
// than the exchange's window W. So in any window [kW, (k+1)W) the partitions cannot affect one
// another, and each runs its window on its own.
//
// Each partition's Simnet runs a gate goroutine. At the end of each window (kW - 1ns on the
// bubble's clock) the gate hands the exchange the packets its router sent to other partitions,
// each with its exact delivery time, and waits on a channel made outside every bubble. A
// goroutine waiting on such a channel is not durably blocked, so the bubble's clock stops there.
// When every partition's gate has arrived, the exchange passes each its arrivals and lets them
// all go on. Each gate files its arrivals in its router's heap, and they are delivered at their
// exact times.
//
// Why W < the smallest latency between partitions is enough: a packet leaves its sender's uplink
// at some s and is due at s + latency > s + W. If its router filed it before the gate's barrier
// at the window's end e, then s <= e and it reaches its partition at e, before it is due (s >= e
// - W + 1ns, as it was not filed by the barrier before). If it was filed after (s = e, a goroutine
// still running at e), it goes at the next barrier, e + W < e + latency. Only the order of events
// at one instant can differ from a single bubble's run, and that order is already free there.

// Exchange connects a partitioned network's Simnets. Make it outside every bubble, before any
// partition starts.
type Exchange struct {
	window time.Duration
	partOf func(net.Addr) int

	mu      sync.Mutex
	running int         // partitions not yet left
	arrived int         // gates at the current barrier
	staged  [][]arrival // packets for each partition, for the barrier being collected
	ready   [][]arrival // each partition's arrivals from the last barrier, until its gate takes them
	left    []bool
	release []chan struct{} // made here, outside every bubble

	meeting int         // partitions at the current meeting (Meet)
	meetGo  []chan bool // made here: true leads the meeting, false goes on

	windows, crossed, dropped, early, late atomic.Int64
	waited                                 []atomic.Int64 // each gate's real time at barriers, ns
}

type arrival struct {
	p  *Packet
	at time.Time
}

// ExchangeStats counts an exchange's work.
type ExchangeStats struct {
	Windows int64           // barriers completed
	Crossed int64           // packets passed from one partition to another
	Dropped int64           // packets for a partition that had left
	Early   int64           // packets between partitions due within one window: must be 0
	Late    int64           // packets delivered after their due time, in any partition: must be 0
	Waited  []time.Duration // each partition's real time waiting at barriers
}

// NewExchange makes an exchange for parts partitions advancing in windows of w. partOf gives the
// partition of an address (-1 for none); it is called from every partition at once, so it must
// not change once any partition has started. w must be below every latency between nodes of
// different partitions.
func NewExchange(parts int, w time.Duration, partOf func(net.Addr) int) *Exchange {
	if parts < 1 || w <= time.Nanosecond {
		panic(fmt.Sprintf("simnet: NewExchange(%d, %v)", parts, w))
	}
	x := &Exchange{
		window:  w,
		partOf:  partOf,
		running: parts,
		staged:  make([][]arrival, parts),
		ready:   make([][]arrival, parts),
		left:    make([]bool, parts),
		release: make([]chan struct{}, parts),
		waited:  make([]atomic.Int64, parts),
	}
	x.meetGo = make([]chan bool, parts)
	for i := range x.release {
		x.release[i] = make(chan struct{}, 1)
		x.meetGo[i] = make(chan bool, 1)
	}
	return x
}

// Stats returns the exchange's counters.
func (x *Exchange) Stats() ExchangeStats {
	st := ExchangeStats{Windows: x.windows.Load(), Crossed: x.crossed.Load(), Dropped: x.dropped.Load(), Early: x.early.Load(), Late: x.late.Load()}
	for i := range x.waited {
		st.Waited = append(st.Waited, time.Duration(x.waited[i].Load()))
	}
	return st
}

// complete ends the barrier being collected: every running gate has arrived. Call it with x.mu
// held; it releases every running gate but self.
func (x *Exchange) complete(self int) {
	x.arrived = 0
	x.ready, x.staged = x.staged, make([][]arrival, len(x.staged))
	x.windows.Add(1)
	for p := range x.release {
		if p != self && !x.left[p] {
			x.release[p] <- struct{}{}
		}
	}
}

// barrier hands over part's packets for other partitions and returns its arrivals once every
// running partition has reached the same barrier.
func (x *Exchange) barrier(part int, out []arrival) []arrival {
	x.mu.Lock()
	for _, a := range out {
		d := x.partOf(a.p.To)
		if d < 0 || d >= len(x.left) || x.left[d] {
			x.dropped.Add(1)
			continue
		}
		x.staged[d] = append(x.staged[d], a)
	}
	x.crossed.Add(int64(len(out)))
	x.arrived++
	if x.arrived == x.running {
		x.complete(part)
	} else {
		x.mu.Unlock()
		<-x.release[part] // not durably blocking: the bubble's clock waits here
		x.mu.Lock()
	}
	in := x.ready[part]
	x.ready[part] = nil
	x.mu.Unlock()
	return in
}

// leave takes part out of the exchange: its gate stops, and the others no longer wait for it.
func (x *Exchange) leave(part int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.left[part] {
		return
	}
	x.left[part] = true
	x.running--
	x.staged[part], x.ready[part] = nil, nil
	if x.running > 0 && x.arrived == x.running {
		x.complete(-1)
	}
	if x.running > 0 && x.meeting > 0 && x.meeting == x.running {
		x.startMeeting()
	}
}

// Meet is a step every partition takes at the same virtual instant: once all running partitions
// have called it, the lowest of them runs its fn, and then every call returns. Each partition calls
// it at that instant after synctest.Wait, so every bubble is quiet: no goroutine runs and no clock
// moves (each caller waits on a channel made outside the bubbles) while fn reads or resets the
// state of every partition's nodes. fn may take mutexes and read atomics, but must not use another
// bubble's channels or timers. A meeting needs no window barrier: every barrier before the instant
// has completed, since no partition can pass one alone.
func (x *Exchange) Meet(part int, fn func()) {
	x.mu.Lock()
	if x.left[part] {
		x.mu.Unlock()
		panic(fmt.Sprintf("simnet: partition %d meets after leaving", part)) // lint:nopanic -- A harness bug.
	}
	x.meeting++
	if x.meeting == x.running {
		x.startMeeting()
	}
	x.mu.Unlock()
	if lead := <-x.meetGo[part]; !lead {
		return
	}
	fn()
	x.mu.Lock()
	x.meeting = 0
	for p := range x.meetGo {
		if p != part && !x.left[p] {
			x.meetGo[p] <- false
		}
	}
	x.mu.Unlock()
}

// startMeeting hands the lead of a full meeting to the lowest running partition. Call it with x.mu
// held.
func (x *Exchange) startMeeting() {
	for p := range x.meetGo {
		if !x.left[p] {
			x.meetGo[p] <- true
			return
		}
	}
}

// gridBase is a synctest bubble's starting time, the origin of every partition's windows.
var gridBase = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// gate runs part's barriers until the Simnet closes.
func (x *Exchange) gate(part int, r *VariableLatencyRouter, closed <-chan struct{}) {
	defer x.leave(part)
	now := time.Now()
	if now.Before(gridBase) || now.Sub(gridBase) >= x.window {
		panic(fmt.Sprintf("simnet: partition %d started at %v, not in the first window of a synctest bubble", part, now))
	}
	timer := time.NewTimer(0)
	<-timer.C
	for k := int64(1); ; k++ {
		end := gridBase.Add(time.Duration(k)*x.window - time.Nanosecond)
		timer.Reset(time.Until(end))
		select {
		case <-closed:
			timer.Stop()
			return
		case <-timer.C:
		}
		wall := realNow()
		in := x.barrier(part, r.takeOutbox())
		x.waited[part].Add(realNow() - wall)
		if len(in) > 0 {
			select {
			case r.arrivals <- in:
			case <-closed:
				return
			}
		}
	}
}

// realNow is the real clock in nanoseconds, which a bubble's time.Now does not show.
func realNow() int64 {
	var tv syscall.Timeval
	if err := syscall.Gettimeofday(&tv); err != nil {
		return 0
	}
	return tv.Nano()
}
