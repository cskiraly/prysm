package pubsub

import (
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// WithRepairWritten has the writer call f after each RPC it writes that carries rebuilt chunks (§4.6's
// push_rebuilt, RPC.repair), with the peer written to, the number of rebuilt chunks the RPC carried and
// the time of the write. The chunks are the ones OutboundStat.RepairFrames counts. f is called on the
// writer goroutines and must be safe for concurrent use. Measurement only.
func WithRepairWritten(f func(to peer.ID, n int, at time.Time)) Option {
	return func(p *PubSub) error {
		p.repairWritten = f
		return nil
	}
}

// RepairFate is what a peer queue's pop did with the rebuilt chunks of an RPC (WithRepairPopped).
type RepairFate int

const (
	// RepairKept chunks stay in the RPC for the write.
	RepairKept RepairFate = iota
	// RepairCancelled chunks are dropped because the peer announced it holds them (the dispatch cancel).
	RepairCancelled
	// RepairProjected chunks are dropped because the peer is projected to complete their group without
	// them.
	RepairProjected
)

// WithRepairPopped has each peer queue call f as it pops an RPC that carries rebuilt chunks
// (RPC.repair), once for each fate its chunks met at the pop, with the peer, the fate, the number of
// chunks and how long the RPC waited in the queue. f is called on the writer goroutines under the
// queue's lock, and must only record. Measurement only.
func WithRepairPopped(f func(to peer.ID, fate RepairFate, n int, waited time.Duration)) Option {
	return func(p *PubSub) error {
		p.repairPopped = f
		return nil
	}
}

// noteRepairPopped tells the queue's repairPopped what the pop of rpc kept (kept, nil when it left
// nothing) and what it dropped. Under queueMu.
func (q *rpcQueue) noteRepairPopped(rpc, kept *RPC, cancelled, projected int) {
	if !rpc.repair || q.repairPopped == nil {
		return
	}
	waited := time.Since(rpc.queuedAt)
	if kept != nil && len(kept.Publish) > 0 {
		q.repairPopped(q.peer, RepairKept, len(kept.Publish), waited)
	}
	if cancelled > 0 {
		q.repairPopped(q.peer, RepairCancelled, cancelled, waited)
	}
	if projected > 0 {
		q.repairPopped(q.peer, RepairProjected, projected, waited)
	}
}
