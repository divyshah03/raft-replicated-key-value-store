package raft

import (
	"context"
	"errors"
)

// StateMachine is what Raft's committed log drives. Raft knows nothing about
// what commands mean; it only promises to call Apply for every committed
// command, in log order, one at a time, on every node.
//
// Apply must be deterministic: the same command in the same state must give the
// same result on every node. A failure of the command itself (for example "key
// not found") is a normal result, not an error. A non-nil error means this node
// cannot keep its state machine in step with the others (for example its disk
// failed), so the node takes itself out of service instead of falling behind.
type StateMachine interface {
	Apply(index uint64, command []byte) (result []byte, err error)
}

// ErrLeadershipLost is returned to a waiting client when this node stopped being
// leader before it could report the outcome. The command may or may not have
// been committed; retrying it with the same request ID is safe.
var ErrLeadershipLost = errors.New("raft: leadership lost before the outcome was known")

type proposeResult struct {
	result []byte
	err    error
}

// waiter is a client blocked in Submit, waiting for its entry to be applied.
type waiter struct {
	term uint64
	ch   chan proposeResult // buffered, so delivering never blocks the applier
}

// Submit proposes a command and waits until it has been committed and applied
// on this node, returning the state machine's result. It must be called on the
// leader. If the leader changes first it returns ErrLeadershipLost; if ctx ends
// first it returns ctx.Err(). Either way the command might still get committed.
func (n *Node) Submit(ctx context.Context, command []byte) ([]byte, error) {
	idx, _, ch, err := n.propose(command, true)
	if err != nil {
		return nil, err
	}
	select {
	case r := <-ch:
		return r.result, r.err
	case <-ctx.Done():
		n.dropWaiter(idx, ch)
		return nil, ctx.Err()
	}
}

func (n *Node) dropWaiter(idx uint64, ch <-chan proposeResult) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if w, ok := n.waiters[idx]; ok && (<-chan proposeResult)(w.ch) == ch {
		delete(n.waiters, idx)
	}
}

// failWaitersLocked wakes every blocked Submit with err.
func (n *Node) failWaitersLocked(err error) {
	for idx, w := range n.waiters {
		w.ch <- proposeResult{err: err}
		delete(n.waiters, idx)
	}
}

// applier runs for the life of the node. It applies entries from lastApplied+1
// up to commitIndex, in order, and never applies an entry that is not committed.
func (n *Node) applier() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.applyKick:
		}
		for n.applyBatch() {
		}
	}
}

const applyBatchSize = 256

// applyBatch applies one batch and reports whether there may be more to do.
func (n *Node) applyBatch() bool {
	n.mu.Lock()
	if n.checkLiveLocked() != nil || n.lastApplied >= n.commitIndex {
		n.mu.Unlock()
		return false
	}
	from := n.lastApplied + 1
	to := n.commitIndex
	if to-from+1 > applyBatchSize {
		to = from + applyBatchSize - 1
	}
	entries := n.log.from(from, int(to-from+1)) // committed entries are never truncated
	n.mu.Unlock()

	// Run the state machine without the lock: Apply may touch disk, and
	// handlers must keep answering RPCs meanwhile.
	results := make([][]byte, len(entries))
	for i, e := range entries {
		if len(e.Command) == 0 || n.cfg.StateMachine == nil {
			continue // Raft's own no-op entries are not shown to the state machine
		}
		res, err := n.cfg.StateMachine.Apply(e.Index, e.Command)
		if err != nil {
			n.mu.Lock()
			n.failLocked(err)
			n.mu.Unlock()
			return false
		}
		results[i] = res
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	n.lastApplied = to
	for i, e := range entries {
		if w, ok := n.waiters[e.Index]; ok {
			delete(n.waiters, e.Index)
			if w.term == e.Term {
				w.ch <- proposeResult{result: results[i]}
			} else {
				w.ch <- proposeResult{err: ErrLeadershipLost} // our entry was replaced
			}
		}
	}
	return n.lastApplied < n.commitIndex
}
