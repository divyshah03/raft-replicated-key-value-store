package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

var (
	// ErrStopped is returned by a Node that has been stopped.
	ErrStopped = errors.New("raft: node stopped")
	// ErrNodeFailed is returned by a Node that hit an error it cannot safely
	// continue after (for example a disk write failed). It stops taking part in
	// the cluster rather than risk acknowledging something it did not save.
	ErrNodeFailed = errors.New("raft: node failed")
)

// Node is one member of a Raft cluster.
//
// Concurrency: one mutex (mu) guards all state. The rule that keeps this
// simple and deadlock-free is that the lock is NEVER held while sending an RPC.
// Code copies what it needs under the lock, unlocks, sends, relocks, and then
// re-checks that its term and role have not changed (replies can arrive late).
type Node struct {
	cfg    Config
	others []NodeID // every peer except this node

	mu sync.Mutex

	// Persistent state (Figure 2). Mirrored in memory; the Persister holds the
	// durable copy and is always written first.
	currentTerm uint64
	votedFor    NodeID
	log         *raftLog

	// Volatile state on all nodes.
	role        Role
	leaderID    NodeID
	commitIndex uint64
	lastApplied uint64

	// Volatile state on leaders, rebuilt at every election.
	nextIndex  map[NodeID]uint64
	matchIndex map[NodeID]uint64
	noopIndex  uint64 // index of the no-op this leader appended on election

	electionDeadline time.Time
	rng              *rand.Rand

	// Lifecycle.
	ctx          context.Context // cancelled by Stop; parent of every RPC context
	cancel       context.CancelFunc
	leaderCancel context.CancelFunc // stops the per-peer replicators of the current leadership
	kick         map[NodeID]chan struct{}
	applyKick    chan struct{}
	waiters      map[uint64]*waiter // blocked Submit calls, by log index
	started      bool
	stopped      bool
	failed       error
	wg           sync.WaitGroup
}

var _ RPCHandler = (*Node)(nil)

// NewNode validates cfg and loads the persisted state. It does not start any
// goroutines; call Start for that. A node built from a Persister that already
// holds state is a node restarting after a crash: it comes back with its term,
// vote and log, and with commitIndex and lastApplied at 0.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	state, entries, err := cfg.Persister.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load persisted state: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:         cfg,
		currentTerm: state.Term,
		votedFor:    state.VotedFor,
		log:         newRaftLog(entries),
		role:        Follower,
		rng:         rand.New(rand.NewSource(cfg.Seed)),
		applyKick:   make(chan struct{}, 1),
		waiters:     map[uint64]*waiter{},
		ctx:         ctx,
		cancel:      cancel,
	}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			n.others = append(n.others, p)
		}
	}
	return n, nil
}

// Start begins running the election timer. The node becomes a candidate if it
// hears nothing from a leader.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started || n.stopped {
		return
	}
	n.started = true
	n.resetElectionDeadlineLocked()
	n.goLocked(n.ticker)
	n.goLocked(n.applier)
	n.kickApplierLocked() // replay anything already known to be committed
}

// Stop shuts the node down, waits for its goroutines to finish, and closes the
// Persister. Persisted data is kept. Stop is idempotent.
func (n *Node) Stop() error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil
	}
	n.stopped = true
	n.cancel()
	n.cancelLeaderLocked()
	n.failWaitersLocked(ErrStopped)
	n.mu.Unlock()

	n.wg.Wait()
	return n.cfg.Persister.Close()
}

// goLocked runs fn on a tracked goroutine. Caller holds mu. Checking stopped
// under the lock guarantees wg.Add never races with wg.Wait in Stop.
func (n *Node) goLocked(fn func()) {
	if n.stopped {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		fn()
	}()
}

// Status is a snapshot of a node's state, for tests and monitoring.
type Status struct {
	ID           NodeID
	Role         Role
	Term         uint64
	Leader       NodeID // best guess of the current leader, "" if unknown
	CommitIndex  uint64
	LastApplied  uint64
	LastLogIndex uint64
	// LeaderReady is true on a leader whose state machine has caught up to the
	// no-op entry of its own term; before that it may be serving stale data.
	LeaderReady bool
	Failed      error
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:           n.cfg.ID,
		Role:         n.role,
		Term:         n.currentTerm,
		Leader:       n.leaderID,
		CommitIndex:  n.commitIndex,
		LastApplied:  n.lastApplied,
		LastLogIndex: n.log.lastIndex(),
		LeaderReady:  n.role == Leader && n.noopIndex > 0 && n.lastApplied >= n.noopIndex,
		Failed:       n.failed,
	}
}

// checkLiveLocked returns an error if the node must not answer RPCs.
func (n *Node) checkLiveLocked() error {
	if n.stopped {
		return ErrStopped
	}
	if n.failed != nil {
		return fmt.Errorf("%w: %v", ErrNodeFailed, n.failed)
	}
	return nil
}

// failLocked takes the node out of service after an error it cannot recover
// from. Staying silent is always safe in Raft: a node that stops answering looks
// like a crashed node, which the protocol already tolerates.
func (n *Node) failLocked(err error) {
	if n.failed != nil {
		return
	}
	n.failed = err
	n.setRoleLocked(Follower)
	n.cancelLeaderLocked()
	n.failWaitersLocked(fmt.Errorf("%w: %v", ErrNodeFailed, err))
}

// persistStateLocked saves the term and vote. It must complete before any reply
// or RPC that depends on the new values is sent.
func (n *Node) persistStateLocked() error {
	return n.cfg.Persister.SaveState(HardState{Term: n.currentTerm, VotedFor: n.votedFor})
}

func (n *Node) setRoleLocked(r Role) {
	if n.role == r {
		return
	}
	n.role = r
	if n.cfg.OnRoleChange != nil {
		n.cfg.OnRoleChange(n.cfg.ID, n.currentTerm, r)
	}
}

// stepDownLocked is the single place that handles "I have seen a term at least
// as new as mine": adopt a newer term (forgetting any vote cast in the old
// one) and become a follower. Every handler and every RPC reply path calls it
// first, which is how we avoid ever acting on a stale term.
func (n *Node) stepDownLocked(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		if err := n.persistStateLocked(); err != nil {
			n.failLocked(err)
			return
		}
	}
	if n.role == Leader {
		n.cancelLeaderLocked()
		n.failWaitersLocked(ErrLeadershipLost)
		n.resetElectionDeadlineLocked() // do not start an election the instant we step down
	}
	n.setRoleLocked(Follower)
}

// electionTimeoutLocked draws a random timeout in [ElectionTimeoutMin,
// ElectionTimeoutMax]. Randomness is what stops nodes from timing out together
// forever and splitting the vote.
func (n *Node) electionTimeoutLocked() time.Duration {
	span := int64(n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin)
	d := n.cfg.ElectionTimeoutMin
	if span > 0 {
		d += time.Duration(n.rng.Int63n(span + 1))
	}
	return d
}

// resetElectionDeadlineLocked starts a fresh random wait.
func (n *Node) resetElectionDeadlineLocked() {
	n.electionDeadline = time.Now().Add(n.electionTimeoutLocked())
}

func (n *Node) cancelLeaderLocked() {
	if n.leaderCancel != nil {
		n.leaderCancel()
		n.leaderCancel = nil
	}
}
