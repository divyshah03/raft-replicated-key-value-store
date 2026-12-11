package raft

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

// maxBatch caps how many entries one AppendEntries carries, so a follower that
// is far behind catches up in several moderate messages.
const maxBatch = 64

var (
	// ErrNotLeader is wrapped by NotLeaderError.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrEmptyCommand: an empty command is how Raft marks its own no-op entries,
	// so clients may not propose one.
	ErrEmptyCommand = errors.New("raft: command must not be empty")
)

// NotLeaderError is returned by Propose on a node that is not the leader.
// Leader is that node's best guess of who is, or "" if it does not know.
type NotLeaderError struct{ Leader NodeID }

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "raft: not the leader (leader unknown)"
	}
	return fmt.Sprintf("raft: not the leader (leader is %s)", e.Leader)
}

func (e *NotLeaderError) Is(target error) bool { return target == ErrNotLeader }

// Propose appends a command to the leader's log and starts replicating it. It
// returns as soon as the entry is in the leader's (durable) log: success means
// "accepted", not "committed". The entry is committed once a majority has it.
// Use Submit to wait for the outcome.
func (n *Node) Propose(command []byte) (index, term uint64, err error) {
	index, term, _, err = n.propose(command, false)
	return index, term, err
}

func (n *Node) propose(command []byte, wait bool) (index, term uint64, done <-chan proposeResult, err error) {
	if len(command) == 0 {
		return 0, 0, nil, ErrEmptyCommand
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.checkLiveLocked(); err != nil {
		return 0, 0, nil, err
	}
	if n.role != Leader {
		return 0, 0, nil, &NotLeaderError{Leader: n.leaderID}
	}

	e := Entry{Index: n.log.lastIndex() + 1, Term: n.currentTerm, Command: append([]byte(nil), command...)}
	// Durable first, then visible in memory: lastIndex (which the leader counts
	// toward a majority) never includes an entry that is not safely on disk.
	if err := n.cfg.Persister.Append([]Entry{e}); err != nil {
		n.failLocked(err)
		return 0, 0, nil, n.checkLiveLocked()
	}
	if err := n.log.append([]Entry{e}); err != nil {
		n.failLocked(err)
		return 0, 0, nil, n.checkLiveLocked()
	}
	if wait {
		w := &waiter{term: e.Term, ch: make(chan proposeResult, 1)}
		n.waiters[e.Index] = w
		done = w.ch
	}
	n.advanceCommitLocked() // completes the job in a cluster of one
	n.kickAllLocked()
	return e.Index, e.Term, done, nil
}

// kickAllLocked wakes every replicator so new entries or a new commit index go
// out now instead of at the next heartbeat.
func (n *Node) kickAllLocked() {
	for _, ch := range n.kick {
		select {
		case ch <- struct{}{}:
		default: // already pending
		}
	}
}

// replicate is the loop a leader runs for one follower. It sends an
// AppendEntries, then either goes again at once (the follower is behind or we
// are still finding where the logs diverge) or waits for the heartbeat interval
// or a nudge. Each follower has its own loop and only one request in flight.
func (n *Node) replicate(ctx context.Context, peer NodeID, term uint64) {
	n.mu.Lock()
	kick := n.kick[peer]
	n.mu.Unlock()
	for {
		if more := n.sendAppendEntries(ctx, peer, term); more && ctx.Err() == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-kick:
		case <-time.After(n.cfg.HeartbeatInterval):
		}
	}
}

// sendAppendEntries sends one AppendEntries to peer and processes the reply. It
// reports whether there is immediately more to send.
func (n *Node) sendAppendEntries(ctx context.Context, peer NodeID, term uint64) (more bool) {
	n.mu.Lock()
	if n.checkLiveLocked() != nil || n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return false
	}
	next := n.nextIndex[peer]
	prevIndex := next - 1
	prevTerm, _ := n.log.termAt(prevIndex) // prevIndex <= lastIndex always holds for a leader
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      n.log.from(next, maxBatch),
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	rpcCtx, cancel := context.WithTimeout(ctx, n.cfg.rpcTimeout())
	defer cancel()
	reply, err := n.cfg.Transport.AppendEntries(rpcCtx, peer, args)
	if err != nil {
		return false // lost message or dead peer: try again at the next heartbeat
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	// The reply may be late. If we are no longer the leader of the term that
	// sent the request, it says nothing about the current situation.
	if n.checkLiveLocked() != nil || n.role != Leader || n.currentTerm != term {
		return false
	}
	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return false
	}

	if reply.Success {
		// Use the request we SENT, not our current last index: the log may have
		// grown while the request was in flight.
		matched := args.PrevLogIndex + uint64(len(args.Entries))
		if matched > n.matchIndex[peer] {
			n.matchIndex[peer] = matched
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitLocked()
		return n.nextIndex[peer] <= n.log.lastIndex()
	}

	// The follower's log does not contain our prevLogIndex entry. Back up using
	// its hint, but never below 1, and retry at once if that moved us.
	newNext := next - 1
	if hint := reply.LastIndex + 1; hint < newNext {
		newNext = hint
	}
	if newNext < 1 {
		newNext = 1
	}
	n.nextIndex[peer] = newNext
	return newNext != next
}

// advanceCommitLocked moves commitIndex forward as far as a majority allows.
func (n *Node) advanceCommitLocked() {
	if n.role != Leader {
		return
	}
	// The majority-replicated index is the quorum-th largest of everyone's
	// match index (the leader itself always matches its own last entry).
	match := []uint64{n.log.lastIndex()}
	for _, p := range n.others {
		match = append(match, n.matchIndex[p])
	}
	sort.Slice(match, func(i, j int) bool { return match[i] > match[j] })
	candidate := match[n.cfg.quorum()-1]

	if candidate <= n.commitIndex {
		return
	}
	// Figure 8: only an entry from the leader's OWN term may be committed by
	// counting replicas. An older entry on a majority can still be overwritten by
	// a future leader. It becomes committed indirectly when a later entry of our
	// term (the no-op appended at election) commits on top of it.
	if term, ok := n.log.termAt(candidate); !ok || term != n.currentTerm {
		return
	}
	n.setCommitIndexLocked(candidate)
	n.kickAllLocked() // let followers learn the new commit index promptly
}

func (n *Node) setCommitIndexLocked(i uint64) {
	if i > n.commitIndex {
		n.commitIndex = i
		n.kickApplierLocked()
	}
}

// kickApplierLocked tells the applier there may be new committed entries.
func (n *Node) kickApplierLocked() {
	select {
	case n.applyKick <- struct{}{}:
	default: // a wakeup is already pending
	}
}

// HandleAppendEntries is the receiving side of AppendEntries (Figure 2).
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) (AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.checkLiveLocked(); err != nil {
		return AppendEntriesReply{}, err
	}
	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm}, nil
	}
	// A leader of our term, or a newer one, exists: a candidate gives up, and a
	// node in an older term adopts the new term.
	n.stepDownLocked(args.Term)
	if err := n.checkLiveLocked(); err != nil {
		return AppendEntriesReply{}, err
	}
	n.leaderID = args.LeaderID
	n.resetElectionDeadlineLocked() // only a valid leader's message resets the timer

	// Consistency check: we must already hold the entry just before the new ones,
	// with the same term. If not, refuse and tell the leader how far back to go.
	last := n.log.lastIndex()
	if args.PrevLogIndex > last {
		return AppendEntriesReply{Term: n.currentTerm, LastIndex: last}, nil
	}
	if term, _ := n.log.termAt(args.PrevLogIndex); term != args.PrevLogTerm {
		hint := args.PrevLogIndex - 1 // PrevLogIndex >= 1 here, since index 0 always matches
		return AppendEntriesReply{Term: n.currentTerm, LastIndex: hint}, nil
	}

	if err := n.storeEntriesLocked(args); err != nil {
		n.failLocked(err)
		return AppendEntriesReply{}, n.checkLiveLocked()
	}

	// Learn the commit index, but only up to the last entry this message vouches
	// for. Our log may hold further entries that have not been checked against
	// the leader's yet, so min(leaderCommit, our last index) would be wrong.
	lastNew := args.PrevLogIndex + uint64(len(args.Entries))
	if args.LeaderCommit > n.commitIndex {
		commit := args.LeaderCommit
		if lastNew < commit {
			commit = lastNew
		}
		n.setCommitIndexLocked(commit)
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true, LastIndex: n.log.lastIndex()}, nil
}

// storeEntriesLocked adds the message's entries to our log. An existing entry
// is only removed if it CONFLICTS (same index, different term). Entries we
// already have are left alone, so a delayed or duplicated message can never cut
// off entries that arrived after it.
func (n *Node) storeEntriesLocked(args AppendEntriesArgs) error {
	var fresh []Entry
	truncateAt := uint64(0)
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if e.Index != idx {
			return fmt.Errorf("raft: leader sent entry with index %d at position %d", e.Index, idx)
		}
		if existing, ok := n.log.termAt(idx); ok {
			if existing == e.Term {
				continue // already have exactly this entry
			}
			truncateAt = idx // conflict: ours and everything after it must go
		}
		fresh = args.Entries[i:]
		break
	}

	if truncateAt != 0 {
		if truncateAt <= n.commitIndex {
			// A correct leader never asks us to overwrite a committed entry.
			return fmt.Errorf("raft: leader tried to overwrite committed entry %d (commit index %d)", truncateAt, n.commitIndex)
		}
		if err := n.cfg.Persister.TruncateFrom(truncateAt); err != nil {
			return err
		}
		if err := n.log.truncateFrom(truncateAt); err != nil {
			return err
		}
	}
	if len(fresh) > 0 {
		// Durable before we acknowledge, or a crash could forget entries the
		// leader already counted toward a majority.
		if err := n.cfg.Persister.Append(fresh); err != nil {
			return err
		}
		return n.log.append(fresh)
	}
	return nil
}
