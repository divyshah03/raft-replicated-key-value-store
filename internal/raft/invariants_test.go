package raft

import (
	"bytes"
	"fmt"
	"testing"
)

// nodeSnap is a consistent snapshot of one node, taken under its lock.
type nodeSnap struct {
	id          NodeID
	term        uint64
	role        Role
	commitIndex uint64
	log         []Entry
}

func snapshotOf(n *Node) nodeSnap {
	n.mu.Lock()
	defer n.mu.Unlock()
	return nodeSnap{
		id: n.cfg.ID, term: n.currentTerm, role: n.role,
		commitIndex: n.commitIndex, log: n.log.from(1, 0),
	}
}

// invariantChecker watches snapshots of nodes over time and reports violations
// of Raft's safety properties that a single snapshot cannot reveal.
//
//   - Committed entries never change: once any node has reported an entry as
//     committed, no node may ever report a different entry at that index.
//   - Leader completeness: a leader's log contains every entry committed in an
//     earlier term.
//   - Leader append-only: within one term a leader never removes or rewrites
//     its own entries.
//
// (Election safety, log matching and state machine safety are checked by the
// cluster harness.) Not safe for concurrent use; call it from one goroutine.
type invariantChecker struct {
	committed map[uint64]Entry
	leaders   map[NodeID]leaderView
}

type leaderView struct {
	term uint64
	log  []Entry
}

func newInvariantChecker() *invariantChecker {
	return &invariantChecker{committed: map[uint64]Entry{}, leaders: map[NodeID]leaderView{}}
}

func sameEntry(a, b Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && bytes.Equal(a.Command, b.Command)
}

// observe records a snapshot and returns any violations it reveals.
func (ic *invariantChecker) observe(s nodeSnap) []string {
	var bad []string

	for i := uint64(1); i <= s.commitIndex && i <= uint64(len(s.log)); i++ {
		e := s.log[i-1]
		if prev, ok := ic.committed[i]; ok {
			if !sameEntry(prev, e) {
				bad = append(bad, fmt.Sprintf("%s reports committed index %d as (term %d, %q) but another report had (term %d, %q)",
					s.id, i, e.Term, e.Command, prev.Term, prev.Command))
			}
		} else {
			ic.committed[i] = e
		}
	}

	if s.role == Leader {
		for idx, e := range ic.committed {
			if e.Term >= s.term {
				continue
			}
			if idx > uint64(len(s.log)) || s.log[idx-1].Term != e.Term {
				bad = append(bad, fmt.Sprintf("LEADER COMPLETENESS: leader %s of term %d lacks entry %d (term %d) that was committed earlier",
					s.id, s.term, idx, e.Term))
			}
		}
		if prev, ok := ic.leaders[s.id]; ok && prev.term == s.term {
			if len(s.log) < len(prev.log) || !sameEntries(s.log[:len(prev.log)], prev.log) {
				bad = append(bad, fmt.Sprintf("LEADER APPEND-ONLY: leader %s changed its own log within term %d", s.id, s.term))
			}
		}
		ic.leaders[s.id] = leaderView{term: s.term, log: s.log}
	}
	return bad
}

// The checker is only worth running if it can fail. These feed it deliberately
// broken histories.
func TestInvariantCheckerDetectsViolations(t *testing.T) {
	good := mkLog(1, 1, 2)

	t.Run("healthy history passes", func(t *testing.T) {
		ic := newInvariantChecker()
		for _, s := range []nodeSnap{
			{id: "a", term: 2, role: Leader, commitIndex: 3, log: good},
			{id: "b", term: 2, role: Follower, commitIndex: 2, log: good},
			{id: "c", term: 2, role: Follower, commitIndex: 3, log: good},
		} {
			if bad := ic.observe(s); len(bad) != 0 {
				t.Fatalf("false alarm: %v", bad)
			}
		}
	})

	t.Run("a committed entry changes", func(t *testing.T) {
		ic := newInvariantChecker()
		ic.observe(nodeSnap{id: "a", term: 2, role: Follower, commitIndex: 3, log: good})
		other := mkLog(1, 1, 3) // index 3 has a different term and command
		if bad := ic.observe(nodeSnap{id: "b", term: 3, role: Follower, commitIndex: 3, log: other}); len(bad) == 0 {
			t.Fatal("a rewritten committed entry went unnoticed")
		}
	})

	t.Run("a new leader is missing a committed entry", func(t *testing.T) {
		ic := newInvariantChecker()
		ic.observe(nodeSnap{id: "a", term: 2, role: Follower, commitIndex: 3, log: good})
		short := mkLog(1, 1) // leader of term 5 never got entry 3
		if bad := ic.observe(nodeSnap{id: "b", term: 5, role: Leader, commitIndex: 0, log: short}); len(bad) == 0 {
			t.Fatal("a leader without a committed entry went unnoticed")
		}
	})

	t.Run("a leader rewrites its own log", func(t *testing.T) {
		ic := newInvariantChecker()
		ic.observe(nodeSnap{id: "a", term: 4, role: Leader, log: mkLog(1, 1, 4)})
		if bad := ic.observe(nodeSnap{id: "a", term: 4, role: Leader, log: mkLog(1, 1)}); len(bad) == 0 {
			t.Fatal("a leader that truncated its log in the same term went unnoticed")
		}
	})

	t.Run("a leader legitimately grows its log", func(t *testing.T) {
		ic := newInvariantChecker()
		ic.observe(nodeSnap{id: "a", term: 4, role: Leader, log: mkLog(1, 1, 4)})
		if bad := ic.observe(nodeSnap{id: "a", term: 4, role: Leader, log: mkLog(1, 1, 4, 4)}); len(bad) != 0 {
			t.Fatalf("false alarm: %v", bad)
		}
	})
}
