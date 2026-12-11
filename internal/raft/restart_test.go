package raft

import (
	"context"
	"fmt"
	"testing"
)

// submitAll sends cmds through the leader one at a time and returns the ones
// that were acknowledged (applied on the leader).
func (c *testCluster) submitAll(leader NodeID, cmds ...string) []string {
	c.t.Helper()
	var acked []string
	for _, cmd := range cmds {
		ctx, cancel := context.WithTimeout(context.Background(), waitLong)
		_, err := c.node(leader).Submit(ctx, []byte(cmd))
		cancel()
		if err != nil {
			c.t.Fatalf("Submit(%q): %v", cmd, err)
		}
		acked = append(acked, cmd)
	}
	return acked
}

func manyCmds(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}

func TestRestartedFollowerReloadsItsStateAndCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	acked := c.submitAll(leader, manyCmds("before", 6)...)
	c.waitApplied(c.status(leader).LastLogIndex)

	victim := without(c.ids, leader)[0]
	before := c.status(victim)
	c.crash(victim)

	// While it is down, the cluster moves on.
	more := c.submitAll(leader, manyCmds("while-down", 4)...)

	node := c.create(victim) // not started yet: look at what it remembered
	st := node.Status()
	if st.Term < before.Term {
		t.Errorf("term went backwards across the restart: %d -> %d", before.Term, st.Term)
	}
	// At least what it had: a new election between our two reads can legitimately
	// have added a no-op entry, but nothing may be lost.
	if st.LastLogIndex < before.LastLogIndex {
		t.Errorf("restarted node has %d log entries, had %d", st.LastLogIndex, before.LastLogIndex)
	}
	if st.CommitIndex != 0 || st.LastApplied != 0 {
		t.Errorf("commit index %d, last applied %d: volatile state must restart at 0", st.CommitIndex, st.LastApplied)
	}
	node.Start()

	want := append(append([]string{}, acked...), more...)
	eventually(t, waitLong, "the restarted node to apply everything", func() bool {
		return fmt.Sprint(cmdsOf(c.smOf(victim).snapshot())) == fmt.Sprint(want)
	})
	c.waitLogsEqual()
}

func TestRestartedLeaderRejoinsAsFollower(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForAgreement()
	acked := c.submitAll(old, manyCmds("x", 5)...)

	c.crash(old)
	rest := without(c.ids, old)
	newLeader := c.waitForLeader(rest...)
	c.submitAll(newLeader, "after-failover")

	c.start(old)
	c.waitForAgreement()
	if st := c.status(old); st.Role != Follower {
		t.Errorf("restarted old leader is a %v, want follower", st.Role)
	}
	c.waitLogsEqual()
	eventually(t, waitLong, "the old leader's state machine to catch up", func() bool {
		return len(c.smOf(old).snapshot()) == len(acked)+1
	})
}

// Never regress the term: a node that restarts mid-election must not forget the
// terms it already took part in.
func TestRestartDoesNotLoseTermsOrVotes(t *testing.T) {
	c := newCluster(t, 3)
	c.waitForAgreement()
	for _, id := range c.ids {
		before := c.status(id).Term
		c.crash(id)
		node := c.create(id)
		if got := node.Status().Term; got < before {
			t.Errorf("%s: term %d -> %d across a restart", id, before, got)
		}
		node.Start()
		c.waitForLeader()
	}
	c.checkElectionSafety()
}

// ---- the full-cluster restart (required by AGENTS.md) ----
//
// Every node goes down at once and comes back with only what was on disk. There
// is no leader to say what is committed, so this walks through the sequence in
// docs/raft-plan.md section 2.
func TestFullClusterRestart(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d nodes", size), func(t *testing.T) {
			c := newCluster(t, size)
			leader := c.waitForAgreement()
			acked := c.submitAll(leader, manyCmds("acked", 20)...)
			oldLast := c.status(leader).LastLogIndex
			c.waitApplied(oldLast)
			oldTerm := c.status(leader).Term

			for _, id := range c.ids {
				c.crash(id)
			}
			nodes := map[NodeID]*Node{}
			for _, id := range c.ids {
				nodes[id] = c.create(id) // created, not started: no election can happen yet
			}

			// 1. Before any election: all the entries are on disk, but nobody can
			// tell which are committed. Nothing is applied or acknowledged.
			for id, n := range nodes {
				st := n.Status()
				if st.LastLogIndex < oldLast {
					t.Errorf("%s remembers only %d of %d log entries", id, st.LastLogIndex, oldLast)
				}
				if st.CommitIndex != 0 || st.LastApplied != 0 || st.Role != Follower {
					t.Errorf("%s right after restart: %+v, want follower with commit index 0 and nothing applied", id, st)
				}
				if st.Term < oldTerm {
					t.Errorf("%s forgot its term: %d < %d", id, st.Term, oldTerm)
				}
				if n := len(c.smOf(id).snapshot()); n != 0 {
					t.Errorf("%s applied %d commands before any commit index was known", id, n)
				}
			}

			// 2. An election happens. The winner must hold every acknowledged entry.
			for _, n := range nodes {
				n.Start()
			}
			newLeader := c.waitForLeader()
			if c.status(newLeader).Term <= oldTerm {
				t.Errorf("new leader's term %d should exceed the old term %d", c.status(newLeader).Term, oldTerm)
			}
			if got := c.status(newLeader).LastLogIndex; got < oldLast {
				t.Errorf("new leader has only %d entries", got)
			}

			// 3. Its no-op commits, which commits all the old entries with it.
			ln := c.node(newLeader)
			ln.mu.Lock()
			noop := ln.noopIndex
			ln.mu.Unlock()
			if noop <= oldLast {
				t.Errorf("no-op index %d should be past the old log", noop)
			}
			c.waitCommitted(noop)

			// 4. Every node's state machine converges: all acknowledged commands
			// were replayed, in order, exactly once.
			c.waitApplied(noop)
			for _, id := range c.ids {
				if got := cmdsOf(c.smOf(id).snapshot()); fmt.Sprint(got) != fmt.Sprint(acked) {
					t.Errorf("%s applied %v, want the %d acknowledged commands in order", id, got, len(acked))
				}
			}

			// 5. The leader is ready only once its own no-op is applied.
			eventually(t, waitLong, "the leader to report ready", func() bool { return c.status(newLeader).LeaderReady })
			c.checkLogMatching()
		})
	}
}

func TestFullRestartWithOnlyAMajorityBack(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitForAgreement()
	acked := c.submitAll(leader, manyCmds("acked", 8)...)
	c.waitApplied(c.status(leader).LastLogIndex)
	for _, id := range c.ids {
		c.crash(id)
	}

	back := c.ids[:3] // 3 of 5 return
	for _, id := range back {
		c.start(id)
	}
	newLeader := c.waitForLeader(back...)
	more := c.submitAll(newLeader, "after-restart")
	want := append(append([]string{}, acked...), more...)
	eventually(t, waitLong, "the returned nodes to apply everything", func() bool {
		for _, id := range back {
			if fmt.Sprint(cmdsOf(c.smOf(id).snapshot())) != fmt.Sprint(want) {
				return false
			}
		}
		return true
	})

	// The other two return later and catch up.
	for _, id := range c.ids[3:] {
		c.start(id)
	}
	c.waitLogsEqual()
}

func TestFullRestartWithOnlyAMinorityBackMakesNoProgressAndLosesNothing(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitForAgreement()
	acked := c.submitAll(leader, manyCmds("acked", 8)...)
	c.waitApplied(c.status(leader).LastLogIndex)
	for _, id := range c.ids {
		c.crash(id)
	}

	minority := c.ids[:2]
	for _, id := range minority {
		c.start(id)
	}
	consistently(t, 6*testElectionMax, "no leader without a majority", func() bool {
		for _, id := range minority {
			if c.status(id).Role == Leader {
				return false
			}
		}
		return true
	})
	for _, id := range minority {
		if n := len(c.smOf(id).snapshot()); n != 0 {
			t.Errorf("%s applied %d entries without any known commit index", id, n)
		}
	}

	for _, id := range c.ids[2:] {
		c.start(id)
	}
	c.waitForAgreement()
	eventually(t, waitLong, "every node to apply every acknowledged command", func() bool {
		for _, id := range c.ids {
			if fmt.Sprint(cmdsOf(c.smOf(id).snapshot())) != fmt.Sprint(acked) {
				return false
			}
		}
		return true
	})
}

// Restarting every node repeatedly, with writes in between, never loses an
// acknowledged write.
func TestRepeatedFullRestartsKeepEveryAcknowledgedWrite(t *testing.T) {
	c := newCluster(t, 3)
	var acked []string
	for round := 0; round < 3; round++ {
		leader := c.waitForLeader()
		acked = append(acked, c.submitAll(leader, manyCmds(fmt.Sprintf("round%d", round), 5)...)...)
		c.waitApplied(c.status(leader).LastLogIndex)
		for _, id := range c.ids {
			c.crash(id)
		}
		for _, id := range c.ids {
			c.start(id)
		}
	}
	c.waitForLeader()
	eventually(t, waitLong, "all rounds to be replayed everywhere", func() bool {
		for _, id := range c.ids {
			if fmt.Sprint(cmdsOf(c.smOf(id).snapshot())) != fmt.Sprint(acked) {
				return false
			}
		}
		return true
	})
}
