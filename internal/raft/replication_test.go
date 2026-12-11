package raft

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// ---- whole-cluster replication ----

func TestProposeReplicatesToEveryNode(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()

	var last uint64
	for i := 0; i < 5; i++ {
		last = c.propose(leader, fmt.Sprintf("cmd-%d", i))
	}
	c.waitCommitted(last)
	log := c.waitLogsEqual()

	// The leader's no-op, then our five commands, in order.
	if len(log) != 6 || len(log[0].Command) != 0 {
		t.Fatalf("log = %v, want a no-op followed by 5 commands", log)
	}
	for i := 0; i < 5; i++ {
		if got := string(log[i+1].Command); got != fmt.Sprintf("cmd-%d", i) {
			t.Errorf("entry %d = %q", i+2, got)
		}
	}
	c.checkLogMatching()
}

func TestProposeOnFollowerIsRefusedWithLeaderHint(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	follower := without(c.ids, leader)[0]

	eventually(t, waitLong, "the follower to learn who the leader is", func() bool {
		return c.status(follower).Leader == leader
	})
	_, _, err := c.node(follower).Propose([]byte("x"))
	var nl *NotLeaderError
	if !errors.As(err, &nl) || nl.Leader != leader || !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want NotLeaderError pointing at %s", err, leader)
	}
}

func TestProposeRejectsEmptyCommand(t *testing.T) {
	c := newCluster(t, 1)
	leader := c.waitForLeader()
	if _, _, err := c.node(leader).Propose(nil); !errors.Is(err, ErrEmptyCommand) {
		t.Fatalf("err = %v, want ErrEmptyCommand", err)
	}
}

func TestSingleNodeClusterCommitsImmediately(t *testing.T) {
	c := newCluster(t, 1)
	leader := c.waitForLeader()
	idx := c.propose(leader, "solo")
	c.waitCommitted(idx)
}

func TestManyEntriesSpanSeveralBatches(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	var last uint64
	for i := 0; i < 3*maxBatch+10; i++ {
		last = c.propose(leader, fmt.Sprintf("cmd-%d", i))
	}
	c.waitCommitted(last)
	if log := c.waitLogsEqual(); uint64(len(log)) != last {
		t.Fatalf("log has %d entries, want %d", len(log), last)
	}
}

func TestFollowerCatchesUpAfterBeingOffline(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	lagging := without(c.ids, leader)[0]
	others := without(c.ids, lagging)

	c.net.Disconnect(lagging)
	var last uint64
	for i := 0; i < 20; i++ {
		last = c.propose(leader, fmt.Sprintf("cmd-%d", i))
	}
	c.waitCommitted(last, others...) // still a majority without it
	if got := c.status(lagging).LastLogIndex; got >= last {
		t.Fatalf("the disconnected node somehow has %d entries", got)
	}

	c.net.Connect(lagging)
	c.waitCommitted(last)
	c.waitLogsEqual()
	c.checkLogMatching()
}

func TestCommitNeedsAMajority(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitForAgreement()
	c.waitCommitted(1) // the election no-op

	followers := without(c.ids, leader)
	// Two of five followers down: leader plus two followers is still a majority.
	c.net.Disconnect(followers[0])
	c.net.Disconnect(followers[1])
	idx := c.propose(leader, "with-majority")
	c.waitCommitted(idx, leader, followers[2], followers[3])

	// Three of five followers down: only two nodes reachable, so no commit.
	c.net.Disconnect(followers[2])
	stuck := c.propose(leader, "without-majority")
	consistently(t, 8*testHeartbeat, "the leader commits nothing without a majority", func() bool {
		return c.status(leader).CommitIndex < stuck
	})

	c.net.Connect(followers[2])
	c.waitCommitted(stuck, leader, followers[2], followers[3])
}

// An entry replicated to a majority before the leader crashes is committed
// somewhere, so every future leader must have it.
func TestCommittedEntrySurvivesLeaderCrashes(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitForAgreement()
	idx := c.propose(leader, "precious")
	c.waitCommitted(idx, leader)

	for crashes := 0; crashes < 2; crashes++ { // a majority (3 of 5) always remains
		c.crash(leader)
		rest := without(c.running())
		_ = rest
		leader = c.waitForLeader()
		if got := string(c.logOf(leader)[idx-1].Command); got != "precious" {
			t.Fatalf("after %d leader crashes, the new leader %s lost the committed entry (has %q at index %d)", crashes+1, leader, got, idx)
		}
	}
	newIdx := c.propose(leader, "after")
	c.waitCommitted(newIdx)
	log := c.waitLogsEqual()
	if string(log[idx-1].Command) != "precious" {
		t.Fatalf("committed entry missing from the final log: %v", log)
	}
	c.checkLogMatching()
}

// A leader cut off from the majority can accept proposals but never commit
// them, and when it rejoins its uncommitted entries are overwritten.
func TestMinorityLeaderCannotCommitAndIsOverwritten(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForAgreement()
	c.waitCommitted(1)
	majority := without(c.ids, old)
	c.net.Partition([]NodeID{old}, majority)

	// The stranded leader still believes it leads, so it accepts these.
	x1 := c.propose(old, "stranded-1")
	c.propose(old, "stranded-2")
	consistently(t, 10*testHeartbeat, "the stranded leader commits nothing", func() bool {
		return c.status(old).CommitIndex < x1
	})

	newLeader := c.waitForLeader(majority...)
	y := c.propose(newLeader, "real")
	c.waitCommitted(y, majority...)

	c.net.Heal()
	c.waitCommitted(y)
	log := c.waitLogsEqual()
	for _, e := range log {
		if s := string(e.Command); s == "stranded-1" || s == "stranded-2" {
			t.Fatalf("uncommitted entry %q survived: %v", s, log)
		}
	}
	if c.status(old).Role == Leader {
		t.Error("the old leader should have stepped down")
	}
	c.checkLogMatching()
}

// An entry that reached only a minority and then lost its leader may be
// discarded, and must never have been reported committed.
func TestEntryOnMinorityOnlyIsNeverCommitted(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	c.waitCommitted(1)
	followers := without(c.ids, leader)

	c.net.Partition([]NodeID{leader}, followers)
	lost := c.propose(leader, "never-committed")
	c.crash(leader)
	c.net.Heal()

	newLeader := c.waitForLeader(followers...)
	next := c.propose(newLeader, "next")
	c.waitCommitted(next, followers...)
	for _, id := range followers {
		for _, e := range c.logOf(id) {
			if string(e.Command) == "never-committed" {
				t.Fatalf("%s has the entry that only the dead leader had (index %d)", id, lost)
			}
		}
	}
}

// ---- Figure 7: followers whose logs diverge from the leader's ----

func TestDivergentFollowerLogsAreRepaired(t *testing.T) {
	leaderLog := mkLog(1, 1, 1, 4, 4, 5, 5, 6, 6, 6)
	persisted := map[NodeID]persistedNode{
		"n1": {7, leaderLog},                                 // leader, will be in term 8
		"n2": {7, mkLog(1, 1, 1, 4, 4, 5, 5, 6, 6)},          // (a) missing an entry
		"n3": {7, mkLog(1, 1, 1, 4)},                         // (b) missing many entries
		"n4": {7, mkLog(1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6)},    // (c) one extra uncommitted entry
		"n5": {7, mkLog(1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7)}, // (d) extra entries from term 7
		"n6": {7, mkLog(1, 1, 1, 4, 4, 4, 4)},                // (e) a different branch since term 4
		"n7": {7, mkLog(1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3)},    // (f) a different branch since term 2
	}
	c := newClusterWith(t, 7, clusterOpts{
		persisted: persisted,
		// Make n1 time out first by a wide margin so it is the leader, as in the
		// paper's figure. The others would never have voted for it only if their
		// logs were newer (n4 and n5 refuse); n1 still gets a majority from the rest.
		tweak: func(id NodeID, cfg *Config) {
			if id == "n1" {
				cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = testElectionMin, testElectionMin+10*time.Millisecond
			} else {
				cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = 5*time.Second, 6*time.Second
			}
		},
	})
	if leader := c.waitForLeader(); leader != "n1" {
		t.Fatalf("leader = %s, want n1", leader)
	}

	want := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 8} // the leader's log plus its term-8 no-op
	eventually(t, waitLong, "every follower's log to match the leader's", func() bool {
		for _, id := range c.ids {
			got := termsOf(c.logOf(id))
			if fmt.Sprint(got) != fmt.Sprint(want) {
				return false
			}
		}
		return true
	})
	log := c.waitLogsEqual()
	c.waitCommitted(uint64(len(log)))
	c.checkLogMatching()
}

// ---- Figure 8: committing entries from an earlier term ----

func newBareNodeOf(t *testing.T, size int, p Persister) *Node {
	t.Helper()
	ids := nodeIDs(size)
	n, err := NewNode(Config{
		ID: "n1", Peers: ids, Persister: p, Transport: NewMemNetwork(1).Endpoint("n1"),
		ElectionTimeoutMin: testElectionMin, ElectionTimeoutMax: testElectionMax,
		HeartbeatInterval: testHeartbeat, RPCTimeout: testRPCTimeout, Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop() })
	return n
}

func TestLeaderDoesNotCommitOldTermEntryByCountingReplicas(t *testing.T) {
	// Log: index 1 (term 1), index 2 (term 2, left over from an earlier leader),
	// index 3 (term 4: this leader's no-op). Five nodes, so a majority is 3.
	p := NewMemoryPersister()
	_ = p.Append(mkLog(1, 2, 4))
	n := newBareNodeOf(t, 5, p)

	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm = 4
	n.role = Leader
	setMatch := func(m2, m3 uint64) {
		n.matchIndex = map[NodeID]uint64{"n2": m2, "n3": m3, "n4": 0, "n5": 0}
		n.advanceCommitLocked()
	}

	// The term-2 entry is on three nodes (n1, n2, n3), a majority, yet it must
	// not be committed: a future leader could still overwrite it.
	setMatch(2, 2)
	if n.commitIndex != 0 {
		t.Fatalf("commit index = %d: an old-term entry was committed by counting replicas", n.commitIndex)
	}
	setMatch(3, 2) // the no-op is on only two nodes so far
	if n.commitIndex != 0 {
		t.Fatalf("commit index = %d, want 0 until the current-term entry is on a majority", n.commitIndex)
	}
	// Once the no-op (current term) is on a majority, it commits, and everything
	// before it with it.
	setMatch(3, 3)
	if n.commitIndex != 3 {
		t.Fatalf("commit index = %d, want 3", n.commitIndex)
	}
	n.setCommitIndexLocked(1) // the commit index never moves backwards
	if n.commitIndex != 3 {
		t.Fatalf("commit index moved backwards to %d", n.commitIndex)
	}
}

// ---- follower handler: the receiving side of AppendEntries ----

func followerWith(t *testing.T, terms ...uint64) (*Node, *MemoryPersister) {
	t.Helper()
	p := NewMemoryPersister()
	_ = p.SaveState(HardState{Term: 1})
	_ = p.Append(mkLog(terms...))
	return newBareNode(t, p), p
}

func appendEntries(t *testing.T, n *Node, args AppendEntriesArgs) AppendEntriesReply {
	t.Helper()
	if args.Term == 0 {
		args.Term = 1
	}
	if args.LeaderID == "" {
		args.LeaderID = "n2"
	}
	reply, err := n.HandleAppendEntries(args)
	if err != nil {
		t.Fatalf("HandleAppendEntries: %v", err)
	}
	return reply
}

func TestFollowerAppendsToEmptyLog(t *testing.T) {
	n, p := followerWith(t)
	reply := appendEntries(t, n, AppendEntriesArgs{Entries: mkLog(1, 1), LeaderCommit: 1})
	if !reply.Success || reply.LastIndex != 2 {
		t.Fatalf("reply = %+v", reply)
	}
	if st := n.Status(); st.LastLogIndex != 2 || st.CommitIndex != 1 {
		t.Fatalf("status = %+v, want 2 entries and commit index 1", st)
	}
	if _, saved, _ := p.Load(); len(saved) != 2 {
		t.Errorf("persister holds %d entries, want 2", len(saved))
	}
}

func TestFollowerRefusesWhenPrevEntryIsMissingOrDiffers(t *testing.T) {
	n, _ := followerWith(t, 1, 1, 1)

	reply := appendEntries(t, n, AppendEntriesArgs{PrevLogIndex: 5, PrevLogTerm: 1, Entries: mkLog(1, 1, 1, 1, 1, 1)[5:]})
	if reply.Success || reply.LastIndex != 3 {
		t.Errorf("prev index past our log: reply = %+v, want refusal with hint 3", reply)
	}
	reply = appendEntries(t, n, AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 2})
	if reply.Success || reply.LastIndex != 2 {
		t.Errorf("prev term differs: reply = %+v, want refusal with hint 2", reply)
	}
	if n.Status().LastLogIndex != 3 {
		t.Error("a refused AppendEntries changed the log")
	}
}

func TestFollowerReplacesConflictingSuffix(t *testing.T) {
	n, p := followerWith(t, 1, 1, 1)
	leader := mkLog(1, 2, 2) // agrees at index 1, differs from index 2 on
	reply := appendEntries(t, n, AppendEntriesArgs{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: leader[1:]})
	if !reply.Success {
		t.Fatalf("reply = %+v", reply)
	}
	_, saved, _ := p.Load()
	if !sameEntries(saved, leader) {
		t.Fatalf("persisted log = %v, want %v", saved, leader)
	}
}

// A delayed or duplicated message must not cut off entries that came later,
// and must not move the commit index backwards.
func TestDelayedAndDuplicateAppendEntriesAreHarmless(t *testing.T) {
	n, _ := followerWith(t)
	full := mkLog(1, 1, 1, 1, 1)
	appendEntries(t, n, AppendEntriesArgs{Entries: full, LeaderCommit: 5})

	// The same messages arrive again, plus an older, shorter one with an older
	// commit index.
	appendEntries(t, n, AppendEntriesArgs{Entries: full, LeaderCommit: 5})
	reply := appendEntries(t, n, AppendEntriesArgs{Entries: full[:2], LeaderCommit: 2})
	if !reply.Success {
		t.Fatalf("reply = %+v", reply)
	}
	if st := n.Status(); st.LastLogIndex != 5 {
		t.Errorf("a delayed message truncated the log to %d entries, want 5", st.LastLogIndex)
	}
	if st := n.Status(); st.CommitIndex != 5 {
		t.Errorf("commit index moved backwards to %d, want 5", st.CommitIndex)
	}
}

// Our log may hold entries the leader has not yet checked, so the commit index
// may only advance as far as the entries this message actually vouches for.
func TestFollowerCommitIndexStopsAtLastNewEntry(t *testing.T) {
	n, _ := followerWith(t, 1, 1, 1, 1, 1)
	appendEntries(t, n, AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: mkLog(1, 1)[1:], LeaderCommit: 100})
	if got := n.Status().CommitIndex; got != 2 {
		t.Fatalf("commit index = %d, want 2 (the last entry in the message), not 5 or 100", got)
	}
	// A heartbeat vouches for nothing beyond its prevLogIndex.
	appendEntries(t, n, AppendEntriesArgs{PrevLogIndex: 4, PrevLogTerm: 1, LeaderCommit: 100})
	if got := n.Status().CommitIndex; got != 4 {
		t.Fatalf("commit index after heartbeat = %d, want 4", got)
	}
}

func TestFollowerNeverOverwritesCommittedEntries(t *testing.T) {
	n, _ := followerWith(t)
	appendEntries(t, n, AppendEntriesArgs{Entries: mkLog(1, 1, 1), LeaderCommit: 3})

	// A leader claiming a different entry at committed index 2 is broken. The
	// node must refuse to follow it, not silently destroy committed data.
	_, err := n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: "n2", PrevLogIndex: 1, PrevLogTerm: 1, Entries: mkLog(1, 2)[1:]})
	if !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("err = %v, want ErrNodeFailed", err)
	}
	if got := n.Status().LastLogIndex; got != 3 {
		t.Errorf("log length = %d: committed entries were removed", got)
	}
}

func TestFollowerRejectsEntriesWithWrongIndex(t *testing.T) {
	n, _ := followerWith(t)
	_, err := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2", Entries: []Entry{{Index: 5, Term: 1, Command: []byte("x")}}})
	if !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("err = %v, want ErrNodeFailed", err)
	}
}

func TestHeartbeatFromOldTermIsRefused(t *testing.T) {
	p := NewMemoryPersister()
	_ = p.SaveState(HardState{Term: 5})
	n := newBareNode(t, p)
	reply, err := n.HandleAppendEntries(AppendEntriesArgs{Term: 4, LeaderID: "n2", Entries: mkLog(4)})
	if err != nil || reply.Success || reply.Term != 5 {
		t.Fatalf("reply = %+v, %v; want refusal with term 5", reply, err)
	}
	if n.Status().LastLogIndex != 0 {
		t.Error("entries from a stale leader were stored")
	}
}

// appendGate blocks Append until released, to prove replies wait for the disk.
type appendGate struct {
	*MemoryPersister
	gate chan struct{}
}

func (g *appendGate) Append(e []Entry) error {
	<-g.gate
	return g.MemoryPersister.Append(e)
}

func TestFollowerRepliesOnlyAfterEntriesAreSaved(t *testing.T) {
	g := &appendGate{MemoryPersister: NewMemoryPersister(), gate: make(chan struct{})}
	n := newBareNode(t, g)

	done := make(chan AppendEntriesReply, 1)
	go func() {
		reply, _ := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2", Entries: mkLog(1)})
		done <- reply
	}()
	select {
	case <-done:
		t.Fatal("replied success before the entries were saved")
	case <-time.After(60 * time.Millisecond):
	}
	close(g.gate)
	select {
	case reply := <-done:
		if !reply.Success {
			t.Error("not successful after saving")
		}
	case <-time.After(waitLong):
		t.Fatal("handler never returned")
	}
}

// ---- leader side ----

type appendFails struct{ *MemoryPersister }

func (appendFails) Append([]Entry) error { return errors.New("disk full") }

func TestLeaderThatCannotSaveRefusesTheProposal(t *testing.T) {
	n := newBareNode(t, appendFails{NewMemoryPersister()})
	n.mu.Lock()
	n.role, n.currentTerm = Leader, 1
	n.mu.Unlock()

	if _, _, err := n.Propose([]byte("x")); !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("err = %v, want ErrNodeFailed", err)
	}
	if got := n.Status().LastLogIndex; got != 0 {
		t.Errorf("an unsaved entry is in the in-memory log (last index %d)", got)
	}
}
