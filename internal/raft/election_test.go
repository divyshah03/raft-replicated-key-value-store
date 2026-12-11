package raft

import (
	"errors"
	"runtime"
	"testing"
	"time"
)

// ---- whole-cluster behavior ----

func TestElectsExactlyOneLeader(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(string(rune('0'+size))+" nodes", func(t *testing.T) {
			c := newCluster(t, size)
			leader := c.waitForAgreement()

			leaders := 0
			for _, id := range c.ids {
				st := c.status(id)
				if st.Role == Leader {
					leaders++
				} else if st.Leader != leader && st.Leader != "" {
					t.Errorf("%s thinks the leader is %s, want %s", id, st.Leader, leader)
				}
			}
			if leaders != 1 {
				t.Fatalf("%d leaders, want 1", leaders)
			}
		})
	}
}

func TestSingleNodeClusterElectsItself(t *testing.T) {
	c := newCluster(t, 1)
	if leader := c.waitForLeader(); leader != "n1" {
		t.Fatalf("leader = %s", leader)
	}
}

// With a healthy leader sending heartbeats, nobody should start an election.
// The election timeout is made much longer than usual here: the test is about
// heartbeats suppressing elections, and a machine starved of CPU for a moment
// can legitimately delay heartbeats past a short timeout.
func TestStableClusterDoesNotReelect(t *testing.T) {
	c := newClusterWith(t, 3, clusterOpts{tweak: func(_ NodeID, cfg *Config) {
		cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = 600*time.Millisecond, 900*time.Millisecond
	}})
	leader := c.waitForAgreement()
	term := c.status(leader).Term

	// Longer than the longest possible election timeout, so a leader that
	// failed to suppress elections would be caught.
	consistently(t, 1500*time.Millisecond, "leader and term stay the same", func() bool {
		l, ok := c.leaderAmong(nil)
		return ok && l == leader && c.status(leader).Term == term
	})
}

func TestLeaderCrashElectsNewLeaderInHigherTerm(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForAgreement()
	oldTerm := c.status(old).Term

	c.crash(old)
	rest := without(c.ids, old)
	newLeader := c.waitForLeader(rest...)
	if newLeader == old {
		t.Fatal("crashed node is still the leader")
	}
	if got := c.status(newLeader).Term; got <= oldTerm {
		t.Fatalf("new leader term %d is not higher than old term %d", got, oldTerm)
	}
	c.checkElectionSafety()
}

// A leader that is cut off but still running keeps believing it is the leader.
// When it comes back, it must notice the higher term and step down.
func TestStaleLeaderStepsDownOnRejoin(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForAgreement()
	c.net.Disconnect(old)

	rest := without(c.ids, old)
	newLeader := c.waitForLeader(rest...)
	if c.status(old).Role != Leader {
		t.Fatal("isolated old leader should still believe it is the leader")
	}

	c.net.Connect(old)
	eventually(t, waitLong, "the old leader to step down and adopt the new term", func() bool {
		st := c.status(old)
		return st.Role == Follower && st.Term == c.status(newLeader).Term
	})
	if got := c.waitForAgreement(); got != newLeader {
		t.Errorf("leader changed to %s after the old leader rejoined, want %s", got, newLeader)
	}
}

func TestIsolatedMinorityNeverBecomesLeader(t *testing.T) {
	for _, tc := range []struct {
		name     string
		size     int
		isolated int // how many nodes are cut off (always a minority)
	}{{"1 of 3", 3, 1}, {"2 of 5", 5, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, tc.size)
			leader := c.waitForAgreement()

			// Cut off followers only, so the majority keeps its leader.
			var minority []NodeID
			for _, id := range c.ids {
				if id != leader && len(minority) < tc.isolated {
					minority = append(minority, id)
				}
			}
			majority := without(c.ids, minority...)
			c.net.Partition(majority, minority)

			startTerm := c.status(minority[0]).Term
			// The isolated nodes time out again and again, burning through terms...
			eventually(t, waitLong, "the isolated node to keep starting elections", func() bool {
				return c.status(minority[0]).Term >= startTerm+2
			})
			// ...but can never win one.
			consistently(t, 5*testElectionMax, "no isolated node becomes leader", func() bool {
				for _, id := range minority {
					if c.status(id).Role == Leader {
						return false
					}
				}
				return true
			})
			if l, ok := c.leaderAmong(majority); !ok || l != leader {
				t.Errorf("the majority lost its leader: %s %v", l, ok)
			}
		})
	}
}

func TestMajoritySideElectsWhileMinoritySideCannot(t *testing.T) {
	c := newCluster(t, 5)
	old := c.waitForAgreement()

	// Put the current leader on the minority side so the majority must elect anew.
	minority := []NodeID{old}
	for _, id := range c.ids {
		if id != old && len(minority) < 2 {
			minority = append(minority, id)
		}
	}
	majority := without(c.ids, minority...)
	c.net.Partition(majority, minority)

	newLeader := c.waitForLeader(majority...)
	if newLeader == old {
		t.Fatal("the new leader is the old leader on the minority side")
	}
	// The minority side may still contain the old leader (it does not know it
	// lost), but its term is stale, so the cluster's real leader is on the majority side.
	if got := c.status(newLeader).Term; got <= c.status(old).Term {
		t.Errorf("majority leader term %d should exceed the stranded old leader's term %d", got, c.status(old).Term)
	}
}

func TestHealAfterPartitionConvergesOnOneLeaderAndTerm(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitForAgreement()

	// Strand two followers. They cannot win, so they keep starting elections and
	// run their terms far ahead of the majority's. Healing then brings a node
	// with a very high term back into a healthy cluster.
	var minority []NodeID
	for _, id := range c.ids {
		if id != leader && len(minority) < 2 {
			minority = append(minority, id)
		}
	}
	c.net.Partition(without(c.ids, minority...), minority)
	eventually(t, waitLong, "the minority's term to pass the majority's", func() bool {
		return c.status(minority[0]).Term >= c.status(leader).Term+2
	})

	c.net.Heal()
	c.waitForAgreement()
	c.checkElectionSafety()
}

func TestStopLeavesNoGoroutinesBehind(t *testing.T) {
	before := runtime.NumGoroutine()
	c := newCluster(t, 3)
	c.waitForAgreement()
	c.stopAll()
	eventually(t, waitLong, "every node goroutine to exit", func() bool {
		return runtime.NumGoroutine() <= before
	})
}

// ---- single-node handler behavior ----

// newBareNode builds a node that is not started and cannot reach any peer, so a
// test can drive its handlers directly.
func newBareNode(t *testing.T, p Persister) *Node {
	t.Helper()
	net := NewMemNetwork(1)
	n, err := NewNode(Config{
		ID:                 "n1",
		Peers:              []NodeID{"n1", "n2", "n3"},
		Persister:          p,
		Transport:          net.Endpoint("n1"),
		ElectionTimeoutMin: testElectionMin,
		ElectionTimeoutMax: testElectionMax,
		HeartbeatInterval:  testHeartbeat,
		RPCTimeout:         testRPCTimeout,
		Seed:               1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop() })
	return n
}

func mustVote(t *testing.T, n *Node, args RequestVoteArgs) RequestVoteReply {
	t.Helper()
	reply, err := n.HandleRequestVote(args)
	if err != nil {
		t.Fatalf("HandleRequestVote: %v", err)
	}
	return reply
}

func TestVoteRefusedForStaleTerm(t *testing.T) {
	p := NewMemoryPersister()
	_ = p.SaveState(HardState{Term: 5})
	n := newBareNode(t, p)

	reply := mustVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "n2"})
	if reply.Granted || reply.Term != 5 {
		t.Fatalf("reply = %+v, want refusal carrying the current term 5", reply)
	}
	ae, err := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "n2"})
	if err != nil || ae.Success || ae.Term != 5 {
		t.Fatalf("AppendEntries from an old term = %+v, %v; want refusal with term 5", ae, err)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	n := newBareNode(t, NewMemoryPersister())
	if r := mustVote(t, n, RequestVoteArgs{Term: 4, CandidateID: "n2"}); !r.Granted {
		t.Fatal("first request in a term should be granted")
	}
	if r := mustVote(t, n, RequestVoteArgs{Term: 4, CandidateID: "n3"}); r.Granted {
		t.Error("a second candidate in the same term must be refused")
	}
	// A retransmitted request from the candidate we already voted for is fine.
	if r := mustVote(t, n, RequestVoteArgs{Term: 4, CandidateID: "n2"}); !r.Granted {
		t.Error("repeating the same candidate's request should still be granted")
	}
	// A new term is a fresh start: the old vote no longer counts.
	if r := mustVote(t, n, RequestVoteArgs{Term: 5, CandidateID: "n3"}); !r.Granted {
		t.Error("a higher term should reset the vote")
	}
}

// The up-to-date rule: compare the term of the last entry first; only if equal,
// compare how long the logs are.
func TestVoteUpToDateRule(t *testing.T) {
	cases := []struct {
		name                string
		lastTerm, lastIndex uint64
		want                bool
	}{
		{"lower last term but a much longer log", 1, 99, false},
		{"same last term, shorter log", 2, 2, false},
		{"same last term, same length", 2, 3, true},
		{"same last term, longer log", 2, 4, true},
		{"higher last term but a shorter log", 3, 1, true},
		{"empty log", 0, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := NewMemoryPersister()
			// Our log: three entries, terms 1, 1, 2.
			_ = p.Append([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}})
			n := newBareNode(t, p)
			reply := mustVote(t, n, RequestVoteArgs{Term: 10, CandidateID: "n2", LastLogTerm: tc.lastTerm, LastLogIndex: tc.lastIndex})
			if reply.Granted != tc.want {
				t.Errorf("granted = %v, want %v", reply.Granted, tc.want)
			}
			// Even a refusal adopts the higher term.
			if reply.Term != 10 {
				t.Errorf("reply term = %d, want 10", reply.Term)
			}
		})
	}
}

// If the vote were not on disk before the reply, a crash could make a node
// vote twice in one term. This restarts a node from its persister to check.
func TestVoteSurvivesRestart(t *testing.T) {
	p := NewMemoryPersister()
	n := newBareNode(t, p)
	if r := mustVote(t, n, RequestVoteArgs{Term: 5, CandidateID: "n2"}); !r.Granted {
		t.Fatal("vote not granted")
	}
	st, _, _ := p.Load()
	if st != (HardState{Term: 5, VotedFor: "n2"}) {
		t.Fatalf("persisted state = %+v, want term 5 voted for n2", st)
	}

	restarted := newBareNode(t, p) // same persister: the node "crashed" and came back
	if r := mustVote(t, restarted, RequestVoteArgs{Term: 5, CandidateID: "n3"}); r.Granted {
		t.Fatal("a restarted node voted again in a term it had already voted in")
	}
	if r := mustVote(t, restarted, RequestVoteArgs{Term: 5, CandidateID: "n2"}); !r.Granted {
		t.Error("the restarted node should still honor its vote for n2")
	}
}

// gatedPersister blocks SaveState until released, to prove replies wait for it.
type gatedPersister struct {
	*MemoryPersister
	gate chan struct{}
}

func (g *gatedPersister) SaveState(s HardState) error {
	<-g.gate
	return g.MemoryPersister.SaveState(s)
}

func TestVoteReplyWaitsForPersistence(t *testing.T) {
	gp := &gatedPersister{MemoryPersister: NewMemoryPersister(), gate: make(chan struct{})}
	n := newBareNode(t, gp)

	done := make(chan RequestVoteReply, 1)
	go func() {
		reply, _ := n.HandleRequestVote(RequestVoteArgs{Term: 3, CandidateID: "n2"})
		done <- reply
	}()

	select {
	case <-done:
		t.Fatal("the vote reply was sent before the vote was saved")
	case <-time.After(60 * time.Millisecond):
	}
	close(gp.gate)
	select {
	case reply := <-done:
		if !reply.Granted {
			t.Error("vote not granted after persistence completed")
		}
	case <-time.After(waitLong):
		t.Fatal("handler never returned")
	}
}

// failingPersister simulates a disk that stops working.
type failingPersister struct{ *MemoryPersister }

func (f *failingPersister) SaveState(HardState) error { return errors.New("disk on fire") }

func TestPersistFailureTakesNodeOutOfService(t *testing.T) {
	n := newBareNode(t, &failingPersister{NewMemoryPersister()})
	if _, err := n.HandleRequestVote(RequestVoteArgs{Term: 3, CandidateID: "n2"}); !errors.Is(err, ErrNodeFailed) {
		t.Fatalf("err = %v, want ErrNodeFailed: a vote that could not be saved must not be granted", err)
	}
	// And it stays out of service: it will not answer anything else either.
	if _, err := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "n2"}); !errors.Is(err, ErrNodeFailed) {
		t.Errorf("AppendEntries err = %v, want ErrNodeFailed", err)
	}
	if n.Status().Failed == nil {
		t.Error("Status should report the failure")
	}
}

func TestCandidateStepsDownForLeaderOfSameTerm(t *testing.T) {
	n := newBareNode(t, NewMemoryPersister())
	n.mu.Lock()
	n.startElectionLocked() // becomes a candidate in term 1; peers are unreachable
	n.mu.Unlock()
	if st := n.Status(); st.Role != Candidate || st.Term != 1 {
		t.Fatalf("status = %+v, want candidate in term 1", st)
	}

	reply, err := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2"})
	if err != nil || !reply.Success {
		t.Fatalf("reply = %+v, %v", reply, err)
	}
	if st := n.Status(); st.Role != Follower || st.Leader != "n2" || st.Term != 1 {
		t.Fatalf("status = %+v, want follower of n2 in term 1", st)
	}
}

func TestElectionTimeoutsAreRandomizedWithinBounds(t *testing.T) {
	n := newBareNode(t, NewMemoryPersister())
	seen := map[time.Duration]bool{}
	for i := 0; i < 50; i++ {
		n.mu.Lock()
		d := n.electionTimeoutLocked()
		n.mu.Unlock()
		if d < testElectionMin || d > testElectionMax {
			t.Fatalf("timeout %v is outside [%v, %v]", d, testElectionMin, testElectionMax)
		}
		seen[d.Round(time.Millisecond)] = true
	}
	if len(seen) < 10 {
		t.Errorf("only %d distinct timeouts in 50 draws: not randomized", len(seen))
	}
}

func TestStopIsIdempotentAndHandlersRefuseAfterwards(t *testing.T) {
	n := newBareNode(t, NewMemoryPersister())
	n.Start()
	if err := n.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := n.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if _, err := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "n2"}); !errors.Is(err, ErrStopped) {
		t.Errorf("err = %v, want ErrStopped", err)
	}
}

func TestConfigValidation(t *testing.T) {
	good := Config{
		ID: "a", Peers: []NodeID{"a", "b"}, Persister: NewMemoryPersister(),
		Transport:          NewMemNetwork(1).Endpoint("a"),
		ElectionTimeoutMin: 100 * time.Millisecond, ElectionTimeoutMax: 200 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}
	if _, err := NewNode(good); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	mutations := map[string]func(*Config){
		"no id":                       func(c *Config) { c.ID = "" },
		"self missing from peers":     func(c *Config) { c.Peers = []NodeID{"b", "c"} },
		"duplicate peer":              func(c *Config) { c.Peers = []NodeID{"a", "b", "b"} },
		"no persister":                func(c *Config) { c.Persister = nil },
		"no transport":                func(c *Config) { c.Transport = nil },
		"max below min":               func(c *Config) { c.ElectionTimeoutMax = 50 * time.Millisecond },
		"heartbeat not below timeout": func(c *Config) { c.HeartbeatInterval = 100 * time.Millisecond },
		"zero heartbeat":              func(c *Config) { c.HeartbeatInterval = 0 },
	}
	for name, mutate := range mutations {
		cfg := good
		cfg.Persister = NewMemoryPersister()
		mutate(&cfg)
		if _, err := NewNode(cfg); err == nil {
			t.Errorf("%s: NewNode accepted an invalid config", name)
		}
	}
}
