package raft

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func cmdsOf(applied []appliedCmd) []string {
	out := make([]string, len(applied))
	for i, a := range applied {
		out[i] = a.cmd
	}
	return out
}

func TestEveryNodeAppliesCommittedCommandsInOrder(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()

	var want []string
	var last uint64
	for i := 0; i < 10; i++ {
		cmd := fmt.Sprintf("cmd-%d", i)
		want = append(want, cmd)
		last = c.propose(leader, cmd)
	}
	c.waitApplied(last)

	for _, id := range c.ids {
		applied := c.smOf(id).snapshot()
		if fmt.Sprint(cmdsOf(applied)) != fmt.Sprint(want) {
			t.Errorf("%s applied %v, want %v (the leader's no-op must not be shown to the state machine)", id, cmdsOf(applied), want)
		}
		for i := 1; i < len(applied); i++ {
			if applied[i].index <= applied[i-1].index {
				t.Errorf("%s applied indexes out of order: %v", id, applied)
			}
		}
	}
}

func TestNothingIsAppliedBeforeItIsCommitted(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	c.waitApplied(1)
	followers := without(c.ids, leader)
	c.net.Partition([]NodeID{leader}, followers)

	c.propose(leader, "stranded") // accepted by the stranded leader, but can never commit
	consistently(t, 10*testHeartbeat, "the stranded leader applies nothing new", func() bool {
		return len(c.smOf(leader).snapshot()) == 0
	})
	for _, id := range followers {
		if n := len(c.smOf(id).snapshot()); n != 0 {
			t.Errorf("%s applied %d entries it never received", id, n)
		}
	}
}

func TestSubmitReturnsStateMachineResult(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()

	ctx, cancel := context.WithTimeout(context.Background(), waitLong)
	defer cancel()
	res, err := c.node(leader).Submit(ctx, []byte("hello"))
	if err != nil || string(res) != "ok:hello" {
		t.Fatalf("Submit = %q, %v; want ok:hello", res, err)
	}
	// By the time Submit returns, the leader has applied the entry.
	if got := cmdsOf(c.smOf(leader).snapshot()); fmt.Sprint(got) != "[hello]" {
		t.Errorf("leader applied %v", got)
	}
}

func TestSubmitOnFollowerIsRefused(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	follower := without(c.ids, leader)[0]
	if _, err := c.node(follower).Submit(context.Background(), []byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want ErrNotLeader", err)
	}
}

// A leader that loses its leadership must not leave clients hanging, and must
// say plainly that the outcome is unknown.
func TestSubmitFailsWhenLeadershipIsLost(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitForAgreement()
	c.waitCommitted(1)
	majority := without(c.ids, old)
	c.net.Partition([]NodeID{old}, majority)

	result := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitLong)
		defer cancel()
		_, err := c.node(old).Submit(ctx, []byte("doomed"))
		result <- err
	}()
	consistently(t, 5*testHeartbeat, "Submit keeps waiting while nothing can commit", func() bool {
		select {
		case <-result:
			return false
		default:
			return true
		}
	})

	c.waitForLeader(majority...)
	c.net.Heal() // the old leader learns the new term and steps down
	select {
	case err := <-result:
		if !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("Submit error = %v, want ErrLeadershipLost", err)
		}
	case <-time.After(waitLong):
		t.Fatal("Submit never returned after the leader lost leadership")
	}
}

func TestSubmitContextCancelReleasesTheWaiter(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	c.waitCommitted(1)
	c.net.Partition([]NodeID{leader}, without(c.ids, leader))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.node(leader).Submit(ctx, []byte("slow")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	n := c.node(leader)
	n.mu.Lock()
	waiting := len(n.waiters)
	n.mu.Unlock()
	if waiting != 0 {
		t.Errorf("%d waiters left behind after the caller gave up", waiting)
	}
}

func TestStopWakesWaitingSubmit(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	c.waitCommitted(1)
	c.net.Partition([]NodeID{leader}, without(c.ids, leader))

	result := make(chan error, 1)
	go func() {
		_, err := c.node(leader).Submit(context.Background(), []byte("x"))
		result <- err
	}()
	eventually(t, waitLong, "the proposal to reach the leader's log", func() bool {
		return c.status(leader).LastLogIndex >= 2
	})
	c.crash(leader)
	select {
	case err := <-result:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("err = %v, want ErrStopped", err)
		}
	case <-time.After(waitLong):
		t.Fatal("Submit still blocked after Stop")
	}
}

func TestStateMachineFailureTakesNodeOutOfService(t *testing.T) {
	c := newClusterWith(t, 1, clusterOpts{})
	leader := c.waitForLeader()
	c.smOf(leader).mu.Lock()
	c.smOf(leader).failOn = "poison"
	c.smOf(leader).mu.Unlock()

	c.propose(leader, "fine")
	c.propose(leader, "poison")
	eventually(t, waitLong, "the node to report the failure", func() bool {
		return c.status(leader).Failed != nil
	})
	if _, _, err := c.node(leader).Propose([]byte("more")); !errors.Is(err, ErrNodeFailed) {
		t.Errorf("Propose after failure = %v, want ErrNodeFailed", err)
	}
}

func TestLeaderReadyOnlyAfterItsNoOpIsApplied(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	eventually(t, waitLong, "the leader to report ready", func() bool { return c.status(leader).LeaderReady })
	for _, id := range without(c.ids, leader) {
		if c.status(id).LeaderReady {
			t.Errorf("follower %s reports LeaderReady", id)
		}
	}
}

// Writes acknowledged before and after a leader crash all end up applied, once,
// on every surviving node.
func TestAcknowledgedWritesSurviveFailover(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitForAgreement()

	acked := []string{}
	submit := func(id NodeID, cmd string) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := c.node(id).Submit(ctx, []byte(cmd))
		return err == nil
	}
	for i := 0; i < 15; i++ {
		cmd := fmt.Sprintf("before-%d", i)
		if submit(leader, cmd) {
			acked = append(acked, cmd)
		}
	}
	c.crash(leader)
	leader = c.waitForLeader()
	for i := 0; i < 15; i++ {
		cmd := fmt.Sprintf("after-%d", i)
		if submit(leader, cmd) {
			acked = append(acked, cmd)
		}
	}
	if len(acked) < 30 {
		t.Fatalf("only %d of 30 writes were acknowledged", len(acked))
	}

	c.waitLogsEqual()
	last := c.status(leader).LastLogIndex
	c.waitApplied(last)
	for _, id := range c.running() {
		applied := map[string]int{}
		for _, a := range c.smOf(id).snapshot() {
			applied[a.cmd]++
		}
		for _, cmd := range acked {
			if applied[cmd] != 1 {
				t.Errorf("%s applied acknowledged write %q %d times, want exactly once", id, cmd, applied[cmd])
			}
		}
	}
}

// A node that restarts has an empty state machine and must rebuild it by
// replaying the committed log from the start.
func TestRestartedNodeReplaysTheLog(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitForAgreement()
	var last uint64
	for i := 0; i < 8; i++ {
		last = c.propose(leader, fmt.Sprintf("cmd-%d", i))
	}
	c.waitApplied(last)

	victim := without(c.ids, leader)[0]
	want := cmdsOf(c.smOf(victim).snapshot())
	c.crash(victim)
	c.start(victim)

	eventually(t, waitLong, "the restarted node to replay everything", func() bool {
		return fmt.Sprint(cmdsOf(c.smOf(victim).snapshot())) == fmt.Sprint(want)
	})
	if got := c.status(victim).LastApplied; got < last {
		t.Errorf("last applied = %d, want >= %d", got, last)
	}
}
