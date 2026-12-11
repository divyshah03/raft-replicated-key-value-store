package test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"logkv/internal/api"
	"logkv/internal/raft"
)

// writer puts numbered keys one after another and records which puts were
// acknowledged. An acknowledged write must never be lost, whatever fails.
type writer struct {
	mu    sync.Mutex
	acked map[string]string
	stop  chan struct{}
	done  chan struct{}
}

func startWriter(c *testCluster, prefix string) *writer {
	w := &writer{acked: map[string]string{}, stop: make(chan struct{}), done: make(chan struct{})}
	cl := c.client()
	go func() {
		defer close(w.done)
		for i := 0; ; i++ {
			select {
			case <-w.stop:
				return
			default:
			}
			key, val := fmt.Sprintf("%s-%04d", prefix, i), fmt.Sprintf("value-%d", i)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := cl.Put(ctx, key, []byte(val))
			cancel()
			if err == nil {
				w.mu.Lock()
				w.acked[key] = val
				w.mu.Unlock()
			}
		}
	}()
	return w
}

func (w *writer) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acked)
}

func (w *writer) finish() map[string]string {
	close(w.stop)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make(map[string]string, len(w.acked))
	for k, v := range w.acked {
		out[k] = v
	}
	return out
}

func waitForAcks(t *testing.T, w *writer, n int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d acknowledged writes", n), func() bool { return w.count() >= n })
}

// verifyAll checks every acknowledged write through the client API, and then
// that every running node's own store converges to hold all of them.
func verifyAll(t *testing.T, c *testCluster, acked map[string]string) {
	t.Helper()
	cl := c.client()
	for k, v := range acked {
		c.mustGet(cl, k, v)
	}
	for _, id := range c.running() {
		for k, v := range acked {
			c.waitStoreHas(id, k, v)
		}
	}
}

func TestLeaderKilledDuringWritesLosesNoAcknowledgedWrite(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitLeader()
	w := startWriter(c, "k")

	waitForAcks(t, w, 20)
	c.stop(leader) // killed while the writer is mid-stream
	before := w.count()
	waitForAcks(t, w, before+20) // writes resume against the new leader

	acked := w.finish()
	c.restart(leader) // the old leader comes back and must catch up
	c.waitLeader()
	verifyAll(t, c, acked)
	t.Logf("%d acknowledged writes, none lost", len(acked))
}

func TestRepeatedLeaderKillsLoseNothing(t *testing.T) {
	c := newCluster(t, 3)
	c.waitLeader()
	w := startWriter(c, "r")
	for round := 0; round < 3; round++ {
		waitForAcks(t, w, w.count()+10)
		leader := c.waitLeader()
		c.stop(leader)
		c.waitLeader()
		waitForAcks(t, w, w.count()+10)
		c.restart(leader)
	}
	acked := w.finish()
	c.waitLeader()
	verifyAll(t, c, acked)
}

func TestIsolatedLeaderCannotCommitAndLosesItsUnackedWrite(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitLeader()
	cl := c.client()
	c.mustPut(cl, "before", "1")

	var others []raft.NodeID
	for _, id := range c.ids {
		if id != old {
			others = append(others, id)
		}
	}
	c.isolate(old)

	// A write sent straight to the isolated leader is accepted into its log but
	// can never reach a majority, so it must never be acknowledged.
	raw := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	lostDone := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest("PUT", c.peers[old]+"/kv/doomed", nil)
		req.Header.Set(api.HeaderClientID, "doomed-client")
		req.Header.Set(api.HeaderRequestID, "1")
		resp, err := raw.Do(req)
		if err != nil {
			lostDone <- 0 // no answer at all
			return
		}
		resp.Body.Close()
		lostDone <- resp.StatusCode
	}()

	// Meanwhile the majority elects a new leader and keeps serving.
	newLeader := c.waitLeader(others...)
	if newLeader == old {
		t.Fatal("the isolated node cannot be the new leader")
	}
	majority := c.client(others...)
	c.mustPut(majority, "during", "2")

	if code := <-lostDone; code == http.StatusNoContent {
		t.Fatalf("the isolated leader acknowledged a write it could not have committed (status %d)", code)
	}

	c.heal()
	eventually(t, "old leader to step down and follow", func() bool {
		st := c.nodes[old].Raft().Status()
		return st.Role == raft.Follower && st.Leader == newLeader
	})
	c.mustPut(majority, "after", "3")
	for _, id := range c.ids {
		c.waitStoreHas(id, "before", "1")
		c.waitStoreHas(id, "during", "2")
		c.waitStoreHas(id, "after", "3")
	}
	// The doomed write was truncated away on every node.
	for _, id := range c.ids {
		if _, err := c.nodes[id].Store().Get([]byte("doomed")); err == nil {
			t.Errorf("%s holds the write that was never acknowledged", id)
		}
	}
}

func TestMinorityPartitionCannotWriteMajorityCan(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.waitLeader()
	cl := c.client()
	c.mustPut(cl, "before", "1")

	// The leader and one follower are cut off from the other three.
	var mate raft.NodeID
	var majority []raft.NodeID
	for _, id := range c.ids {
		switch {
		case id == leader:
		case mate == "":
			mate = id
		default:
			majority = append(majority, id)
		}
	}
	c.isolate(leader, mate)

	// The minority side cannot commit: a client confined to it gets no answer.
	minorityClient := c.client(leader, mate)
	err := minorityClient.Put(ctxWithin(t, 1500*time.Millisecond), "minority-write", []byte("x"))
	if err == nil {
		t.Fatal("a write succeeded on the minority side of a partition")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Logf("minority write failed as expected: %v", err)
	}

	// The majority side elects a leader and works.
	c.waitLeader(majority...)
	majorityClient := c.client(majority...)
	c.mustPut(majorityClient, "majority-write", "y")

	c.heal()
	c.waitLeader()
	for _, id := range c.ids {
		c.waitStoreHas(id, "before", "1")
		c.waitStoreHas(id, "majority-write", "y")
		if _, err := c.nodes[id].Store().Get([]byte("minority-write")); err == nil {
			t.Errorf("%s holds the write that could not have been committed", id)
		}
	}
}

func TestIsolatedFollowerCatchesUpAfterHealing(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitLeader()
	var follower raft.NodeID
	for _, id := range c.ids {
		if id != leader {
			follower = id
		}
	}
	cl := c.client()
	c.mustPut(cl, "a", "1")
	c.isolate(follower)
	for i := 0; i < 25; i++ {
		c.mustPut(cl, fmt.Sprintf("while-away-%d", i), "v") // two of three nodes are enough
	}
	c.heal()
	for i := 0; i < 25; i++ {
		c.waitStoreHas(follower, fmt.Sprintf("while-away-%d", i), "v")
	}
}

func TestFullClusterRestartAfterLeaderCrashKeepsAcknowledgedWrites(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitLeader()
	w := startWriter(c, "f")
	waitForAcks(t, w, 20)
	c.stop(leader)
	waitForAcks(t, w, w.count()+10)
	acked := w.finish()

	for _, id := range c.running() {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.restart(id)
	}
	c.waitLeader()
	verifyAll(t, c, acked)
}

func TestRetriedWriteAfterLeaderChangeIsAppliedOnce(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitLeader()
	cl := c.client()

	// Alice's first write is acknowledged, then the leader dies. Another client
	// overwrites the key. Alice's retry of the same request id (her reply "was
	// lost") must not undo that overwrite on the new leader.
	send := func(to raft.NodeID, client string, seq int, value string) int {
		req, _ := http.NewRequest("PUT", c.peers[to]+"/kv/shared", stringsReader(value))
		req.Header.Set(api.HeaderClientID, client)
		req.Header.Set(api.HeaderRequestID, fmt.Sprint(seq))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := send(leader, "alice", 1, "alice-v1"); code != http.StatusNoContent {
		t.Fatalf("status %d", code)
	}
	c.stop(leader)
	newLeader := c.waitLeader()
	if code := send(newLeader, "bob", 1, "bob-v1"); code != http.StatusNoContent {
		t.Fatalf("status %d", code)
	}
	if code := send(newLeader, "alice", 1, "alice-v1"); code != http.StatusNoContent {
		t.Fatalf("retry status %d", code)
	}
	c.mustGet(cl, "shared", "bob-v1")
}

func stringsReader(s string) *strings.Reader { return strings.NewReader(s) }
