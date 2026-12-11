package cluster

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"logkv/internal/raft"
)

func (c *kvCluster) crashAll() {
	for _, id := range c.ids {
		c.crash(id)
	}
}

// waitApplied waits until every given node has applied at least idx entries.
func (c *kvCluster) waitApplied(idx uint64, ids ...raft.NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	eventually(c.t, fmt.Sprintf("last applied >= %d on %v", idx, ids), func() bool {
		for _, id := range ids {
			if c.node(id).raft.Status().LastApplied < idx {
				return false
			}
		}
		return true
	})
}

// workload writes keys with overwrites and deletes through the leader and
// returns what the stores must contain afterwards (absent keys map to "").
func (c *kvCluster) workload(leader raft.NodeID, client string, firstSeq uint64) (map[string]string, uint64) {
	c.t.Helper()
	want := map[string]string{}
	seq := firstSeq
	do := func(cmd Command) {
		c.mustSubmit(leader, cmd)
		seq++
	}
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("key-%02d", i)
		do(put(client, seq, k, fmt.Sprintf("v1-%02d", i)))
		want[k] = fmt.Sprintf("v1-%02d", i)
	}
	for i := 0; i < 20; i += 2 { // overwrite the even keys
		k := fmt.Sprintf("key-%02d", i)
		do(put(client, seq, k, fmt.Sprintf("v2-%02d", i)))
		want[k] = fmt.Sprintf("v2-%02d", i)
	}
	for i := 0; i < 20; i += 5 { // delete every fifth key
		k := fmt.Sprintf("key-%02d", i)
		do(del(client, seq, k))
		want[k] = ""
	}
	return want, seq
}

func (c *kvCluster) checkStores(want map[string]string, ids ...raft.NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	for k, v := range want {
		c.waitStoreValue(k, v, ids...)
	}
}

// Every node loses power at once. They come back with only their disks: the
// Raft log and term on one side, the Bitcask files on the other.
func TestFullClusterRestartWithRealFiles(t *testing.T) {
	c := newKVCluster(t, 3)
	leader := c.waitLeader()
	want, _ := c.workload(leader, "writer", 1)
	oldLast := c.node(leader).raft.Status().LastLogIndex
	c.waitApplied(oldLast)
	c.checkStores(want)

	c.crashAll()
	nodes := map[raft.NodeID]*kvNode{}
	for _, id := range c.ids {
		nodes[id] = c.create(id)
	}
	// Right after the restart nobody knows what is committed.
	for id, n := range nodes {
		if st := n.raft.Status(); st.CommitIndex != 0 || st.LastApplied != 0 || st.LastLogIndex < oldLast {
			t.Errorf("%s after restart: %+v", id, st)
		}
	}
	for _, n := range nodes {
		n.raft.Start()
	}

	newLeader := c.waitLeader()
	eventually(t, "the leader to become ready", func() bool { return c.node(newLeader).raft.Status().LeaderReady })
	c.checkStores(want) // every acknowledged write present, every deleted key absent, on every node
	if r := c.mustSubmit(newLeader, put("writer", 1000, "after", "restart")); r.Status != StatusOK {
		t.Fatalf("cluster does not accept writes after the restart: %+v", r)
	}
	c.waitStoreValue("after", "restart")
}

// A request the client never heard an answer to is retried after the whole
// cluster restarted. The dedup table must have been rebuilt by replay.
func TestRetryAfterFullRestartIsNotAppliedAgain(t *testing.T) {
	c := newKVCluster(t, 3)
	leader := c.waitLeader()
	original := c.mustSubmit(leader, put("alice", 1, "balance", "100"))
	c.mustSubmit(leader, put("bob", 1, "balance", "250"))
	last := c.node(leader).raft.Status().LastLogIndex
	c.waitApplied(last)
	tablesBefore := map[raft.NodeID]map[string]uint64{}
	for _, id := range c.ids {
		tablesBefore[id] = c.node(id).fsm.sessionSeqs()
	}

	c.crashAll()
	for _, id := range c.ids {
		c.start(id)
	}
	newLeader := c.waitLeader()
	eventually(t, "the leader to become ready", func() bool { return c.node(newLeader).raft.Status().LeaderReady })

	// Replay rebuilt exactly the table each node had before.
	for _, id := range c.ids {
		id := id
		eventually(t, string(id)+" to rebuild its dedup table", func() bool {
			return reflect.DeepEqual(c.node(id).fsm.sessionSeqs(), tablesBefore[id])
		})
	}

	retry := c.mustSubmit(newLeader, put("alice", 1, "balance", "100"))
	if !reflect.DeepEqual(retry, original) {
		t.Errorf("retry returned %+v, want the original answer %+v", retry, original)
	}
	for _, id := range c.running() {
		got, _ := c.node(id).store.Get([]byte("balance"))
		if string(got) != "250" {
			t.Errorf("%s: balance = %q after the retry; the duplicate was applied again", id, got)
		}
	}
}

// A crash in the middle of writing a Raft log record leaves a torn tail. The
// node must discard it, rejoin, and be repaired by the leader.
func TestTornRaftLogTailIsRepairedAfterRestart(t *testing.T) {
	c := newKVCluster(t, 3)
	leader := c.waitLeader()
	want, _ := c.workload(leader, "writer", 1)
	c.waitApplied(c.node(leader).raft.Status().LastLogIndex)

	victim := raft.NodeID("n1")
	if victim == leader {
		victim = "n2"
	}
	c.crash(victim)
	logPath := filepath.Join(c.root, string(victim), "raft", "log")
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(logPath, info.Size()-5); err != nil { // cut the last record short
		t.Fatal(err)
	}

	c.start(victim)
	c.waitLeader()
	c.checkStores(want) // including the victim, whose torn entry was re-sent by the leader
	lastLeader := c.node(leader).raft.Status().LastLogIndex
	c.waitApplied(lastLeader)
}

// Replay rewrites old commands into a Bitcask store that already holds them.
// The contents must come out the same, however many times the cluster restarts.
func TestRepeatedRestartsDoNotChangeStoreContents(t *testing.T) {
	c := newKVCluster(t, 3)
	leader := c.waitLeader()
	want, _ := c.workload(leader, "writer", 1)
	c.waitApplied(c.node(leader).raft.Status().LastLogIndex)

	for round := 0; round < 3; round++ {
		c.crashAll()
		for _, id := range c.ids {
			c.start(id)
		}
		l := c.waitLeader()
		eventually(t, "leader ready", func() bool { return c.node(l).raft.Status().LeaderReady })
		c.waitApplied(c.node(l).raft.Status().LastLogIndex)
		c.checkStores(want)
	}
}

// Writes that were never acknowledged must not be assumed durable, but nothing
// acknowledged may vanish when one node dies and the rest keep going.
func TestAcknowledgedWritesSurviveLeaderCrashThenFullRestart(t *testing.T) {
	c := newKVCluster(t, 5)
	leader := c.waitLeader()
	want, seq := c.workload(leader, "writer", 1)
	c.crash(leader)
	second := c.waitLeader()
	c.mustSubmit(second, put("writer", seq, "later", "value"))
	want["later"] = "value"

	c.crashAll()
	for _, id := range c.ids {
		c.start(id)
	}
	c.waitLeader()
	c.checkStores(want)
}
