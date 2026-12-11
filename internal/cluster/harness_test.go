package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"logkv/internal/raft"
	"logkv/internal/storage"
)

const (
	electionMin = 100 * time.Millisecond
	electionMax = 200 * time.Millisecond
	heartbeat   = 20 * time.Millisecond
	rpcTimeout  = 40 * time.Millisecond
	waitLong    = 10 * time.Second
)

// kvNode is everything one running node owns.
type kvNode struct {
	raft  *raft.Node
	fsm   *FSM
	store *storage.Bitcask
}

// kvCluster runs N full nodes: Raft with file-backed persistence, the FSM, and
// a Bitcask store, each in its own directory, talking over an in-process network.
type kvCluster struct {
	t    *testing.T
	net  *raft.MemNetwork
	ids  []raft.NodeID
	root string

	mu    sync.Mutex
	nodes map[raft.NodeID]*kvNode
	seed  int64
}

func newKVCluster(t *testing.T, n int) *kvCluster {
	t.Helper()
	c := &kvCluster{t: t, net: raft.NewMemNetwork(1), root: t.TempDir(), nodes: map[raft.NodeID]*kvNode{}}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, raft.NodeID(fmt.Sprintf("n%d", i)))
	}
	t.Cleanup(c.stopAll)
	for _, id := range c.ids {
		c.start(id)
	}
	return c
}

// create opens a node's files and builds it, without starting Raft, so a test
// can look at what it recovered before any election can happen.
func (c *kvCluster) create(id raft.NodeID) *kvNode {
	c.t.Helper()
	dir := filepath.Join(c.root, string(id))
	persister, err := raft.OpenFilePersister(filepath.Join(dir, "raft"), raft.FileOptions{NoSync: true})
	if err != nil {
		c.t.Fatalf("open raft state of %s: %v", id, err)
	}
	store, err := storage.Open(filepath.Join(dir, "kv"), storage.Options{})
	if err != nil {
		c.t.Fatalf("open store of %s: %v", id, err)
	}
	fsm := NewFSM(store)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.seed++
	n, err := raft.NewNode(raft.Config{
		ID: id, Peers: c.ids, Persister: persister, Transport: c.net.Endpoint(id), StateMachine: fsm,
		ElectionTimeoutMin: electionMin, ElectionTimeoutMax: electionMax,
		HeartbeatInterval: heartbeat, RPCTimeout: rpcTimeout, Seed: c.seed * 104729,
	})
	if err != nil {
		c.t.Fatalf("NewNode(%s): %v", id, err)
	}
	kn := &kvNode{raft: n, fsm: fsm, store: store}
	c.nodes[id] = kn
	c.net.Register(id, n)
	c.net.Connect(id)
	return kn
}

// start brings a node up from whatever is on its disk (nothing, the first time).
func (c *kvCluster) start(id raft.NodeID) {
	c.t.Helper()
	c.create(id).raft.Start()
}

// crash stops a node abruptly. Its files stay on disk.
func (c *kvCluster) crash(id raft.NodeID) {
	c.t.Helper()
	c.net.Disconnect(id)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n == nil {
		return
	}
	_ = n.raft.Stop() // also closes the Raft persister
	_ = n.store.Close()
}

func (c *kvCluster) stopAll() {
	for _, id := range c.ids {
		c.crash(id)
	}
}

func (c *kvCluster) node(id raft.NodeID) *kvNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *kvCluster) running() []raft.NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []raft.NodeID
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLong)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitLeader waits for a running node that is leader of the highest term.
func (c *kvCluster) waitLeader() raft.NodeID {
	c.t.Helper()
	var leader raft.NodeID
	eventually(c.t, "a leader", func() bool {
		var maxTerm uint64
		leader = ""
		var leaderTerm uint64
		for _, id := range c.running() {
			st := c.node(id).raft.Status()
			maxTerm = max(maxTerm, st.Term)
			if st.Role == raft.Leader {
				leader, leaderTerm = id, st.Term
			}
		}
		return leader != "" && leaderTerm == maxTerm
	})
	return leader
}

// submit runs a command through the leader and decodes the result.
func (c *kvCluster) submit(id raft.NodeID, cmd Command) (Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), waitLong)
	defer cancel()
	data, err := c.node(id).raft.Submit(ctx, cmd.Encode())
	if err != nil {
		return Result{}, err
	}
	return DecodeResult(data)
}

func (c *kvCluster) mustSubmit(id raft.NodeID, cmd Command) Result {
	c.t.Helper()
	r, err := c.submit(id, cmd)
	if err != nil {
		c.t.Fatalf("submit %+v on %s: %v", cmd, id, err)
	}
	return r
}

// waitStoreValue waits until the store on every given node (default: all
// running) holds want for key; want == "" means "key absent".
func (c *kvCluster) waitStoreValue(key, want string, ids ...raft.NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	eventually(c.t, fmt.Sprintf("store[%q] = %q on %v", key, want, ids), func() bool {
		for _, id := range ids {
			got, err := c.node(id).store.Get([]byte(key))
			if want == "" {
				if err == nil {
					return false
				}
			} else if err != nil || string(got) != want {
				return false
			}
		}
		return true
	})
}

func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n += info.Size()
		}
		return nil
	})
	return n
}
