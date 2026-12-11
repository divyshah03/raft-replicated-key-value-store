// Package test holds failure tests that run whole clusters: real server nodes
// (real files, real HTTP on localhost) with faults injected between them.
package test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"logkv/internal/api"
	"logkv/internal/cluster"
	"logkv/internal/raft"
)

// partitions decides which links between nodes are cut. A cut link silently
// loses every RPC (the caller waits until its own timeout), which is what a
// real network partition looks like.
type partitions struct {
	mu  sync.Mutex
	cut map[[2]raft.NodeID]bool
}

func (p *partitions) set(a, b raft.NodeID, cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut == nil {
		p.cut = map[[2]raft.NodeID]bool{}
	}
	p.cut[[2]raft.NodeID{a, b}] = cut
	p.cut[[2]raft.NodeID{b, a}] = cut
}

func (p *partitions) isCut(from, to raft.NodeID) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cut[[2]raft.NodeID{from, to}]
}

// faultTransport wraps a node's real transport and drops RPCs on cut links.
type faultTransport struct {
	self  raft.NodeID
	inner raft.Transport
	parts *partitions
}

func (f *faultTransport) RequestVote(ctx context.Context, to raft.NodeID, a raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	if f.parts.isCut(f.self, to) {
		<-ctx.Done()
		return raft.RequestVoteReply{}, ctx.Err()
	}
	return f.inner.RequestVote(ctx, to, a)
}

func (f *faultTransport) AppendEntries(ctx context.Context, to raft.NodeID, a raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	if f.parts.isCut(f.self, to) {
		<-ctx.Done()
		return raft.AppendEntriesReply{}, ctx.Err()
	}
	return f.inner.AppendEntries(ctx, to, a)
}

type testCluster struct {
	t     *testing.T
	ids   []raft.NodeID
	addrs map[raft.NodeID]string
	peers map[raft.NodeID]string
	dirs  map[raft.NodeID]string
	nodes map[raft.NodeID]*cluster.Node
	parts *partitions
}

func newCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	c := &testCluster{
		t: t, addrs: map[raft.NodeID]string{}, peers: map[raft.NodeID]string{},
		dirs: map[raft.NodeID]string{}, nodes: map[raft.NodeID]*cluster.Node{}, parts: &partitions{},
	}
	listeners := map[raft.NodeID]net.Listener{}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.ids = append(c.ids, id)
		listeners[id] = ln
		c.addrs[id] = ln.Addr().String()
		c.peers[id] = "http://" + ln.Addr().String()
		c.dirs[id] = filepath.Join(t.TempDir(), string(id))
	}
	for _, id := range c.ids {
		c.start(id, listeners[id])
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) start(id raft.NodeID, ln net.Listener) {
	c.t.Helper()
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", c.addrs[id]); err != nil {
			c.t.Fatalf("relisten for %s: %v", id, err)
		}
	}
	node, err := cluster.Start(cluster.Config{
		ID: id, Peers: c.peers, DataDir: c.dirs[id], Listener: ln, NoSync: true,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
		RequestTimeout: 5 * time.Second,
		WrapTransport: func(inner raft.Transport) raft.Transport {
			return &faultTransport{self: id, inner: inner, parts: c.parts}
		},
	})
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.nodes[id] = node
}

func (c *testCluster) stop(id raft.NodeID) {
	if n := c.nodes[id]; n != nil {
		if err := n.Stop(); err != nil {
			c.t.Errorf("stop %s: %v", id, err)
		}
		delete(c.nodes, id)
	}
}

func (c *testCluster) restart(id raft.NodeID) { c.start(id, nil) }

// isolate cuts every link between the given nodes and all the others.
func (c *testCluster) isolate(group ...raft.NodeID) {
	in := map[raft.NodeID]bool{}
	for _, id := range group {
		in[id] = true
	}
	for _, a := range c.ids {
		for _, b := range c.ids {
			if in[a] && !in[b] {
				c.parts.set(a, b, true)
			}
		}
	}
}

func (c *testCluster) heal() {
	for _, a := range c.ids {
		for _, b := range c.ids {
			if a != b {
				c.parts.set(a, b, false)
			}
		}
	}
}

func (c *testCluster) running() []raft.NodeID {
	var out []raft.NodeID
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

func (c *testCluster) urls(ids ...raft.NodeID) []string {
	if len(ids) == 0 {
		ids = c.ids
	}
	var out []string
	for _, id := range ids {
		out = append(out, c.peers[id])
	}
	return out
}

func (c *testCluster) client(ids ...raft.NodeID) *api.Client {
	cl := api.NewClient(c.urls(ids...), api.ClientOptions{RetryDelay: 5 * time.Millisecond, AttemptTimeout: 2 * time.Second})
	c.t.Cleanup(cl.Close)
	return cl
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitLeader waits for a ready leader among the given nodes (all running nodes
// if none are given) and returns it.
func (c *testCluster) waitLeader(among ...raft.NodeID) raft.NodeID {
	c.t.Helper()
	if len(among) == 0 {
		among = c.running()
	}
	var leader raft.NodeID
	eventually(c.t, "a ready leader", func() bool {
		leader = ""
		var best uint64
		for _, id := range among {
			n := c.nodes[id]
			if n == nil {
				continue
			}
			if st := n.Raft().Status(); st.Role == raft.Leader && st.LeaderReady && st.Term >= best {
				leader, best = id, st.Term
			}
		}
		return leader != ""
	})
	return leader
}

func ctxWithin(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func (c *testCluster) mustPut(cl *api.Client, key, value string) {
	c.t.Helper()
	if err := cl.Put(ctxWithin(c.t, 20*time.Second), key, []byte(value)); err != nil {
		c.t.Fatalf("Put(%s): %v", key, err)
	}
}

func (c *testCluster) mustGet(cl *api.Client, key, want string) {
	c.t.Helper()
	v, found, err := cl.Get(ctxWithin(c.t, 20*time.Second), key)
	if err != nil || !found || string(v) != want {
		c.t.Fatalf("Get(%s) = %q found=%v err=%v; want %q", key, v, found, err, want)
	}
}

// waitStoreHas waits until the node's own storage engine holds key=value.
func (c *testCluster) waitStoreHas(id raft.NodeID, key, value string) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("%s's store to hold %s=%s", id, key, value), func() bool {
		n := c.nodes[id]
		if n == nil {
			return false
		}
		v, err := n.Store().Get([]byte(key))
		return err == nil && string(v) == value
	})
}
