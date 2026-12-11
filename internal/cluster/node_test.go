package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logkv/internal/api"
	"logkv/internal/raft"
)

// httpCluster runs real Nodes (real files, real HTTP on localhost ports).
type httpCluster struct {
	t     *testing.T
	ids   []raft.NodeID
	addrs map[raft.NodeID]string // "127.0.0.1:port"
	peers map[raft.NodeID]string // "http://127.0.0.1:port"
	dirs  map[raft.NodeID]string
	nodes map[raft.NodeID]*Node
}

func newHTTPCluster(t *testing.T, n int) *httpCluster {
	t.Helper()
	c := &httpCluster{t: t, addrs: map[raft.NodeID]string{}, peers: map[raft.NodeID]string{}, dirs: map[raft.NodeID]string{}, nodes: map[raft.NodeID]*Node{}}
	listeners := map[raft.NodeID]net.Listener{}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		ln, err := net.Listen("tcp", "127.0.0.1:0") // bind first so every node knows every address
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
		c.startNode(id, listeners[id])
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
	})
	return c
}

func (c *httpCluster) startNode(id raft.NodeID, ln net.Listener) {
	c.t.Helper()
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", c.addrs[id]); err != nil {
			c.t.Fatalf("relisten for %s: %v", id, err)
		}
	}
	node, err := Start(Config{
		ID: id, Peers: c.peers, DataDir: c.dirs[id], Listener: ln, NoSync: true,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
		RequestTimeout: 5 * time.Second,
	})
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.nodes[id] = node
}

func (c *httpCluster) stop(id raft.NodeID) {
	if n := c.nodes[id]; n != nil {
		if err := n.Stop(); err != nil {
			c.t.Errorf("stop %s: %v", id, err)
		}
		delete(c.nodes, id)
	}
}

func (c *httpCluster) restart(id raft.NodeID) { c.startNode(id, nil) }

func (c *httpCluster) urls(ids ...raft.NodeID) []string {
	if len(ids) == 0 {
		ids = c.ids
	}
	var out []string
	for _, id := range ids {
		out = append(out, c.peers[id])
	}
	return out
}

func (c *httpCluster) waitLeader() raft.NodeID {
	c.t.Helper()
	var leader raft.NodeID
	eventually(c.t, "a ready leader", func() bool {
		leader = ""
		for id, n := range c.nodes {
			if st := n.Raft().Status(); st.Role == raft.Leader && st.LeaderReady {
				leader = id
			}
		}
		return leader != ""
	})
	return leader
}

func (c *httpCluster) client(ids ...raft.NodeID) *api.Client {
	cl := api.NewClient(c.urls(ids...), api.ClientOptions{RetryDelay: 5 * time.Millisecond, AttemptTimeout: 3 * time.Second})
	c.t.Cleanup(cl.Close)
	return cl
}

func ctx10(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, cl *api.Client, key, want string) {
	t.Helper()
	v, found, err := cl.Get(ctx10(t), key)
	if err != nil || !found || string(v) != want {
		t.Fatalf("Get(%q) = %q, found=%v, err=%v; want %q", key, v, found, err, want)
	}
}

func TestEndToEndPutGetDeleteOverHTTP(t *testing.T) {
	c := newHTTPCluster(t, 3)
	c.waitLeader()
	cl := c.client()
	ctx := ctx10(t)

	if err := cl.Put(ctx, "greeting", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, cl, "greeting", "hello")
	if err := cl.Put(ctx, "greeting", []byte("hello again")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, cl, "greeting", "hello again")
	if err := cl.Delete(ctx, "greeting"); err != nil {
		t.Fatal(err)
	}
	if _, found, err := cl.Get(ctx, "greeting"); err != nil || found {
		t.Fatalf("after delete: found=%v err=%v", found, err)
	}
	if err := cl.Delete(ctx, "never-existed"); err != nil {
		t.Errorf("deleting a missing key: %v", err)
	}
}

func TestClientStartingAtAFollowerIsRedirectedToTheLeader(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.waitLeader()
	var follower raft.NodeID
	for _, id := range c.ids {
		if id != leader {
			follower = id
		}
	}
	// Wait until the follower itself knows who the leader is, or it would answer 503.
	eventually(t, "follower learns the leader", func() bool { return c.nodes[follower].Raft().Status().Leader == leader })

	// Raw request to the follower, redirects off.
	req, _ := http.NewRequest("PUT", c.peers[follower]+"/kv/k", nil)
	req.Header.Set(api.HeaderClientID, "raw")
	req.Header.Set(api.HeaderRequestID, "1")
	resp, err := (&http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("Location") != c.peers[leader]+"/kv/k" {
		t.Fatalf("follower answered %d Location=%q, want 307 to %s", resp.StatusCode, resp.Header.Get("Location"), c.peers[leader])
	}

	// A client that only knows the follower still succeeds.
	cl := c.client(follower)
	if err := cl.Put(ctx10(t), "via-follower", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, cl, "via-follower", "ok")
}

func TestReplicatedDataIsOnEveryNodesStore(t *testing.T) {
	c := newHTTPCluster(t, 3)
	c.waitLeader()
	cl := c.client()
	for i := 0; i < 20; i++ {
		if err := cl.Put(ctx10(t), fmt.Sprintf("key%02d", i), []byte(fmt.Sprintf("val%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range c.ids {
		id := id
		eventually(t, "store of "+string(id)+" to have all keys", func() bool {
			for i := 0; i < 20; i++ {
				v, err := c.nodes[id].Store().Get([]byte(fmt.Sprintf("key%02d", i)))
				if err != nil || string(v) != fmt.Sprintf("val%02d", i) {
					return false
				}
			}
			return true
		})
	}
}

func TestWritesContinueAfterTheLeaderIsKilled(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.waitLeader()
	cl := c.client()
	acked := map[string]string{}
	for i := 0; i < 10; i++ {
		k, v := fmt.Sprintf("before%d", i), fmt.Sprintf("v%d", i)
		if err := cl.Put(ctx10(t), k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		acked[k] = v
	}

	c.stop(leader)
	for i := 0; i < 10; i++ { // the client must find the new leader by itself
		k, v := fmt.Sprintf("after%d", i), fmt.Sprintf("w%d", i)
		if err := cl.Put(ctx10(t), k, []byte(v)); err != nil {
			t.Fatalf("write after leader death: %v", err)
		}
		acked[k] = v
	}
	for k, v := range acked {
		mustGet(t, cl, k, v)
	}
}

func TestNoQuorumMeansNoAnswerNotAWrongAnswer(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.waitLeader()
	cl := c.client()
	if err := cl.Put(ctx10(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for _, id := range c.ids {
		if id != leader {
			c.stop(id)
		}
	}
	// The lone remaining node can neither commit a write nor serve a read.
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	if err := cl.Put(ctx, "k", []byte("lost")); err == nil {
		t.Fatal("a write succeeded without a quorum")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel2()
	if v, found, err := cl.Get(ctx2, "k"); err == nil {
		t.Fatalf("a read succeeded without a quorum: %q found=%v", v, found)
	}
}

func TestFullClusterRestartKeepsAcknowledgedWrites(t *testing.T) {
	c := newHTTPCluster(t, 3)
	c.waitLeader()
	cl := c.client()
	want := map[string]string{}
	for i := 0; i < 15; i++ {
		k, v := fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)
		if err := cl.Put(ctx10(t), k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	if err := cl.Delete(ctx10(t), "k3"); err != nil {
		t.Fatal(err)
	}
	delete(want, "k3")

	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.restart(id)
	}
	c.waitLeader()

	cl2 := c.client()
	for k, v := range want {
		mustGet(t, cl2, k, v)
	}
	if _, found, err := cl2.Get(ctx10(t), "k3"); err != nil || found {
		t.Errorf("deleted key came back after restart: found=%v err=%v", found, err)
	}
}

// A retry of a write whose reply was lost must not be applied twice. Here the
// "retry" is the same client id and request id sent to the cluster again after
// the key was overwritten by another client: a duplicate must not undo that.
func TestDuplicateRequestIsNotAppliedTwice(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.waitLeader()
	send := func(client string, seq int, value string) int {
		req, _ := http.NewRequest("PUT", c.peers[leader]+"/kv/shared", stringsReader(value))
		req.Header.Set(api.HeaderClientID, client)
		req.Header.Set(api.HeaderRequestID, fmt.Sprint(seq))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := send("alice", 1, "first"); code != 204 {
		t.Fatalf("status %d", code)
	}
	if code := send("bob", 1, "bobs"); code != 204 {
		t.Fatalf("status %d", code)
	}
	// Alice's reply was "lost"; she retries request 1. It must be answered from
	// the cache, not applied again (which would overwrite bob's value).
	if code := send("alice", 1, "first"); code != 204 {
		t.Fatalf("retry status %d", code)
	}
	mustGet(t, c.client(), "shared", "bobs")
}

func TestValueSizeLimitOverHTTP(t *testing.T) {
	c := newHTTPCluster(t, 3)
	c.waitLeader()
	cl := c.client()
	err := cl.Put(ctx10(t), "big", make([]byte, (1<<20)+1))
	var apiErr *api.APIError
	if !asAPIError(err, &apiErr) || apiErr.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("err = %v, want 413", err)
	}
	if err := cl.Put(ctx10(t), "ok", make([]byte, 1<<20)); err != nil {
		t.Fatalf("a value exactly at the limit: %v", err)
	}
}

func TestStatusEndpointReportsLeadership(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.waitLeader()
	resp, err := http.Get(c.peers[leader] + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestStartValidatesConfig(t *testing.T) {
	peers := map[raft.NodeID]string{"a": "http://x"}
	bad := []Config{
		{Peers: peers, DataDir: t.TempDir(), ListenAddr: ":0"},          // no id
		{ID: "b", Peers: peers, DataDir: t.TempDir(), ListenAddr: ":0"}, // id not in peers
		{ID: "a", Peers: peers, ListenAddr: ":0"},                       // no data dir
		{ID: "a", Peers: peers, DataDir: t.TempDir()},                   // nowhere to listen
	}
	for i, cfg := range bad {
		if n, err := Start(cfg); err == nil {
			_ = n.Stop()
			t.Errorf("config %d should have been rejected", i)
		}
	}
}

func stringsReader(s string) *strings.Reader { return strings.NewReader(s) }

func asAPIError(err error, target **api.APIError) bool { return errors.As(err, target) }

// With ClientURLs set, a follower's redirect points clients at the public
// address, not at the address nodes use among themselves.
func TestRedirectUsesClientURLsWhenConfigured(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.waitLeader()
	var follower raft.NodeID
	for _, id := range c.ids {
		if id != leader {
			follower = id
		}
	}
	// Restart the follower with a client-facing URL map that differs from Peers.
	public := map[raft.NodeID]string{}
	for id := range c.peers {
		public[id] = "http://public-" + string(id) + ".example:443"
	}
	c.stop(follower)
	ln, err := net.Listen("tcp", c.addrs[follower])
	if err != nil {
		t.Fatal(err)
	}
	node, err := Start(Config{
		ID: follower, Peers: c.peers, ClientURLs: public, DataDir: c.dirs[follower], Listener: ln, NoSync: true,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	c.nodes[follower] = node
	eventually(t, "follower learns the leader", func() bool { return node.Raft().Status().Leader != "" })

	req, _ := http.NewRequest("PUT", c.peers[follower]+"/kv/k", nil)
	req.Header.Set(api.HeaderClientID, "x")
	req.Header.Set(api.HeaderRequestID, "1")
	resp, err := (&http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	want := public[node.Raft().Status().Leader] + "/kv/k"
	if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("Location") != want {
		t.Fatalf("status %d Location %q, want 307 to %q", resp.StatusCode, resp.Header.Get("Location"), want)
	}
}
