package nettransport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"logkv/internal/raft"
)

// stub is an RPCHandler that records the last request and returns canned replies.
type stub struct {
	mu         sync.Mutex
	lastVote   raft.RequestVoteArgs
	lastAppend raft.AppendEntriesArgs
	err        error
	delay      time.Duration
}

func (s *stub) HandleRequestVote(a raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	s.mu.Lock()
	s.lastVote = a
	err, delay := s.err, s.delay
	s.mu.Unlock()
	time.Sleep(delay)
	return raft.RequestVoteReply{Term: a.Term + 1, Granted: true}, err
}

func (s *stub) HandleAppendEntries(a raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	s.mu.Lock()
	s.lastAppend = a
	err, delay := s.err, s.delay
	s.mu.Unlock()
	time.Sleep(delay)
	return raft.AppendEntriesReply{Term: a.Term, Success: true, LastIndex: uint64(len(a.Entries))}, err
}

func newStubServer(t *testing.T, s *stub, maxBody int64) (*Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(Handler(s, maxBody))
	t.Cleanup(srv.Close)
	c := NewClient(map[raft.NodeID]string{"peer": srv.URL})
	t.Cleanup(c.Close)
	return c, srv
}

func ctxTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func TestRequestsAndRepliesSurviveTheWire(t *testing.T) {
	s := &stub{}
	c, _ := newStubServer(t, s, 0)
	ctx, cancel := ctxTimeout(5 * time.Second)
	defer cancel()

	vote := raft.RequestVoteArgs{Term: 7, CandidateID: "n2", LastLogIndex: 12, LastLogTerm: 6}
	reply, err := c.RequestVote(ctx, "peer", vote)
	if err != nil || reply.Term != 8 || !reply.Granted {
		t.Fatalf("reply = %+v, %v", reply, err)
	}
	if s.lastVote != vote {
		t.Errorf("server received %+v, want %+v", s.lastVote, vote)
	}

	// Entries with awkward commands: binary, empty, and non-UTF-8.
	app := raft.AppendEntriesArgs{
		Term: 9, LeaderID: "n1", PrevLogIndex: 4, PrevLogTerm: 3, LeaderCommit: 4,
		Entries: []raft.Entry{
			{Index: 5, Term: 9, Command: []byte{0x00, 0xFF, 0xFE, '\n', '"', '\\'}},
			{Index: 6, Term: 9, Command: nil}, // a no-op
			{Index: 7, Term: 9, Command: bytes.Repeat([]byte("x"), 100000)},
		},
	}
	areply, err := c.AppendEntries(ctx, "peer", app)
	if err != nil || !areply.Success || areply.LastIndex != 3 {
		t.Fatalf("reply = %+v, %v", areply, err)
	}
	got := s.lastAppend
	if got.Term != app.Term || got.LeaderID != app.LeaderID || got.PrevLogIndex != 4 || got.PrevLogTerm != 3 || got.LeaderCommit != 4 || len(got.Entries) != 3 {
		t.Fatalf("server received %+v", got)
	}
	for i, e := range got.Entries {
		if e.Index != app.Entries[i].Index || e.Term != app.Entries[i].Term || !bytes.Equal(e.Command, app.Entries[i].Command) {
			t.Errorf("entry %d changed on the wire", i)
		}
	}
	// A heartbeat (no entries at all) also works.
	if _, err := c.AppendEntries(ctx, "peer", raft.AppendEntriesArgs{Term: 1, LeaderID: "n1"}); err != nil {
		t.Errorf("heartbeat: %v", err)
	}
}

func TestHandlerErrorBecomesACallerError(t *testing.T) {
	s := &stub{err: raft.ErrStopped}
	c, _ := newStubServer(t, s, 0)
	ctx, cancel := ctxTimeout(5 * time.Second)
	defer cancel()
	_, err := c.RequestVote(ctx, "peer", raft.RequestVoteArgs{Term: 1})
	if !errors.Is(err, raft.ErrUnreachable) || !strings.Contains(err.Error(), "503") {
		t.Fatalf("err = %v, want an ErrUnreachable mentioning status 503", err)
	}
}

func TestServerRejectsBadRequestsAndKeepsRunning(t *testing.T) {
	s := &stub{}
	_, srv := newStubServer(t, s, 2048)

	post := func(path, body string) int {
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	cases := []struct {
		name string
		got  int
		want int
	}{
		{"malformed JSON", post("/raft/requestvote", "{not json"), http.StatusBadRequest},
		{"empty body", post("/raft/appendentries", ""), http.StatusBadRequest},
		{"unknown field", post("/raft/requestvote", `{"term":1,"surprise":true}`), http.StatusBadRequest},
		{"wrong type", post("/raft/requestvote", `{"term":"one"}`), http.StatusBadRequest},
		{"oversized body", post("/raft/appendentries", `{"entries":[{"command":"`+strings.Repeat("A", 5000)+`"}]}`), http.StatusRequestEntityTooLarge},
		{"unknown path", post("/raft/nope", "{}"), http.StatusNotFound},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, tc.got, tc.want)
		}
	}
	resp, err := http.Get(srv.URL + "/raft/requestvote")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET: status %d, want 405", resp.StatusCode)
	}

	// None of that hurt the server: a good request still works.
	if got := post("/raft/requestvote", `{"term":3,"candidate_id":"n2"}`); got != http.StatusOK {
		t.Errorf("good request after the bad ones: status %d", got)
	}
}

func TestClientFailsFastWhenThePeerIsGone(t *testing.T) {
	c, srv := newStubServer(t, &stub{}, 0)
	srv.Close() // like a crashed machine: connections are refused

	ctx, cancel := ctxTimeout(5 * time.Second)
	defer cancel()
	start := time.Now()
	_, err := c.RequestVote(ctx, "peer", raft.RequestVoteArgs{Term: 1})
	if !errors.Is(err, raft.ErrUnreachable) {
		t.Fatalf("err = %v, want ErrUnreachable", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %v to notice the peer is gone", time.Since(start))
	}
}

func TestClientHonorsTheCallDeadline(t *testing.T) {
	c, _ := newStubServer(t, &stub{delay: 2 * time.Second}, 0)
	ctx, cancel := ctxTimeout(80 * time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.AppendEntries(ctx, "peer", raft.AppendEntriesArgs{Term: 1})
	if !errors.Is(err, raft.ErrUnreachable) {
		t.Fatalf("err = %v, want ErrUnreachable", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("a call with an 80ms deadline took %v", took)
	}
}

func TestClientRejectsUnknownPeersAndOversizedReplies(t *testing.T) {
	c, _ := newStubServer(t, &stub{}, 0)
	ctx, cancel := ctxTimeout(5 * time.Second)
	defer cancel()
	if _, err := c.RequestVote(ctx, "stranger", raft.RequestVoteArgs{}); !errors.Is(err, raft.ErrUnreachable) {
		t.Errorf("unknown peer: err = %v", err)
	}
	c.maxBody = 5 // far smaller than any real reply
	if _, err := c.RequestVote(ctx, "peer", raft.RequestVoteArgs{Term: 1}); err == nil {
		t.Error("an oversized reply was accepted")
	}
}

// ---- a real cluster over HTTP ----

type recordSM struct {
	mu  sync.Mutex
	got []string
}

func (r *recordSM) Apply(_ uint64, cmd []byte) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, string(cmd))
	return []byte("ok"), nil
}

func (r *recordSM) applied() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.got...)
}

type httpCluster struct {
	t       *testing.T
	ids     []raft.NodeID
	nodes   map[raft.NodeID]*raft.Node
	sms     map[raft.NodeID]*recordSM
	servers map[raft.NodeID]*httptest.Server
	down    map[raft.NodeID]*atomic.Bool // when true, the node's server answers 503 to everything
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newHTTPCluster(t *testing.T, n int) *httpCluster {
	t.Helper()
	c := &httpCluster{
		t: t, nodes: map[raft.NodeID]*raft.Node{}, sms: map[raft.NodeID]*recordSM{},
		servers: map[raft.NodeID]*httptest.Server{}, down: map[raft.NodeID]*atomic.Bool{},
	}
	urls := map[raft.NodeID]string{}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		c.ids = append(c.ids, id)
		// Create the server first (unstarted) to learn its address; the node that
		// will handle its requests needs the other addresses before it exists.
		srv := httptest.NewUnstartedServer(nil)
		c.servers[id] = srv
		urls[id] = "http://" + srv.Listener.Addr().String()
	}
	for i, id := range c.ids {
		sm := &recordSM{}
		c.sms[id] = sm
		client := NewClient(urls)
		t.Cleanup(client.Close)
		node, err := raft.NewNode(raft.Config{
			ID: id, Peers: c.ids, Persister: raft.NewMemoryPersister(), Transport: client, StateMachine: sm,
			ElectionTimeoutMin: 200 * time.Millisecond, ElectionTimeoutMax: 400 * time.Millisecond,
			HeartbeatInterval: 40 * time.Millisecond, RPCTimeout: 150 * time.Millisecond, Seed: int64(i+1) * 7919,
		})
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = node
		down := &atomic.Bool{}
		c.down[id] = down
		inner := Handler(node, 0)
		c.servers[id].Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if down.Load() {
				http.Error(w, "node is down", http.StatusServiceUnavailable)
				return
			}
			inner.ServeHTTP(w, r)
		})
		c.servers[id].Start()
		t.Cleanup(c.servers[id].Close)
	}
	for _, id := range c.ids {
		c.nodes[id].Start()
		id := id
		t.Cleanup(func() { _ = c.nodes[id].Stop() })
	}
	return c
}

// crash stops a node and closes its listener, so connections are refused.
func (c *httpCluster) crash(id raft.NodeID) {
	_ = c.nodes[id].Stop()
	c.servers[id].CloseClientConnections()
	c.servers[id].Close()
}

func (c *httpCluster) leader(among ...raft.NodeID) raft.NodeID {
	c.t.Helper()
	if len(among) == 0 {
		among = c.ids
	}
	var leader raft.NodeID
	eventually(c.t, "a leader", func() bool {
		var maxTerm, leaderTerm uint64
		leader = ""
		for _, id := range among {
			st := c.nodes[id].Status()
			maxTerm = max(maxTerm, st.Term)
			if st.Role == raft.Leader {
				leader, leaderTerm = id, st.Term
			}
		}
		return leader != "" && leaderTerm == maxTerm
	})
	return leader
}

func (c *httpCluster) submit(leader raft.NodeID, cmd string) {
	c.t.Helper()
	ctx, cancel := ctxTimeout(10 * time.Second)
	defer cancel()
	if _, err := c.nodes[leader].Submit(ctx, []byte(cmd)); err != nil {
		c.t.Fatalf("Submit(%q): %v", cmd, err)
	}
}

func TestClusterElectsAndReplicatesOverHTTP(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.leader()
	c.submit(leader, "hello")
	c.submit(leader, "world")
	for _, id := range c.ids {
		id := id
		eventually(t, string(id)+" to apply both commands", func() bool {
			return reflect.DeepEqual(c.sms[id].applied(), []string{"hello", "world"})
		})
	}
}

func TestLeaderCrashOverHTTP(t *testing.T) {
	c := newHTTPCluster(t, 3)
	old := c.leader()
	c.submit(old, "before")

	c.crash(old)
	var rest []raft.NodeID
	for _, id := range c.ids {
		if id != old {
			rest = append(rest, id)
		}
	}
	newLeader := c.leader(rest...)
	c.submit(newLeader, "after")
	for _, id := range rest {
		id := id
		eventually(t, string(id)+" to apply both commands", func() bool {
			return reflect.DeepEqual(c.sms[id].applied(), []string{"before", "after"})
		})
	}
}

func TestFollowerCatchesUpOverHTTP(t *testing.T) {
	c := newHTTPCluster(t, 3)
	leader := c.leader()
	var lagging raft.NodeID
	for _, id := range c.ids {
		if id != leader {
			lagging = id
			break
		}
	}
	c.down[lagging].Store(true)
	var want []string
	for i := 0; i < 30; i++ {
		cmd := fmt.Sprintf("cmd-%d", i)
		want = append(want, cmd)
		c.submit(leader, cmd) // still a majority without the lagging node
	}
	if n := len(c.sms[lagging].applied()); n != 0 {
		t.Fatalf("the unreachable node applied %d commands", n)
	}

	c.down[lagging].Store(false)
	eventually(t, "the lagging node to catch up", func() bool {
		return reflect.DeepEqual(c.sms[lagging].applied(), want)
	})
}
