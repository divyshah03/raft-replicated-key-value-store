package raft

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"
)

// Timing used by every cluster test. Short, so tests are quick, but with enough
// room between heartbeat and election timeout that a healthy cluster is stable
// even under the race detector.
const (
	testElectionMin = 100 * time.Millisecond
	testElectionMax = 200 * time.Millisecond
	testHeartbeat   = 20 * time.Millisecond
	testRPCTimeout  = 40 * time.Millisecond

	// waitLong is an upper bound for "this should happen soon". Tests return as
	// soon as the condition holds; the bound only matters when something is wrong.
	waitLong = 10 * time.Second
)

// testCluster runs N real nodes over an in-process network.
type testCluster struct {
	t   *testing.T
	net *MemNetwork
	ids []NodeID

	tweak func(id NodeID, cfg *Config) // optional per-node config changes

	mu         sync.Mutex
	nodes      map[NodeID]*Node // running nodes only
	persisters map[NodeID]Persister
	sms        map[NodeID]*recordSM // each node's current state machine
	allSMs     []*recordSM          // every state machine ever created, for invariants
	seeds      int64

	evMu          sync.Mutex
	leadersByTerm map[uint64]map[NodeID]bool
}

func nodeIDs(n int) []NodeID {
	ids := make([]NodeID, n)
	for i := range ids {
		ids[i] = NodeID(fmt.Sprintf("n%d", i+1))
	}
	return ids
}

// persistedNode is state a node "already has on disk" before it first starts.
type persistedNode struct {
	term uint64
	log  []Entry
}

type clusterOpts struct {
	netSeed   int64 // seed for the network's random faults (0 means 1)
	persisted map[NodeID]persistedNode
	tweak     func(id NodeID, cfg *Config)
}

// newCluster starts n nodes with in-memory persisters. Everything is stopped
// automatically at the end of the test, and the election-safety invariant is
// checked then.
func newCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	return newClusterWith(t, n, clusterOpts{})
}

func newClusterWith(t *testing.T, n int, opts clusterOpts) *testCluster {
	t.Helper()
	netSeed := opts.netSeed
	if netSeed == 0 {
		netSeed = 1
	}
	c := &testCluster{
		t:             t,
		net:           NewMemNetwork(netSeed),
		ids:           nodeIDs(n),
		tweak:         opts.tweak,
		nodes:         map[NodeID]*Node{},
		persisters:    map[NodeID]Persister{},
		sms:           map[NodeID]*recordSM{},
		leadersByTerm: map[uint64]map[NodeID]bool{},
	}
	for _, id := range c.ids {
		p := NewMemoryPersister()
		if init, ok := opts.persisted[id]; ok {
			if err := p.SaveState(HardState{Term: init.term}); err != nil {
				t.Fatal(err)
			}
			if err := p.Append(init.log); err != nil {
				t.Fatal(err)
			}
		}
		c.persisters[id] = p
	}
	t.Cleanup(func() {
		c.stopAll()
		c.checkElectionSafety()
		c.checkStateMachineSafety()
	})
	for _, id := range c.ids {
		c.start(id)
	}
	return c
}

// create builds and registers a node from its existing persister, WITHOUT
// starting it, so a test can inspect it before any election happens.
func (c *testCluster) create(id NodeID) *Node {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seeds++
	// A restarted node gets a brand new state machine: it must rebuild its state
	// by replaying the committed log, like a node whose store was lost.
	sm := &recordSM{}
	c.sms[id] = sm
	c.allSMs = append(c.allSMs, sm)
	cfg := Config{
		StateMachine:       sm,
		ID:                 id,
		Peers:              c.ids,
		Persister:          c.persisters[id],
		Transport:          c.net.Endpoint(id),
		ElectionTimeoutMin: testElectionMin,
		ElectionTimeoutMax: testElectionMax,
		HeartbeatInterval:  testHeartbeat,
		RPCTimeout:         testRPCTimeout,
		Seed:               c.seeds * 7919,
		OnRoleChange:       c.recordRole,
	}
	if c.tweak != nil {
		c.tweak(id, &cfg)
	}
	n, err := NewNode(cfg)
	if err != nil {
		c.t.Fatalf("NewNode(%s): %v", id, err)
	}
	c.nodes[id] = n
	c.net.Register(id, n)
	c.net.Connect(id)
	return n
}

// start (or restart) a node using its existing persister.
func (c *testCluster) start(id NodeID) *Node {
	c.t.Helper()
	n := c.create(id)
	n.Start()
	return n
}

// crash stops a node and cuts it off, like a machine going down. Its persister
// keeps what it had saved.
func (c *testCluster) crash(id NodeID) {
	c.t.Helper()
	c.net.Disconnect(id)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		if err := n.Stop(); err != nil {
			c.t.Errorf("Stop(%s): %v", id, err)
		}
	}
}

func (c *testCluster) stopAll() {
	c.mu.Lock()
	var running []*Node
	for _, n := range c.nodes {
		running = append(running, n)
	}
	c.nodes = map[NodeID]*Node{}
	c.mu.Unlock()
	for _, n := range running {
		_ = n.Stop()
	}
}

func (c *testCluster) node(id NodeID) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *testCluster) status(id NodeID) Status {
	n := c.node(id)
	if n == nil {
		c.t.Fatalf("node %s is not running", id)
	}
	return n.Status()
}

// running lists the ids of nodes that are currently running.
func (c *testCluster) running() []NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []NodeID
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// recordRole is the OnRoleChange hook. It only touches its own mutex, so it can
// never deadlock with a node's lock.
func (c *testCluster) recordRole(id NodeID, term uint64, role Role) {
	if role != Leader {
		return
	}
	c.evMu.Lock()
	defer c.evMu.Unlock()
	if c.leadersByTerm[term] == nil {
		c.leadersByTerm[term] = map[NodeID]bool{}
	}
	c.leadersByTerm[term][id] = true
}

// checkElectionSafety verifies the Raft invariant: at most one leader per term.
func (c *testCluster) checkElectionSafety() {
	c.t.Helper()
	c.evMu.Lock()
	defer c.evMu.Unlock()
	for term, leaders := range c.leadersByTerm {
		if len(leaders) > 1 {
			c.t.Errorf("ELECTION SAFETY VIOLATED: term %d had several leaders: %v", term, leaders)
		}
	}
}

// leaderAmong returns the node among ids (default: all running nodes) that is
// the leader of the highest term any of them has reached, if there is one.
func (c *testCluster) leaderAmong(ids []NodeID) (NodeID, bool) {
	if len(ids) == 0 {
		ids = c.running()
	}
	var maxTerm uint64
	var leaders []Status
	for _, id := range ids {
		n := c.node(id)
		if n == nil {
			continue
		}
		st := n.Status()
		if st.Term > maxTerm {
			maxTerm = st.Term
		}
		if st.Role == Leader {
			leaders = append(leaders, st)
		}
	}
	for _, st := range leaders {
		if st.Term == maxTerm {
			return st.ID, true
		}
	}
	return "", false
}

// waitForLeader waits until a leader of the highest term exists among ids
// (default: all running nodes) and returns it.
func (c *testCluster) waitForLeader(ids ...NodeID) NodeID {
	c.t.Helper()
	var leader NodeID
	eventually(c.t, waitLong, "a leader to be elected", func() bool {
		var ok bool
		leader, ok = c.leaderAmong(ids)
		return ok
	})
	return leader
}

// waitForAgreement waits until the given nodes (default: all running) agree on
// one term and exactly one of them is leader.
func (c *testCluster) waitForAgreement(ids ...NodeID) NodeID {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	var leader NodeID
	eventually(c.t, waitLong, "one leader and one common term", func() bool {
		var term uint64
		leaders := 0
		for i, id := range ids {
			st := c.node(id).Status()
			if i == 0 {
				term = st.Term
			} else if st.Term != term {
				return false
			}
			if st.Role == Leader {
				leaders++
				leader = id
			}
		}
		return leaders == 1
	})
	return leader
}

func without(ids []NodeID, drop ...NodeID) []NodeID {
	var out []NodeID
outer:
	for _, id := range ids {
		for _, d := range drop {
			if id == d {
				continue outer
			}
		}
		out = append(out, id)
	}
	return out
}

// ---- log helpers and invariants ----

// logOf returns a copy of a running node's log.
func (c *testCluster) logOf(id NodeID) []Entry {
	n := c.node(id)
	if n == nil {
		c.t.Fatalf("node %s is not running", id)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log.from(1, 0)
}

// mkLog builds a log from a list of terms, one per entry. An entry's command
// is derived from its term and index, so two entries with the same index and
// term always carry the same command, as Raft guarantees.
func mkLog(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, term := range terms {
		idx := uint64(i + 1)
		out[i] = Entry{Index: idx, Term: term, Command: []byte(fmt.Sprintf("c-%d-%d", term, idx))}
	}
	return out
}

func termsOf(log []Entry) []uint64 {
	out := make([]uint64, len(log))
	for i, e := range log {
		out[i] = e.Term
	}
	return out
}

// propose sends a command to the given node, which must be the leader.
func (c *testCluster) propose(id NodeID, cmd string) uint64 {
	c.t.Helper()
	idx, _, err := c.node(id).Propose([]byte(cmd))
	if err != nil {
		c.t.Fatalf("Propose(%q) on %s: %v", cmd, id, err)
	}
	return idx
}

// waitCommitted waits until every given node (default: all running) has a
// commit index of at least idx.
func (c *testCluster) waitCommitted(idx uint64, ids ...NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	eventually(c.t, waitLong, fmt.Sprintf("commit index %d on %v", idx, ids), func() bool {
		for _, id := range ids {
			if c.status(id).CommitIndex < idx {
				return false
			}
		}
		return true
	})
}

// waitLogsEqual waits until the given nodes (default: all running) hold
// identical logs, and returns that log.
func (c *testCluster) waitLogsEqual(ids ...NodeID) []Entry {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	var agreed []Entry
	eventually(c.t, waitLong, fmt.Sprintf("identical logs on %v", ids), func() bool {
		agreed = c.logOf(ids[0])
		for _, id := range ids[1:] {
			if !sameEntries(agreed, c.logOf(id)) {
				return false
			}
		}
		return true
	})
	return agreed
}

// checkLogMatching verifies the Log Matching property between every pair of
// running nodes: if two logs hold an entry with the same index and term, then
// all entries before it are identical too.
func (c *testCluster) checkLogMatching() {
	c.t.Helper()
	ids := c.running()
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			a, b := c.logOf(ids[i]), c.logOf(ids[j])
			for k := min(len(a), len(b)) - 1; k >= 0; k-- {
				if a[k].Term == b[k].Term {
					if !sameEntries(a[:k+1], b[:k+1]) {
						c.t.Errorf("LOG MATCHING VIOLATED between %s and %s at index %d", ids[i], ids[j], k+1)
					}
					break
				}
			}
		}
	}
}

// ---- state machine recording ----

type appliedCmd struct {
	index uint64
	cmd   string
}

// recordSM is a StateMachine that remembers everything applied to it. Its
// result for a command is "ok:" plus the command.
type recordSM struct {
	mu      sync.Mutex
	applied []appliedCmd
	failOn  string // if non-empty, Apply returns an error for this command
}

func (r *recordSM) Apply(index uint64, command []byte) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failOn != "" && string(command) == r.failOn {
		return nil, fmt.Errorf("simulated state machine failure on %q", command)
	}
	r.applied = append(r.applied, appliedCmd{index, string(command)})
	return []byte("ok:" + string(command)), nil
}

func (r *recordSM) snapshot() []appliedCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]appliedCmd(nil), r.applied...)
}

func (c *testCluster) smOf(id NodeID) *recordSM {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sms[id]
}

// checkStateMachineSafety verifies the invariant that matters most: no two
// state machines, on any node, ever apply different commands at the same index,
// and no state machine applies the same index twice or out of order.
func (c *testCluster) checkStateMachineSafety() {
	c.t.Helper()
	c.mu.Lock()
	all := append([]*recordSM(nil), c.allSMs...)
	c.mu.Unlock()

	byIndex := map[uint64]string{}
	for _, sm := range all {
		var prev uint64
		for _, a := range sm.snapshot() {
			if a.index <= prev {
				c.t.Errorf("STATE MACHINE SAFETY VIOLATED: index %d applied after %d (out of order or twice)", a.index, prev)
			}
			prev = a.index
			if other, ok := byIndex[a.index]; ok && other != a.cmd {
				c.t.Errorf("STATE MACHINE SAFETY VIOLATED: index %d applied as %q on one node and %q on another", a.index, other, a.cmd)
			}
			byIndex[a.index] = a.cmd
		}
	}
}

// waitApplied waits until every given node (default: all running) has applied
// every entry up to idx.
func (c *testCluster) waitApplied(idx uint64, ids ...NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.running()
	}
	eventually(c.t, waitLong, fmt.Sprintf("last applied >= %d on %v", idx, ids), func() bool {
		for _, id := range ids {
			if c.status(id).LastApplied < idx {
				return false
			}
		}
		return true
	})
}
