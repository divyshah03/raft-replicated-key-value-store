package raft

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// recorder is a stub RPCHandler that remembers what it received.
type recorder struct {
	mu    sync.Mutex
	votes []RequestVoteArgs
	err   error
}

func (r *recorder) HandleRequestVote(a RequestVoteArgs) (RequestVoteReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.votes = append(r.votes, a)
	if r.err != nil {
		return RequestVoteReply{}, r.err
	}
	return RequestVoteReply{Term: a.Term, Granted: true}, nil
}

func (r *recorder) HandleAppendEntries(a AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{Term: a.Term, Success: true}, nil
}

func (r *recorder) received() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.votes)
}

// newTestNet returns a network with nodes "a", "b", "c" registered.
func newTestNet(t *testing.T) (*MemNetwork, map[NodeID]*recorder) {
	t.Helper()
	net := NewMemNetwork(1)
	recs := map[NodeID]*recorder{}
	for _, id := range []NodeID{"a", "b", "c"} {
		recs[id] = &recorder{}
		net.Register(id, recs[id])
	}
	return net, recs
}

func vote(net *MemNetwork, from, to NodeID, timeout time.Duration) (RequestVoteReply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return net.Endpoint(from).RequestVote(ctx, to, RequestVoteArgs{Term: 7, CandidateID: from})
}

const (
	slow = 2 * time.Second       // generous: for calls that should succeed
	fast = 40 * time.Millisecond // short: for calls that should be lost
)

func TestMemNetworkDeliversRequestAndReply(t *testing.T) {
	net, recs := newTestNet(t)
	reply, err := vote(net, "a", "b", slow)
	if err != nil || !reply.Granted || reply.Term != 7 {
		t.Fatalf("reply = %+v, err = %v", reply, err)
	}
	if recs["b"].received() != 1 || recs["b"].votes[0].CandidateID != "a" {
		t.Fatalf("b did not receive the request intact: %+v", recs["b"].votes)
	}
}

func TestMemNetworkHandlerErrorReachesCaller(t *testing.T) {
	net, recs := newTestNet(t)
	boom := errors.New("boom")
	recs["b"].err = boom
	if _, err := vote(net, "a", "b", slow); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
}

func TestMemNetworkUnknownNode(t *testing.T) {
	net, _ := newTestNet(t)
	if _, err := vote(net, "a", "nobody", slow); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("err = %v, want ErrUnreachable", err)
	}
}

func TestMemNetworkDisconnect(t *testing.T) {
	net, recs := newTestNet(t)
	net.Disconnect("b")

	// Fails immediately in both directions, and nothing is delivered.
	start := time.Now()
	if _, err := vote(net, "a", "b", slow); !errors.Is(err, ErrUnreachable) {
		t.Errorf("a->b err = %v, want ErrUnreachable", err)
	}
	if _, err := vote(net, "b", "a", slow); !errors.Is(err, ErrUnreachable) {
		t.Errorf("b->a err = %v, want ErrUnreachable", err)
	}
	if time.Since(start) > slow/2 {
		t.Error("a disconnected node should fail fast, not wait for the timeout")
	}
	if recs["b"].received() != 0 || recs["a"].received() != 0 {
		t.Error("requests were delivered across a disconnect")
	}

	net.Connect("b")
	if _, err := vote(net, "a", "b", slow); err != nil {
		t.Fatalf("after Connect: %v", err)
	}
}

func TestMemNetworkPartitionAndHeal(t *testing.T) {
	net, recs := newTestNet(t)
	net.Partition([]NodeID{"a", "b"}, []NodeID{"c"})

	if _, err := vote(net, "a", "b", slow); err != nil {
		t.Errorf("within a group: %v", err)
	}
	if _, err := vote(net, "a", "c", fast); err == nil {
		t.Error("a->c crossed the partition")
	}
	if _, err := vote(net, "c", "a", fast); err == nil {
		t.Error("c->a crossed the partition")
	}
	if recs["c"].received() != 0 || recs["a"].received() != 0 {
		t.Error("requests were delivered across the partition")
	}

	net.Heal()
	if _, err := vote(net, "a", "c", slow); err != nil {
		t.Errorf("after Heal: %v", err)
	}
}

// Blocking one direction breaks RPCs in both directions, in different ways,
// because an RPC needs a working path for the request AND for the reply. That
// asymmetry (one side acts on a request whose reply is lost) is a real failure
// mode that two-way partitions never produce.
func TestMemNetworkOneWayBlock(t *testing.T) {
	net, recs := newTestNet(t)
	net.Block("a", "b") // everything travelling from a to b is dropped

	// a -> b: the request itself is lost, so b never sees it.
	if _, err := vote(net, "a", "b", fast); err == nil {
		t.Error("a->b should fail: the request path is blocked")
	}
	consistently(t, 20*time.Millisecond, "b receives nothing", func() bool { return recs["b"].received() == 0 })

	// b -> a: the request arrives and a handles it, but a's reply has to travel
	// a -> b, which is blocked, so b times out without ever hearing back.
	if _, err := vote(net, "b", "a", fast); err == nil {
		t.Error("b->a should time out: the reply path is blocked")
	}
	eventually(t, slow, "a to have handled the request whose reply was lost", func() bool { return recs["a"].received() == 1 })

	// An unrelated pair is unaffected.
	if _, err := vote(net, "a", "c", slow); err != nil {
		t.Errorf("a->c: %v", err)
	}

	net.Heal()
	if _, err := vote(net, "a", "b", slow); err != nil {
		t.Errorf("after Heal: %v", err)
	}
}

func TestMemNetworkDelayPastDeadlineStillDelivers(t *testing.T) {
	net, recs := newTestNet(t)
	net.SetDelay(100*time.Millisecond, 100*time.Millisecond)

	if _, err := vote(net, "a", "b", 10*time.Millisecond); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("err = %v, want a timeout error", err)
	}
	// The caller gave up, but the message was still in flight and arrives.
	eventually(t, slow, "the delayed request to arrive", func() bool { return recs["b"].received() == 1 })

	if _, err := vote(net, "a", "b", slow); err != nil {
		t.Errorf("with a deadline longer than the delay: %v", err)
	}
}

func TestMemNetworkDuplicates(t *testing.T) {
	net, recs := newTestNet(t)
	net.SetDuplicateRate(1)
	if _, err := vote(net, "a", "b", slow); err != nil {
		t.Fatal(err)
	}
	eventually(t, slow, "the duplicate to be delivered", func() bool { return recs["b"].received() == 2 })
}

// With the same seed and the same sequence of calls, the same messages are lost.
func TestMemNetworkDropsAreReproducible(t *testing.T) {
	pattern := func(seed int64) []bool {
		net := NewMemNetwork(seed)
		net.Register("a", &recorder{})
		net.Register("b", &recorder{})
		net.SetDropRate(0.4)
		var got []bool
		for i := 0; i < 30; i++ {
			_, err := vote(net, "a", "b", 5*time.Millisecond)
			got = append(got, err == nil)
		}
		return got
	}
	equal := func(x, y []bool) bool {
		for i := range x {
			if x[i] != y[i] {
				return false
			}
		}
		return true
	}
	first := pattern(42)
	if !equal(first, pattern(42)) {
		t.Error("same seed gave different drop patterns")
	}
	if equal(first, pattern(43)) {
		t.Error("different seeds gave identical drop patterns (very unlikely)")
	}
	delivered := 0
	for _, ok := range first {
		if ok {
			delivered++
		}
	}
	if delivered == 0 || delivered == len(first) {
		t.Errorf("drop rate 0.4 delivered %d of %d", delivered, len(first))
	}
}

func TestEventuallyAndConsistently(t *testing.T) {
	n := 0
	eventually(t, time.Second, "counter to reach 3", func() bool { n++; return n >= 3 })
	consistently(t, 10*time.Millisecond, "true stays true", func() bool { return true })
}
