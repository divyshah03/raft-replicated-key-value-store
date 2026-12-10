package raft

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// MemNetwork is an in-process network for tests. Nodes call each other through
// it with no sockets, and the test can break it on purpose: crash-style
// disconnects, partitions, one-way link failures, delays, drops and duplicates.
// Fault randomness comes from a seeded generator so runs can be repeated.
//
// Behavior of a fault, chosen to resemble a real network:
//   - Disconnect: the call fails immediately (like "connection refused").
//   - Partition, Block, drops: the message is silently lost, so the caller
//     waits until its context times out.
type MemNetwork struct {
	mu       sync.Mutex
	handlers map[NodeID]RPCHandler
	down     map[NodeID]bool
	blocked  map[link]bool
	group    map[NodeID]int // set by Partition; nodes in different groups cannot talk
	delayMin time.Duration
	delayMax time.Duration
	dropRate float64
	dupRate  float64
	rng      *rand.Rand
}

type link struct{ from, to NodeID }

// NewMemNetwork returns a healthy network. seed drives delay, drop and
// duplicate decisions.
func NewMemNetwork(seed int64) *MemNetwork {
	return &MemNetwork{
		handlers: map[NodeID]RPCHandler{},
		down:     map[NodeID]bool{},
		blocked:  map[link]bool{},
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Register makes h the receiver for requests addressed to id. Registering again
// replaces the old handler, which is how a restarted node takes its place.
func (n *MemNetwork) Register(id NodeID, h RPCHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Endpoint returns the Transport that node id uses to send requests.
func (n *MemNetwork) Endpoint(id NodeID) Transport { return &memEndpoint{net: n, from: id} }

// Disconnect cuts a node off in both directions, like a crashed machine.
func (n *MemNetwork) Disconnect(id NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.down[id] = true
}

// Connect undoes Disconnect.
func (n *MemNetwork) Connect(id NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.down, id)
}

// Partition splits the network into the given groups. Nodes in different groups
// cannot talk; nodes not listed in any group form one extra group together.
func (n *MemNetwork) Partition(groups ...[]NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[NodeID]int{}
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i + 1
		}
	}
}

// Heal removes any partition and any one-way blocks.
func (n *MemNetwork) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = nil
	n.blocked = map[link]bool{}
}

// Block drops everything sent from one node to another, in that direction only.
func (n *MemNetwork) Block(from, to NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[link{from, to}] = true
}

// SetDelay makes every message take a random time between min and max.
func (n *MemNetwork) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delayMin, n.delayMax = min, max
}

// SetDropRate loses each message (request or reply) with probability p.
func (n *MemNetwork) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// SetDuplicateRate delivers each request a second time with probability p.
func (n *MemNetwork) SetDuplicateRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dupRate = p
}

// linkOK reports whether a message can currently travel from one node to
// another. Caller holds n.mu.
func (n *MemNetwork) linkOK(from, to NodeID) bool {
	if n.down[from] || n.down[to] || n.blocked[link{from, to}] {
		return false
	}
	return n.group == nil || n.group[from] == n.group[to]
}

func (n *MemNetwork) delay() time.Duration {
	if n.delayMax <= n.delayMin {
		return n.delayMin
	}
	return n.delayMin + time.Duration(n.rng.Int63n(int64(n.delayMax-n.delayMin)))
}

// fate is everything random about one call, decided up front under the lock so
// the rng is only used from one place.
type fate struct {
	handler                  RPCHandler
	dropRequest, dropReply   bool
	duplicate                bool
	requestDelay, replyDelay time.Duration
}

func (n *MemNetwork) decide(from, to NodeID) (fate, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h, ok := n.handlers[to]
	if !ok || n.down[from] || n.down[to] {
		return fate{}, fmt.Errorf("%w: %s", ErrUnreachable, to)
	}
	return fate{
		handler:      h,
		dropRequest:  n.rng.Float64() < n.dropRate,
		dropReply:    n.rng.Float64() < n.dropRate,
		duplicate:    n.rng.Float64() < n.dupRate,
		requestDelay: n.delay(),
		replyDelay:   n.delay(),
	}, nil
}

func (n *MemNetwork) canDeliver(from, to NodeID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.linkOK(from, to)
}

// memCall sends one request through the network. invoke runs the handler.
// The call runs on its own goroutine so the caller can give up at its deadline
// while the request may still be delivered, just as on a real network.
func memCall[T any](ctx context.Context, n *MemNetwork, from, to NodeID, invoke func(RPCHandler) (T, error)) (T, error) {
	var zero T
	f, err := n.decide(from, to)
	if err != nil {
		return zero, err
	}

	type result struct {
		val T
		err error
	}
	done := make(chan result, 1)
	go func() {
		time.Sleep(f.requestDelay)
		// Checked at delivery time: a message in flight when a partition
		// starts is lost.
		if f.dropRequest || !n.canDeliver(from, to) {
			return
		}
		if f.duplicate {
			go func() { _, _ = invoke(f.handler) }()
		}
		val, err := invoke(f.handler)
		time.Sleep(f.replyDelay)
		if f.dropReply || !n.canDeliver(to, from) {
			return // the request was handled, but the caller never hears back
		}
		done <- result{val, err}
	}()

	select {
	case r := <-done:
		return r.val, r.err
	case <-ctx.Done():
		return zero, fmt.Errorf("%w: %s: %v", ErrUnreachable, to, ctx.Err())
	}
}

type memEndpoint struct {
	net  *MemNetwork
	from NodeID
}

func (e *memEndpoint) RequestVote(ctx context.Context, to NodeID, args RequestVoteArgs) (RequestVoteReply, error) {
	return memCall(ctx, e.net, e.from, to, func(h RPCHandler) (RequestVoteReply, error) {
		return h.HandleRequestVote(args)
	})
}

func (e *memEndpoint) AppendEntries(ctx context.Context, to NodeID, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return memCall(ctx, e.net, e.from, to, func(h RPCHandler) (AppendEntriesReply, error) {
		return h.HandleAppendEntries(args)
	})
}
