package raft

import (
	"errors"
	"fmt"
	"time"
)

// Config holds everything a Node needs. Timing values are deliberately
// configurable so tests can use short timeouts instead of fixed sleeps.
type Config struct {
	ID    NodeID
	Peers []NodeID // every node in the cluster, including this one

	Persister Persister
	Transport Transport

	// StateMachine receives committed commands. It may be nil in tests that
	// only exercise consensus; entries are then just marked applied.
	StateMachine StateMachine

	// ElectionTimeoutMin/Max bound the randomized time a follower waits for a
	// heartbeat before starting an election. HeartbeatInterval must be much
	// smaller than ElectionTimeoutMin.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration

	// RPCTimeout bounds each outgoing RPC. Zero means ElectionTimeoutMin/2.
	RPCTimeout time.Duration

	// TickInterval is how often the election timer is checked. Zero means
	// ElectionTimeoutMin/10 (at least 1ms).
	TickInterval time.Duration

	// OnRoleChange, if set, is called whenever this node's role changes. It runs
	// while the node's lock is held, so it must be fast and must not call back
	// into the Node. Tests use it to record who was leader in which term.
	OnRoleChange func(id NodeID, term uint64, role Role)

	// Seed seeds this node's election-timeout randomness, so a test run can be
	// repeated. Give every node a different seed.
	Seed int64
}

// quorum is how many nodes make a majority of the cluster.
func (c *Config) quorum() int { return len(c.Peers)/2 + 1 }

func (c *Config) rpcTimeout() time.Duration {
	if c.RPCTimeout > 0 {
		return c.RPCTimeout
	}
	return c.ElectionTimeoutMin / 2
}

func (c *Config) tickInterval() time.Duration {
	if c.TickInterval > 0 {
		return c.TickInterval
	}
	if d := c.ElectionTimeoutMin / 10; d > time.Millisecond {
		return d
	}
	return time.Millisecond
}

// validate rejects configurations that cannot work, with a message saying why.
func (c *Config) validate() error {
	self := false
	seen := map[NodeID]bool{}
	for _, p := range c.Peers {
		if seen[p] {
			return fmt.Errorf("raft: duplicate peer %q", p)
		}
		seen[p] = true
		self = self || p == c.ID
	}
	switch {
	case c.ID == "":
		return errors.New("raft: Config.ID is required")
	case !self:
		return fmt.Errorf("raft: Config.Peers must include this node (%q)", c.ID)
	case c.Persister == nil:
		return errors.New("raft: Config.Persister is required")
	case c.Transport == nil:
		return errors.New("raft: Config.Transport is required")
	case c.HeartbeatInterval <= 0 || c.ElectionTimeoutMin <= 0:
		return errors.New("raft: HeartbeatInterval and ElectionTimeoutMin must be positive")
	case c.ElectionTimeoutMax < c.ElectionTimeoutMin:
		return errors.New("raft: ElectionTimeoutMax must be at least ElectionTimeoutMin")
	case c.HeartbeatInterval >= c.ElectionTimeoutMin:
		return errors.New("raft: HeartbeatInterval must be smaller than ElectionTimeoutMin")
	}
	return nil
}
