package raft

import "time"

// Config holds everything a Node needs. Timing values are deliberately
// configurable so tests can use short timeouts instead of fixed sleeps.
type Config struct {
	ID    NodeID
	Peers []NodeID // every node in the cluster, including this one

	Persister Persister

	// ElectionTimeoutMin/Max bound the randomized time a follower waits for a
	// heartbeat before starting an election. HeartbeatInterval must be much
	// smaller than ElectionTimeoutMin.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration

	// Seed seeds this node's election-timeout randomness, so a test run can be
	// repeated. Give every node a different seed.
	Seed int64
}

// quorum is how many nodes make a majority of the cluster.
func (c *Config) quorum() int { return len(c.Peers)/2 + 1 }
