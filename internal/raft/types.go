// Package raft implements the Raft consensus algorithm for LogKV.
package raft

// NodeID names a node in the cluster. The empty string means "no node", which
// is how an unset votedFor is represented.
type NodeID string

// Entry is one slot of the replicated log. Index starts at 1 (index 0 is the
// "before the first entry" position used by Raft's consistency check).
type Entry struct {
	Index   uint64
	Term    uint64
	Command []byte // opaque to Raft; the state machine decodes it
}

// Role is what a node currently believes its job is.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}
