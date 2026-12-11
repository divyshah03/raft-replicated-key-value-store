// Package raft implements the Raft consensus algorithm for LogKV.
package raft

// NodeID names a node in the cluster. The empty string means "no node", which
// is how an unset votedFor is represented.
type NodeID string

// Entry is one slot of the replicated log. Index starts at 1 (index 0 is the
// "before the first entry" position used by Raft's consistency check).
type Entry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command []byte `json:"command"` // opaque to Raft; the state machine decodes it (base64 in JSON)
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

// RequestVoteArgs is sent by a candidate to ask for a vote (Figure 2).
type RequestVoteArgs struct {
	Term         uint64 `json:"term"`
	CandidateID  NodeID `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

type RequestVoteReply struct {
	Term    uint64 `json:"term"` // the voter's term, so a stale candidate can update itself
	Granted bool   `json:"granted"`
}

// AppendEntriesArgs is sent by a leader to replicate entries. With no entries
// it is a heartbeat.
type AppendEntriesArgs struct {
	Term         uint64  `json:"term"`
	LeaderID     NodeID  `json:"leader_id"`
	PrevLogIndex uint64  `json:"prev_log_index"`
	PrevLogTerm  uint64  `json:"prev_log_term"`
	Entries      []Entry `json:"entries"`
	LeaderCommit uint64  `json:"leader_commit"`
}

type AppendEntriesReply struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
	// LastIndex is a hint for the leader when Success is false: the highest
	// index the follower could possibly share with the leader. It lets the
	// leader skip back in one step instead of one entry per round trip.
	LastIndex uint64 `json:"last_index"`
}
