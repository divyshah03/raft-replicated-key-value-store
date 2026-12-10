package raft

import (
	"context"
	"errors"
)

// Transport is how a node sends RPCs to its peers. A failure to get a reply
// (peer down, partitioned, timed out) is returned as an error; Raft treats it
// like a lost message and relies on retries and timeouts.
type Transport interface {
	RequestVote(ctx context.Context, to NodeID, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, to NodeID, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// RPCHandler is the receiving side, implemented by Node. A transport calls it
// when a request arrives from a peer. A non-nil error means the node could not
// handle the request (for example it is stopped); it is not a Raft "no" vote.
type RPCHandler interface {
	HandleRequestVote(args RequestVoteArgs) (RequestVoteReply, error)
	HandleAppendEntries(args AppendEntriesArgs) (AppendEntriesReply, error)
}

// ErrUnreachable is returned when a peer cannot be contacted at all.
var ErrUnreachable = errors.New("raft: peer unreachable")
