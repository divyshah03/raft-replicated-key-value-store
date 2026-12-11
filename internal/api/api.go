// Package api is the client-facing HTTP interface of a LogKV node.
//
//	PUT    /kv/{key}   body = value        -> 204
//	GET    /kv/{key}                       -> 200 + value, or 404
//	DELETE /kv/{key}                       -> 204
//	GET    /status                         -> JSON describing this node
//	GET    /healthz                        -> 200 if the node is running
//
// Writes must carry two headers so a retried request is never applied twice:
//
//	X-Client-ID:   a string that identifies the client (random, stable for its life)
//	X-Request-ID:  a number that starts at 1 and grows by one per new request; a
//	               retry of a request re-sends the SAME number
//
// Only the Raft leader answers. A follower replies 307 Temporary Redirect with a
// Location header pointing at the leader (method and body are preserved by a
// redirect-following client), or 503 with Retry-After if no leader is known yet.
// Reads go through the Raft log as well, so they are ordered with writes and are
// linearizable.
package api

import (
	"context"

	"logkv/internal/raft"
)

// Op is the kind of request.
type Op int

const (
	OpPut Op = iota + 1
	OpDelete
	OpGet
)

// Request is one client operation, after the HTTP layer has parsed it.
type Request struct {
	Op       Op
	ClientID string
	Seq      uint64
	Key      []byte
	Value    []byte
}

// Status is the outcome of a request that was committed and applied.
type Status int

const (
	StatusOK Status = iota
	StatusNotFound
	StatusInvalid // the request itself was unacceptable; Message says why
	StatusStale   // a newer request from this client was already applied
)

// Response is what the state machine answered.
type Response struct {
	Status  Status
	Value   []byte // Get: the value
	Message string
}

// Backend is what the HTTP layer needs from the rest of the node. The cluster
// package implements it on top of Raft; tests use fakes.
//
// Execute should return the raft package's errors unchanged (ErrNotLeader,
// ErrLeadershipLost, ErrNodeFailed, ErrStopped) or a context error, because the
// HTTP layer chooses its response from them.
type Backend interface {
	Execute(ctx context.Context, req Request) (Response, error)
	Status() raft.Status
}

// Headers used by clients.
const (
	HeaderClientID  = "X-Client-ID"
	HeaderRequestID = "X-Request-ID"
	HeaderLeader    = "X-Leader-ID" // set on redirects, to tell the client who the leader is
)
