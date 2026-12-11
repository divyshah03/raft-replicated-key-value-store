// Package nettransport carries Raft RPCs over HTTP with JSON bodies, using only
// the standard library. It implements raft.Transport for sending (Client) and
// provides an http.Handler for receiving (Handler); the core raft package knows
// nothing about HTTP.
//
// Each RPC is one POST: /raft/requestvote or /raft/appendentries, with the
// request struct as the JSON body and the reply struct as the JSON response.
package nettransport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"logkv/internal/raft"
)

const (
	pathRequestVote   = "/raft/requestvote"
	pathAppendEntries = "/raft/appendentries"

	// DefaultMaxBody is the largest request or reply body accepted. A batch of
	// log entries is the biggest message; the API layer limits value sizes so
	// real batches are far smaller than this.
	DefaultMaxBody = 128 << 20
)

// Client sends Raft RPCs to peers over HTTP. It implements raft.Transport.
type Client struct {
	peers   map[raft.NodeID]string // node id -> base URL, e.g. "http://10.0.0.2:8080"
	http    *http.Client
	maxBody int64
}

var _ raft.Transport = (*Client)(nil)

// NewClient returns a Client that reaches each peer at the given base URL.
// Deadlines come from the context passed to each call, so the http.Client has no
// timeout of its own.
func NewClient(peers map[raft.NodeID]string) *Client {
	trimmed := make(map[raft.NodeID]string, len(peers))
	for id, u := range peers {
		trimmed[id] = strings.TrimRight(u, "/")
	}
	return &Client{
		peers: trimmed,
		http: &http.Client{Transport: &http.Transport{
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     30 * time.Second,
		}},
		maxBody: DefaultMaxBody,
	}
}

// Close releases idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

func (c *Client) RequestVote(ctx context.Context, to raft.NodeID, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	var reply raft.RequestVoteReply
	err := c.call(ctx, to, pathRequestVote, args, &reply)
	return reply, err
}

func (c *Client) AppendEntries(ctx context.Context, to raft.NodeID, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	var reply raft.AppendEntriesReply
	err := c.call(ctx, to, pathAppendEntries, args, &reply)
	return reply, err
}

func (c *Client) call(ctx context.Context, to raft.NodeID, path string, in, out any) error {
	base, ok := c.peers[to]
	if !ok {
		return fmt.Errorf("%w: no address for node %q", raft.ErrUnreachable, to)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", raft.ErrUnreachable, to, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%w: %s answered %d: %s", raft.ErrUnreachable, to, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	// Read one byte past the limit so an oversized reply is detected, not truncated into a confusing parse error.
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		return fmt.Errorf("%w: %s: reading reply: %v", raft.ErrUnreachable, to, err)
	}
	if int64(len(data)) > c.maxBody {
		return fmt.Errorf("nettransport: reply from %s exceeds %d bytes", to, c.maxBody)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("nettransport: bad reply from %s: %w", to, err)
	}
	return nil
}

// Handler serves the Raft RPC endpoints, passing requests to h (a raft.Node).
// maxBody limits a request body; zero means DefaultMaxBody.
func Handler(h raft.RPCHandler, maxBody int64) http.Handler {
	if maxBody <= 0 {
		maxBody = DefaultMaxBody
	}
	mux := http.NewServeMux()
	mux.HandleFunc(pathRequestVote, func(w http.ResponseWriter, r *http.Request) {
		var args raft.RequestVoteArgs
		if !readJSON(w, r, maxBody, &args) {
			return
		}
		reply, err := h.HandleRequestVote(args)
		writeJSON(w, reply, err)
	})
	mux.HandleFunc(pathAppendEntries, func(w http.ResponseWriter, r *http.Request) {
		var args raft.AppendEntriesArgs
		if !readJSON(w, r, maxBody, &args) {
			return
		}
		reply, err := h.HandleAppendEntries(args)
		writeJSON(w, reply, err)
	})
	return mux
}

// readJSON decodes the request body into v. On failure it writes the error
// response itself and returns false.
func readJSON(w http.ResponseWriter, r *http.Request, maxBody int64, v any) bool {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		}
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, reply any, err error) {
	if err != nil {
		// The node could not handle the request (stopped or failed). 503 tells
		// the caller to treat this peer as unavailable.
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(reply)
}
