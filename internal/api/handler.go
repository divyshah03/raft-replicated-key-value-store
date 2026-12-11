package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"logkv/internal/raft"
)

// Config configures the HTTP handler.
type Config struct {
	Backend Backend

	// PeerURLs maps every node id to the base URL clients can reach it at, such
	// as "http://node2:8080". It is how a follower tells a client where the
	// leader is.
	PeerURLs map[raft.NodeID]string

	// MaxValueBytes limits a value's size (default 1 MiB). Large values make
	// Raft messages and the replicated log unwieldy.
	MaxValueBytes int64

	// RequestTimeout is how long a request may wait for its command to commit
	// (default 5 seconds).
	RequestTimeout time.Duration
}

const (
	defaultMaxValue = 1 << 20
	defaultTimeout  = 5 * time.Second
	keyPrefix       = "/kv/"
)

type handler struct {
	cfg Config
}

// NewHandler returns the http.Handler serving the client API.
func NewHandler(cfg Config) http.Handler {
	if cfg.MaxValueBytes <= 0 {
		cfg.MaxValueBytes = defaultMaxValue
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = defaultTimeout
	}
	h := &handler{cfg: cfg}
	// Routed by hand rather than with http.ServeMux, which "cleans" paths and
	// would redirect a key like "a//b" or "x/../y" to a different key.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, keyPrefix):
			h.serveKey(w, r)
		case r.URL.Path == "/status":
			h.serveStatus(w, r)
		case r.URL.Path == "/healthz":
			fmt.Fprintln(w, "ok")
		default:
			httpError(w, http.StatusNotFound, "unknown path; keys live under "+keyPrefix)
		}
	})
}

func (h *handler) serveKey(w http.ResponseWriter, r *http.Request) {
	var op Op
	switch r.Method {
	case http.MethodPut:
		op = OpPut
	case http.MethodDelete:
		op = OpDelete
	case http.MethodGet:
		op = OpGet
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		httpError(w, http.StatusMethodNotAllowed, "use GET, PUT or DELETE")
		return
	}

	key := strings.TrimPrefix(r.URL.Path, keyPrefix)
	if key == "" {
		httpError(w, http.StatusBadRequest, "the key must not be empty")
		return
	}

	clientID, seq, err := parseRequestID(r, op)
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}

	var value []byte
	if op == OpPut {
		r.Body = http.MaxBytesReader(w, r.Body, h.cfg.MaxValueBytes)
		value, err = io.ReadAll(r.Body)
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				httpError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("value larger than %d bytes", h.cfg.MaxValueBytes))
			} else {
				httpError(w, http.StatusBadRequest, "could not read the request body: "+err.Error())
			}
			return
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.cfg.RequestTimeout)
	defer cancel()
	resp, err := h.cfg.Backend.Execute(ctx, Request{Op: op, ClientID: clientID, Seq: seq, Key: []byte(key), Value: value})
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeResponse(w, op, resp)
}

// parseRequestID reads the dedup headers. Writes must carry them. Reads may
// omit both (reads change nothing, so repeating one is harmless), but a client
// that sends one header must send the other.
func parseRequestID(r *http.Request, op Op) (clientID string, seq uint64, err error) {
	clientID = r.Header.Get(HeaderClientID)
	rawSeq := r.Header.Get(HeaderRequestID)
	if clientID == "" && rawSeq == "" {
		if op == OpGet {
			return "", 0, nil
		}
		return "", 0, fmt.Errorf("writes need the %s and %s headers so a retry is not applied twice", HeaderClientID, HeaderRequestID)
	}
	if clientID == "" || rawSeq == "" {
		return "", 0, fmt.Errorf("send both %s and %s, or neither", HeaderClientID, HeaderRequestID)
	}
	seq, perr := strconv.ParseUint(rawSeq, 10, 64)
	if perr != nil || seq == 0 {
		return "", 0, fmt.Errorf("%s must be a whole number starting at 1", HeaderRequestID)
	}
	return clientID, seq, nil
}

func writeResponse(w http.ResponseWriter, op Op, resp Response) {
	switch resp.Status {
	case StatusOK:
		if op == OpGet {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(resp.Value)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case StatusNotFound:
		httpError(w, http.StatusNotFound, "key not found")
	case StatusInvalid:
		httpError(w, http.StatusBadRequest, resp.Message)
	case StatusStale:
		httpError(w, http.StatusConflict, "a newer request from this client was already applied; use a larger "+HeaderRequestID)
	default:
		httpError(w, http.StatusInternalServerError, "unexpected result")
	}
}

// writeError turns a Raft-level failure into the right HTTP response.
func (h *handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader):
		h.redirectToLeader(w, r, notLeader.Leader)
	case errors.Is(err, raft.ErrLeadershipLost):
		w.Header().Set("Retry-After", "1")
		httpError(w, http.StatusServiceUnavailable, "leadership changed before the outcome was known; retry with the same "+HeaderRequestID)
	case errors.Is(err, context.DeadlineExceeded):
		httpError(w, http.StatusGatewayTimeout, "timed out waiting for the cluster to commit; the request may still be applied, so retry with the same "+HeaderRequestID)
	case errors.Is(err, context.Canceled):
		httpError(w, http.StatusServiceUnavailable, "request cancelled")
	case errors.Is(err, raft.ErrStopped), errors.Is(err, raft.ErrNodeFailed):
		w.Header().Set("Retry-After", "1")
		httpError(w, http.StatusServiceUnavailable, "this node is out of service: "+err.Error())
	default:
		httpError(w, http.StatusInternalServerError, err.Error())
	}
}

func (h *handler) redirectToLeader(w http.ResponseWriter, r *http.Request, leader raft.NodeID) {
	base, ok := h.cfg.PeerURLs[leader]
	if leader == "" || !ok {
		w.Header().Set("Retry-After", "1")
		httpError(w, http.StatusServiceUnavailable, "no leader is known right now; retry shortly")
		return
	}
	w.Header().Set(HeaderLeader, string(leader))
	w.Header().Set("Location", strings.TrimRight(base, "/")+r.URL.RequestURI())
	// 307 (not 301/302) so the client repeats the same method with the same body.
	httpError(w, http.StatusTemporaryRedirect, "this node is not the leader; the leader is "+string(leader))
}

type statusJSON struct {
	ID          string `json:"id"`
	Role        string `json:"role"`
	Term        uint64 `json:"term"`
	Leader      string `json:"leader"`
	LeaderURL   string `json:"leader_url,omitempty"`
	CommitIndex uint64 `json:"commit_index"`
	LastApplied uint64 `json:"last_applied"`
	LastLog     uint64 `json:"last_log_index"`
	LeaderReady bool   `json:"leader_ready"`
	Failed      string `json:"failed,omitempty"`
}

func (h *handler) serveStatus(w http.ResponseWriter, r *http.Request) {
	st := h.cfg.Backend.Status()
	out := statusJSON{
		ID: string(st.ID), Role: st.Role.String(), Term: st.Term, Leader: string(st.Leader),
		LeaderURL: h.cfg.PeerURLs[st.Leader], CommitIndex: st.CommitIndex, LastApplied: st.LastApplied,
		LastLog: st.LastLogIndex, LeaderReady: st.LeaderReady,
	}
	if st.Failed != nil {
		out.Failed = st.Failed.Error()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// httpError writes a plain-text error body, which keeps curl output readable.
func httpError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	fmt.Fprintln(w, msg)
}
