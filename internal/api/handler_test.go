package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"logkv/internal/raft"
)

// fakeBackend records requests and answers with whatever the test configures.
type fakeBackend struct {
	mu     sync.Mutex
	got    []Request
	answer func(ctx context.Context, req Request) (Response, error)
	status raft.Status
}

func (f *fakeBackend) Execute(ctx context.Context, req Request) (Response, error) {
	f.mu.Lock()
	f.got = append(f.got, req)
	answer := f.answer
	f.mu.Unlock()
	if answer == nil {
		return Response{}, nil
	}
	return answer(ctx, req)
}

func (f *fakeBackend) Status() raft.Status { return f.status }

func (f *fakeBackend) requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.got...)
}

func respond(r Response, err error) func(context.Context, Request) (Response, error) {
	return func(context.Context, Request) (Response, error) { return r, err }
}

func newServer(t *testing.T, b *fakeBackend, mutate ...func(*Config)) *httptest.Server {
	t.Helper()
	cfg := Config{Backend: b, PeerURLs: map[raft.NodeID]string{"n2": "http://leader.example:9000"}}
	for _, m := range mutate {
		m(&cfg)
	}
	srv := httptest.NewServer(NewHandler(cfg))
	t.Cleanup(srv.Close)
	return srv
}

// noRedirects stops the test client from following 307s so tests can inspect them.
var noRedirects = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func do(t *testing.T, method, url string, body string, headers map[string]string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := noRedirects.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, string(data)
}

var ids = map[string]string{HeaderClientID: "alice", HeaderRequestID: "7"}

func TestPutGetDeleteMapToBackendRequests(t *testing.T) {
	b := &fakeBackend{answer: func(_ context.Context, req Request) (Response, error) {
		if req.Op == OpGet {
			return Response{Status: StatusOK, Value: []byte("the value")}, nil
		}
		return Response{Status: StatusOK}, nil
	}}
	srv := newServer(t, b)

	if resp, _ := do(t, "PUT", srv.URL+"/kv/color", "blue", ids); resp.StatusCode != http.StatusNoContent {
		t.Errorf("PUT status = %d, want 204", resp.StatusCode)
	}
	resp, body := do(t, "GET", srv.URL+"/kv/color", "", ids)
	if resp.StatusCode != http.StatusOK || body != "the value" {
		t.Errorf("GET = %d %q, want 200 and the value", resp.StatusCode, body)
	}
	if resp, _ := do(t, "DELETE", srv.URL+"/kv/color", "", ids); resp.StatusCode != http.StatusNoContent {
		t.Errorf("DELETE status = %d, want 204", resp.StatusCode)
	}

	got := b.requests()
	if len(got) != 3 {
		t.Fatalf("backend saw %d requests, want 3", len(got))
	}
	want := []Request{
		{Op: OpPut, ClientID: "alice", Seq: 7, Key: []byte("color"), Value: []byte("blue")},
		{Op: OpGet, ClientID: "alice", Seq: 7, Key: []byte("color")},
		{Op: OpDelete, ClientID: "alice", Seq: 7, Key: []byte("color")},
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.Op != w.Op || g.ClientID != w.ClientID || g.Seq != w.Seq || !bytes.Equal(g.Key, w.Key) || !bytes.Equal(g.Value, w.Value) {
			t.Errorf("request %d = %+v, want %+v", i, g, w)
		}
	}
}

func TestGetOfMissingKeyIs404(t *testing.T) {
	srv := newServer(t, &fakeBackend{answer: respond(Response{Status: StatusNotFound}, nil)})
	if resp, _ := do(t, "GET", srv.URL+"/kv/nope", "", ids); resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func TestRequestIDHeaderRules(t *testing.T) {
	b := &fakeBackend{}
	srv := newServer(t, b)
	cases := []struct {
		name    string
		method  string
		headers map[string]string
		want    int
	}{
		{"write without ids", "PUT", nil, 400},
		{"delete without ids", "DELETE", nil, 400},
		{"write with only the client id", "PUT", map[string]string{HeaderClientID: "a"}, 400},
		{"write with only the request id", "PUT", map[string]string{HeaderRequestID: "1"}, 400},
		{"request id zero", "PUT", map[string]string{HeaderClientID: "a", HeaderRequestID: "0"}, 400},
		{"request id not a number", "PUT", map[string]string{HeaderClientID: "a", HeaderRequestID: "abc"}, 400},
		{"request id negative", "PUT", map[string]string{HeaderClientID: "a", HeaderRequestID: "-3"}, 400},
		{"request id too big", "PUT", map[string]string{HeaderClientID: "a", HeaderRequestID: "99999999999999999999999"}, 400},
		{"read without ids is fine", "GET", nil, 200},
		{"read with half the ids", "GET", map[string]string{HeaderClientID: "a"}, 400},
		{"valid write", "PUT", map[string]string{HeaderClientID: "a", HeaderRequestID: "1"}, 204},
		{"huge but valid request id", "PUT", map[string]string{HeaderClientID: "a", HeaderRequestID: "18446744073709551615"}, 204},
	}
	for _, tc := range cases {
		b.answer = respond(Response{Status: StatusOK}, nil)
		resp, body := do(t, tc.method, srv.URL+"/kv/k", "v", tc.headers)
		if resp.StatusCode != tc.want {
			t.Errorf("%s: status %d (%s), want %d", tc.name, resp.StatusCode, strings.TrimSpace(body), tc.want)
		}
	}
	// Rejected requests never reached the backend.
	for _, r := range b.requests() {
		if r.Op != OpGet && r.ClientID == "" {
			t.Errorf("a write without a client id reached the backend: %+v", r)
		}
	}
}

func TestKeysArriveByteForByte(t *testing.T) {
	b := &fakeBackend{answer: respond(Response{Status: StatusOK}, nil)}
	srv := newServer(t, b)
	// The path is sent exactly as written here (already percent-encoded).
	cases := map[string]string{
		"/kv/simple":            "simple",
		"/kv/with%20space":      "with space",
		"/kv/a%2Fb":             "a/b",
		"/kv/a/b/c":             "a/b/c",
		"/kv/a//b":              "a//b", // a router that "cleans" paths would redirect this
		"/kv/x/../y":            "x/../y",
		"/kv/%E2%9C%93-check":   "✓-check",
		"/kv/q%3Fmark%23hash":   "q?mark#hash",
		"/kv/%00%01binary%FF":   "\x00\x01binary\xff",
		"/kv/trailing/":         "trailing/",
		"/kv/percent%25literal": "percent%literal",
	}
	for path, want := range cases {
		before := len(b.requests())
		resp, _ := do(t, "PUT", srv.URL+path, "v", ids)
		if resp.StatusCode != http.StatusNoContent {
			t.Errorf("%s: status %d, want 204 (redirect or rewrite?)", path, resp.StatusCode)
			continue
		}
		got := b.requests()
		if len(got) != before+1 || string(got[len(got)-1].Key) != want {
			t.Errorf("%s: backend key = %q, want %q", path, got[len(got)-1].Key, want)
		}
	}
}

func TestEmptyKeyAndUnknownPaths(t *testing.T) {
	srv := newServer(t, &fakeBackend{})
	if resp, _ := do(t, "PUT", srv.URL+"/kv/", "v", ids); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("empty key: %d, want 400", resp.StatusCode)
	}
	if resp, _ := do(t, "GET", srv.URL+"/other", "", nil); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown path: %d, want 404", resp.StatusCode)
	}
	resp, _ := do(t, "POST", srv.URL+"/kv/k", "", ids)
	if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") == "" {
		t.Errorf("POST: %d allow=%q, want 405 with an Allow header", resp.StatusCode, resp.Header.Get("Allow"))
	}
}

func TestOversizedValueIsRefusedBeforeReachingTheBackend(t *testing.T) {
	b := &fakeBackend{}
	srv := newServer(t, b, func(c *Config) { c.MaxValueBytes = 100 })
	if resp, _ := do(t, "PUT", srv.URL+"/kv/k", strings.Repeat("x", 101), ids); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("status %d, want 413", resp.StatusCode)
	}
	if resp, _ := do(t, "PUT", srv.URL+"/kv/k", strings.Repeat("x", 100), ids); resp.StatusCode != http.StatusNoContent {
		t.Errorf("a value exactly at the limit: status %d, want 204", resp.StatusCode)
	}
	if n := len(b.requests()); n != 1 {
		t.Errorf("backend saw %d requests, want only the one within the limit", n)
	}
}

func TestFollowerRedirectsToTheLeader(t *testing.T) {
	b := &fakeBackend{answer: respond(Response{}, &raft.NotLeaderError{Leader: "n2"})}
	srv := newServer(t, b)
	resp, _ := do(t, "PUT", srv.URL+"/kv/a%2Fb?x=1", "v", ids)
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("status %d, want 307 (which keeps the method and body, unlike 301/302)", resp.StatusCode)
	}
	if got, want := resp.Header.Get("Location"), "http://leader.example:9000/kv/a%2Fb?x=1"; got != want {
		t.Errorf("Location = %q, want %q", got, want)
	}
	if resp.Header.Get(HeaderLeader) != "n2" {
		t.Errorf("%s = %q, want n2", HeaderLeader, resp.Header.Get(HeaderLeader))
	}
}

func TestUnknownLeaderIs503WithRetryAfter(t *testing.T) {
	for name, leader := range map[string]raft.NodeID{"leader not known yet": "", "leader without an address": "n9"} {
		b := &fakeBackend{answer: respond(Response{}, &raft.NotLeaderError{Leader: leader})}
		srv := newServer(t, b)
		resp, _ := do(t, "PUT", srv.URL+"/kv/k", "v", ids)
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
			t.Errorf("%s: status %d retry-after %q, want 503 with Retry-After", name, resp.StatusCode, resp.Header.Get("Retry-After"))
		}
	}
}

func TestBackendErrorsMapToStatusCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"leadership lost", raft.ErrLeadershipLost, 503},
		{"deadline exceeded", context.DeadlineExceeded, 504},
		{"node failed", fmt.Errorf("%w: disk", raft.ErrNodeFailed), 503},
		{"node stopped", raft.ErrStopped, 503},
		{"cancelled", context.Canceled, 503},
		{"anything else", errors.New("boom"), 500},
	}
	for _, tc := range cases {
		srv := newServer(t, &fakeBackend{answer: respond(Response{}, tc.err)})
		if resp, _ := do(t, "PUT", srv.URL+"/kv/k", "v", ids); resp.StatusCode != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}
}

func TestStateMachineVerdictsMapToStatusCodes(t *testing.T) {
	cases := []struct {
		name string
		resp Response
		want int
	}{
		{"invalid", Response{Status: StatusInvalid, Message: "key too large"}, 400},
		{"stale request id", Response{Status: StatusStale}, 409},
	}
	for _, tc := range cases {
		srv := newServer(t, &fakeBackend{answer: respond(tc.resp, nil)})
		resp, body := do(t, "PUT", srv.URL+"/kv/k", "v", ids)
		if resp.StatusCode != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
		if tc.resp.Message != "" && !strings.Contains(body, tc.resp.Message) {
			t.Errorf("%s: body %q does not explain the problem", tc.name, body)
		}
	}
}

func TestSlowCommitTimesOutWith504(t *testing.T) {
	b := &fakeBackend{answer: func(ctx context.Context, _ Request) (Response, error) {
		<-ctx.Done() // a cluster that never commits
		return Response{}, ctx.Err()
	}}
	srv := newServer(t, b, func(c *Config) { c.RequestTimeout = 50 * time.Millisecond })
	start := time.Now()
	resp, _ := do(t, "PUT", srv.URL+"/kv/k", "v", ids)
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Errorf("status %d, want 504", resp.StatusCode)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %v to give up", time.Since(start))
	}
}

func TestStatusAndHealthEndpoints(t *testing.T) {
	b := &fakeBackend{status: raft.Status{ID: "n1", Role: raft.Follower, Term: 4, Leader: "n2", CommitIndex: 10, LastApplied: 9, LastLogIndex: 11}}
	srv := newServer(t, b)

	resp, body := do(t, "GET", srv.URL+"/status", "", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err)
	}
	if got["id"] != "n1" || got["role"] != "follower" || got["term"] != float64(4) || got["leader"] != "n2" ||
		got["leader_url"] != "http://leader.example:9000" || got["commit_index"] != float64(10) {
		t.Errorf("status body = %v", got)
	}
	if resp, _ := do(t, "GET", srv.URL+"/healthz", "", nil); resp.StatusCode != 200 {
		t.Errorf("healthz: %d", resp.StatusCode)
	}
}
