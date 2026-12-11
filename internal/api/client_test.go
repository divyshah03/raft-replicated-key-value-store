package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// scriptedServer answers each request by calling handle, and records every
// request's method, path, request id and body.
type scriptedServer struct {
	*httptest.Server
	mu    sync.Mutex
	calls []seenCall
}

type seenCall struct {
	method, path, clientID string
	seq                    uint64
	body                   string
}

func newScripted(t *testing.T, handle func(n int, w http.ResponseWriter, r *http.Request)) *scriptedServer {
	t.Helper()
	s := &scriptedServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seq, _ := strconv.ParseUint(r.Header.Get(HeaderRequestID), 10, 64)
		s.mu.Lock()
		s.calls = append(s.calls, seenCall{r.Method, r.URL.EscapedPath(), r.Header.Get(HeaderClientID), seq, string(body)})
		n := len(s.calls)
		s.mu.Unlock()
		handle(n, w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *scriptedServer) seen() []seenCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]seenCall(nil), s.calls...)
}

func fastOpts() ClientOptions {
	return ClientOptions{ClientID: "test-client", RetryDelay: time.Millisecond, AttemptTimeout: 2 * time.Second}
}

func ctxFor(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func ok204(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }

func TestClientSendsIdentityAndIncrementsTheRequestID(t *testing.T) {
	srv := newScripted(t, ok204)
	c := NewClient([]string{srv.URL}, fastOpts())
	ctx := ctxFor(t, 5*time.Second)

	for i := 0; i < 3; i++ {
		if err := c.Put(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	calls := srv.seen()
	if len(calls) != 4 {
		t.Fatalf("%d calls, want 4", len(calls))
	}
	for i, call := range calls {
		if call.clientID != "test-client" || call.seq != uint64(i+1) {
			t.Errorf("call %d: client %q seq %d, want test-client and %d", i, call.clientID, call.seq, i+1)
		}
	}
	if calls[0].body != "v" || calls[3].method != "DELETE" {
		t.Errorf("unexpected calls: %+v", calls)
	}
}

func TestClientGetReturnsValueOrNotFound(t *testing.T) {
	srv := newScripted(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "present") {
			_, _ = w.Write([]byte("hello"))
			return
		}
		http.Error(w, "key not found", http.StatusNotFound)
	})
	c := NewClient([]string{srv.URL}, fastOpts())
	ctx := ctxFor(t, 5*time.Second)

	v, found, err := c.Get(ctx, "present")
	if err != nil || !found || string(v) != "hello" {
		t.Fatalf("Get(present) = %q, %v, %v", v, found, err)
	}
	if v, found, err := c.Get(ctx, "absent"); err != nil || found || v != nil {
		t.Fatalf("Get(absent) = %q, %v, %v; want not found and no error", v, found, err)
	}
}

func TestClientEscapesAwkwardKeys(t *testing.T) {
	srv := newScripted(t, ok204)
	c := NewClient([]string{srv.URL}, fastOpts())
	ctx := ctxFor(t, 5*time.Second)
	for _, key := range []string{"a b", "a/b", "q?x#y", "100%", "naïve", "../escape"} {
		if err := c.Put(ctx, key, nil); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	// What the server decodes must be exactly what was put.
	got := srv.seen()
	for i, key := range []string{"a b", "a/b", "q?x#y", "100%", "naïve", "../escape"} {
		decoded, err := urlUnescape(strings.TrimPrefix(got[i].path, "/kv/"))
		if err != nil || decoded != key {
			t.Errorf("key %q arrived as %q (%v), path %s", key, decoded, err, got[i].path)
		}
	}
}

func urlUnescape(s string) (string, error) {
	r := httptest.NewRequest("GET", "http://x/"+s, nil)
	return strings.TrimPrefix(r.URL.Path, "/"), nil
}

// The whole point of the client: a retry carries the same request id, so the
// cluster can recognize it. A new operation gets the next id.
func TestClientRetriesWithTheSameRequestID(t *testing.T) {
	srv := newScripted(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			http.Error(w, "leadership changed", http.StatusServiceUnavailable)
		case 2:
			http.Error(w, "timed out", http.StatusGatewayTimeout)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	c := NewClient([]string{srv.URL}, fastOpts())
	ctx := ctxFor(t, 5*time.Second)

	if err := c.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := c.Put(ctx, "k", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	calls := srv.seen()
	if len(calls) != 4 {
		t.Fatalf("%d calls, want 4 (3 attempts for the first put, 1 for the second)", len(calls))
	}
	for i := 0; i < 3; i++ {
		if calls[i].seq != 1 || calls[i].body != "v" {
			t.Errorf("attempt %d: seq %d body %q, want the same request (1, v) every time", i, calls[i].seq, calls[i].body)
		}
	}
	if calls[3].seq != 2 {
		t.Errorf("next operation used seq %d, want 2", calls[3].seq)
	}
}

func TestClientFollowsRedirectToTheLeaderAndRemembersIt(t *testing.T) {
	leader := newScripted(t, ok204)
	follower := newScripted(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", leader.URL+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	c := NewClient([]string{follower.URL}, fastOpts()) // only knows the follower
	ctx := ctxFor(t, 5*time.Second)

	if err := c.Put(ctx, "k", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if got := leader.seen(); len(got) != 1 || got[0].body != "payload" || got[0].method != "PUT" || got[0].seq != 1 {
		t.Fatalf("leader saw %+v, want the PUT with its body and request id", got)
	}
	// Next time it goes straight to the leader.
	if err := c.Put(ctx, "k", []byte("again")); err != nil {
		t.Fatal(err)
	}
	if n := len(follower.seen()); n != 1 {
		t.Errorf("the follower was contacted %d times, want only the first", n)
	}
	if n := len(leader.seen()); n != 2 {
		t.Errorf("the leader got %d requests, want 2", n)
	}
}

func TestClientSkipsDeadNodes(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	alive := newScripted(t, ok204)

	c := NewClient([]string{deadURL, alive.URL}, fastOpts())
	if err := c.Put(ctxFor(t, 5*time.Second), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if len(alive.seen()) != 1 {
		t.Errorf("the live node saw %d requests", len(alive.seen()))
	}
}

func TestClientDoesNotRetryPermanentErrors(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusConflict, http.StatusRequestEntityTooLarge, http.StatusMethodNotAllowed} {
		status := status
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			srv := newScripted(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "no way", status)
			})
			c := NewClient([]string{srv.URL}, fastOpts())
			err := c.Put(ctxFor(t, 5*time.Second), "k", []byte("v"))
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != status || !strings.Contains(apiErr.Message, "no way") {
				t.Fatalf("err = %v, want an APIError with status %d", err, status)
			}
			if n := len(srv.seen()); n != 1 {
				t.Errorf("%d attempts, want exactly 1 (retrying cannot help)", n)
			}
		})
	}
}

func TestClientGivesUpWhenTheContextEnds(t *testing.T) {
	srv := newScripted(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no leader", http.StatusServiceUnavailable)
	})
	c := NewClient([]string{srv.URL}, fastOpts())
	start := time.Now()
	err := c.Put(ctxFor(t, 150*time.Millisecond), "k", []byte("v"))
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "no leader") {
		t.Fatalf("err = %v, want a deadline error mentioning the last failure", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %v", time.Since(start))
	}
}

func TestClientSurvivesARedirectLoop(t *testing.T) {
	var a, b *scriptedServer
	a = newScripted(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", b.URL+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	b = newScripted(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", a.URL+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	c := NewClient([]string{a.URL}, fastOpts())
	done := make(chan error, 1)
	go func() { done <- c.Put(ctxFor(t, 300*time.Millisecond), "k", []byte("v")) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a redirect loop cannot succeed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the client spun forever in a redirect loop")
	}
}

func TestClientLearnsNodesItWasNotToldAbout(t *testing.T) {
	leader := newScripted(t, ok204)
	follower := newScripted(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", leader.URL+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	c := NewClient([]string{follower.URL}, fastOpts())
	if err := c.Put(ctxFor(t, 5*time.Second), "k", nil); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.endpoints) != 2 || c.endpoints[c.target] != leader.URL {
		t.Errorf("endpoints = %v target = %d; the redirect target should have been added and chosen", c.endpoints, c.target)
	}
}

func TestClientSerializesConcurrentUse(t *testing.T) {
	var inFlight, maxInFlight atomic.Int32
	var seqs sync.Map
	srv := newScripted(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := maxInFlight.Load()
			if n <= m || maxInFlight.CompareAndSwap(m, n) {
				break
			}
		}
		seqs.Store(r.Header.Get(HeaderRequestID), true)
		time.Sleep(2 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	})
	c := NewClient([]string{srv.URL}, fastOpts())
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if err := c.Put(ctxFor(t, 10*time.Second), fmt.Sprintf("k%d-%d", i, j), nil); err != nil {
					t.Errorf("Put: %v", err)
				}
			}
		}(i)
	}
	wg.Wait()
	if got := maxInFlight.Load(); got != 1 {
		t.Errorf("%d requests were in flight at once; a client must run one at a time", got)
	}
	count := 0
	seqs.Range(func(_, _ any) bool { count++; return true })
	if count != 40 {
		t.Errorf("%d distinct request ids for 40 operations", count)
	}
}

func TestClientWithNoEndpointsFailsClearly(t *testing.T) {
	c := NewClient(nil, fastOpts())
	if err := c.Put(ctxFor(t, time.Second), "k", nil); err == nil {
		t.Fatal("expected an error")
	}
}

func TestNewClientGeneratesDistinctIDs(t *testing.T) {
	a, b := NewClient([]string{"http://x"}, ClientOptions{}), NewClient([]string{"http://x"}, ClientOptions{})
	if a.ClientID() == "" || a.ClientID() == b.ClientID() {
		t.Errorf("ids %q and %q should be non-empty and different", a.ClientID(), b.ClientID())
	}
}
