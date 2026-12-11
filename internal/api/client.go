package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Client talks to a LogKV cluster. It follows redirects to the leader,
// remembers who the leader is, and retries failed requests with the SAME
// request ID, which is what makes retrying safe: the cluster applies a given
// (client, request id) at most once.
//
// A Client is safe for concurrent use but runs one operation at a time, because
// the cluster keeps only the latest request per client. For parallelism, use
// one Client per goroutine.
type Client struct {
	http     *http.Client
	clientID string
	opts     ClientOptions

	mu        sync.Mutex
	endpoints []string // base URLs of known nodes
	target    int      // index of the node to try first (the last known leader)
	seq       uint64
}

// ClientOptions tunes a Client. Zero values pick sensible defaults.
type ClientOptions struct {
	ClientID       string        // default: a random id
	AttemptTimeout time.Duration // limit for one HTTP attempt (default 8s)
	RetryDelay     time.Duration // pause before retrying after a failure (default 50ms, doubling up to 1s)
}

// APIError is returned for a request the cluster refused for good (a bad
// request, an oversized value, a stale request id). Retrying will not help.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string { return fmt.Sprintf("logkv: %d: %s", e.StatusCode, e.Message) }

// NewClient returns a Client that starts by trying the given node base URLs,
// such as "http://localhost:8081".
func NewClient(endpoints []string, opts ClientOptions) *Client {
	if opts.ClientID == "" {
		var b [12]byte
		_, _ = rand.Read(b[:])
		opts.ClientID = hex.EncodeToString(b[:])
	}
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = 8 * time.Second
	}
	if opts.RetryDelay <= 0 {
		opts.RetryDelay = 50 * time.Millisecond
	}
	eps := make([]string, len(endpoints))
	for i, e := range endpoints {
		eps[i] = strings.TrimRight(e, "/")
	}
	return &Client{
		clientID:  opts.ClientID,
		opts:      opts,
		endpoints: eps,
		http: &http.Client{
			// We handle redirects ourselves so we learn who the leader is.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     &http.Transport{MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second},
		},
	}
}

// ClientID returns the id this client sends with every request.
func (c *Client) ClientID() string { return c.clientID }

// Close releases idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Put stores value under key.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, _, err := c.do(ctx, http.MethodPut, key, value)
	return err
}

// Delete removes key. Deleting a missing key is not an error.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, _, err := c.do(ctx, http.MethodDelete, key, nil)
	return err
}

// Get returns the value for key, and found == false if the key does not exist.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	return c.do(ctx, http.MethodGet, key, nil)
}

// do runs one operation, retrying until it gets a definite answer or ctx ends.
func (c *Client) do(ctx context.Context, method, key string, body []byte) ([]byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.endpoints) == 0 {
		return nil, false, errors.New("logkv: no endpoints configured")
	}
	c.seq++
	seq := c.seq // the same number for every attempt at this operation

	escaped := "/kv/" + url.PathEscape(key)
	delay := c.opts.RetryDelay
	redirects := 0
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, false, fmt.Errorf("%w (last error: %v)", err, lastErr)
			}
			return nil, false, err
		}
		status, respBody, location, err := c.attempt(ctx, c.endpoints[c.target], method, escaped, body, seq)

		switch {
		case err != nil:
			lastErr = err
			c.target = (c.target + 1) % len(c.endpoints) // that node may be down; try another
		case status == http.StatusOK:
			return respBody, true, nil
		case status == http.StatusNoContent:
			return nil, true, nil
		case status == http.StatusNotFound && method == http.MethodGet:
			return nil, false, nil
		case status == http.StatusTemporaryRedirect && location != "":
			redirects++
			if c.followRedirect(location) && redirects <= 8 {
				continue // go straight to the leader, no pause
			}
			lastErr = fmt.Errorf("redirected too many times (last to %s)", location)
		case status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout || status == http.StatusBadGateway:
			lastErr = fmt.Errorf("%d: %s", status, strings.TrimSpace(string(respBody)))
			c.target = (c.target + 1) % len(c.endpoints)
		default:
			return nil, false, &APIError{StatusCode: status, Message: strings.TrimSpace(string(respBody))}
		}

		redirects = 0
		if !sleep(ctx, delay) {
			continue // the loop's ctx check reports the error
		}
		if delay < time.Second {
			delay *= 2
		}
	}
}

func (c *Client) attempt(ctx context.Context, base, method, path string, body []byte, seq uint64) (status int, respBody []byte, location string, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, "", err
	}
	req.Header.Set(HeaderClientID, c.clientID)
	req.Header.Set(HeaderRequestID, strconv.FormatUint(seq, 10))
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, "", err
	}
	defer resp.Body.Close()
	respBody, err = io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return 0, nil, "", err
	}
	return resp.StatusCode, respBody, resp.Header.Get("Location"), nil
}

// followRedirect makes the node named in a Location header the preferred
// target. It reports whether the location was understood.
func (c *Client) followRedirect(location string) bool {
	u, err := url.Parse(location)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return false
	}
	base := u.Scheme + "://" + u.Host
	for i, e := range c.endpoints {
		if e == base {
			c.target = i
			return true
		}
	}
	c.endpoints = append(c.endpoints, base)
	c.target = len(c.endpoints) - 1
	return true
}

// sleep waits for d or until ctx ends, and reports whether the full time passed.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
