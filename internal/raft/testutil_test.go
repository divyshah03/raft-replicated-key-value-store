package raft

import (
	"testing"
	"time"
)

// eventually polls cond until it returns true or timeout passes. Tests use it
// instead of fixed sleeps: it returns as soon as the condition holds, and the
// timeout is only a generous upper bound for slow machines or the race detector.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", timeout, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// consistently checks cond stays true for the whole duration. This is the one
// place a test has to wait out the clock: proving something does NOT happen.
func consistently(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if !cond() {
			t.Fatalf("condition stopped holding: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
