package raft

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

// ---- shared suite: every Persister implementation must pass these ----

// openFunc returns a persister over the same underlying storage each time it is
// called, so calling it again after Close models a node restarting.
type openFunc func() Persister

// persisterImpls lists the implementations under test. Each entry builds fresh
// storage for one test and returns the openFunc for it.
func persisterImpls() map[string]func(t *testing.T) openFunc {
	return map[string]func(t *testing.T) openFunc{
		"memory": func(t *testing.T) openFunc {
			p := NewMemoryPersister()
			return func() Persister { return p }
		},
		"file": func(t *testing.T) openFunc {
			dir := t.TempDir()
			return func() Persister { return mustOpenFile(t, dir, FileOptions{}) }
		},
		"file-nosync": func(t *testing.T) openFunc {
			dir := t.TempDir()
			return func() Persister { return mustOpenFile(t, dir, FileOptions{NoSync: true}) }
		},
	}
}

// forEachPersister runs fn once per implementation.
func forEachPersister(t *testing.T, fn func(t *testing.T, open openFunc)) {
	t.Helper()
	for name, build := range persisterImpls() {
		t.Run(name, func(t *testing.T) { fn(t, build(t)) })
	}
}

// mkEntries builds n entries with consecutive indexes starting at first.
func mkEntries(first uint64, n int, term uint64) []Entry {
	out := make([]Entry, n)
	for i := range out {
		idx := first + uint64(i)
		out[i] = Entry{Index: idx, Term: term, Command: []byte(fmt.Sprintf("cmd-%d", idx))}
	}
	return out
}

func mustLoad(t *testing.T, p Persister) (HardState, []Entry) {
	t.Helper()
	st, log, err := p.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return st, log
}

func mustAppend(t *testing.T, p Persister, entries []Entry) {
	t.Helper()
	if err := p.Append(entries); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func mustClose(t *testing.T, p Persister) {
	t.Helper()
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func sameEntries(a, b []Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Index != b[i].Index || a[i].Term != b[i].Term || !bytes.Equal(a[i].Command, b[i].Command) {
			return false
		}
	}
	return true
}

func requireLog(t *testing.T, p Persister, want []Entry) {
	t.Helper()
	_, got := mustLoad(t, p)
	if !sameEntries(got, want) {
		t.Fatalf("log mismatch:\n got  %v\n want %v", got, want)
	}
}

func TestPersisterFreshIsEmpty(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		defer p.Close()
		st, log := mustLoad(t, p)
		if st != (HardState{}) || len(log) != 0 {
			t.Fatalf("fresh persister = %+v, %d entries; want zero state and empty log", st, len(log))
		}
	})
}

func TestPersisterStateRoundTrip(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		if err := p.SaveState(HardState{Term: 3, VotedFor: "node-b"}); err != nil {
			t.Fatal(err)
		}
		// Saving again replaces the old values, and an empty vote is valid.
		if err := p.SaveState(HardState{Term: 4}); err != nil {
			t.Fatal(err)
		}
		mustClose(t, p)

		p = open()
		defer p.Close()
		if st, _ := mustLoad(t, p); st != (HardState{Term: 4}) {
			t.Fatalf("state after reopen = %+v, want {Term:4 VotedFor:}", st)
		}

		// A vote with a long, non-ASCII name survives too.
		want := HardState{Term: 9, VotedFor: NodeID("nöde-with-a-long-name-" + string(bytes.Repeat([]byte("x"), 300)))}
		if err := p.SaveState(want); err != nil {
			t.Fatal(err)
		}
		mustClose(t, p)
		p = open()
		defer p.Close()
		if st, _ := mustLoad(t, p); st != want {
			t.Fatalf("state after reopen = %+v, want %+v", st, want)
		}
	})
}

func TestPersisterAppendRoundTrip(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		first := mkEntries(1, 3, 1)
		second := mkEntries(4, 2, 2)
		// Odd commands: empty, nil, and arbitrary bytes.
		second = append(second,
			Entry{Index: 6, Term: 2, Command: []byte{}},
			Entry{Index: 7, Term: 3, Command: nil},
			Entry{Index: 8, Term: 3, Command: []byte{0x00, 0xFF, 0x0A, 0x0D}},
		)
		mustAppend(t, p, first)
		mustAppend(t, p, nil) // appending nothing is allowed and changes nothing
		mustAppend(t, p, second)
		want := append(append([]Entry{}, first...), second...)
		requireLog(t, p, want)
		mustClose(t, p)

		p = open()
		defer p.Close()
		requireLog(t, p, want)
	})
}

func TestPersisterAppendMustBeContiguous(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		defer p.Close()
		bad := map[string][]Entry{
			"empty log must start at 1": mkEntries(2, 1, 1),
			"index 0 is not an entry":   mkEntries(0, 1, 1),
		}
		for name, entries := range bad {
			if err := p.Append(entries); !errors.Is(err, ErrBadIndex) {
				t.Errorf("%s: Append error = %v, want ErrBadIndex", name, err)
			}
		}

		good := mkEntries(1, 3, 1)
		mustAppend(t, p, good)
		bad = map[string][]Entry{
			"gap":                      mkEntries(5, 1, 1),
			"repeat of the last entry": mkEntries(3, 1, 1),
			"overlap":                  mkEntries(2, 3, 1),
			"gap inside the batch":     {{Index: 4, Term: 1}, {Index: 6, Term: 1}},
		}
		for name, entries := range bad {
			if err := p.Append(entries); !errors.Is(err, ErrBadIndex) {
				t.Errorf("%s: Append error = %v, want ErrBadIndex", name, err)
			}
		}
		// None of the rejected appends wrote anything, not even the valid
		// first entry of the "gap inside the batch" case.
		requireLog(t, p, good)
	})
}

func TestPersisterRejectsHugeCommand(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		defer p.Close()
		huge := []Entry{{Index: 1, Term: 1, Command: make([]byte, MaxCommandSize+1)}}
		if err := p.Append(huge); !errors.Is(err, ErrCommandTooLarge) {
			t.Fatalf("Append error = %v, want ErrCommandTooLarge", err)
		}
		requireLog(t, p, nil)
	})
}

func TestPersisterTruncate(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		mustAppend(t, p, mkEntries(1, 10, 1))

		if err := p.TruncateFrom(11); err != nil { // one past the end removes nothing
			t.Fatalf("TruncateFrom(11): %v", err)
		}
		requireLog(t, p, mkEntries(1, 10, 1))

		if err := p.TruncateFrom(7); err != nil {
			t.Fatalf("TruncateFrom(7): %v", err)
		}
		requireLog(t, p, mkEntries(1, 6, 1))
		mustClose(t, p)

		// The truncation is durable: the removed entries do not come back.
		p = open()
		requireLog(t, p, mkEntries(1, 6, 1))

		// New entries take the place of the removed ones (a leader overwriting
		// a conflicting suffix), and that survives a restart too.
		replacement := mkEntries(7, 3, 2)
		mustAppend(t, p, replacement)
		want := append(mkEntries(1, 6, 1), replacement...)
		requireLog(t, p, want)
		mustClose(t, p)

		p = open()
		defer p.Close()
		requireLog(t, p, want)
	})
}

func TestPersisterTruncateEverythingThenReuse(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		mustAppend(t, p, mkEntries(1, 4, 1))
		if err := p.TruncateFrom(1); err != nil {
			t.Fatal(err)
		}
		requireLog(t, p, nil)
		mustAppend(t, p, mkEntries(1, 2, 5))
		mustClose(t, p)

		p = open()
		defer p.Close()
		requireLog(t, p, mkEntries(1, 2, 5))
	})
}

func TestPersisterTruncateRejectsBadIndex(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		defer p.Close()
		mustAppend(t, p, mkEntries(1, 3, 1))
		for _, idx := range []uint64{0, 5, 100} {
			if err := p.TruncateFrom(idx); !errors.Is(err, ErrBadIndex) {
				t.Errorf("TruncateFrom(%d) = %v, want ErrBadIndex", idx, err)
			}
		}
		requireLog(t, p, mkEntries(1, 3, 1))
	})
}

func TestPersisterStateAndLogAreIndependent(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		mustAppend(t, p, mkEntries(1, 3, 1))
		if err := p.SaveState(HardState{Term: 2, VotedFor: "a"}); err != nil {
			t.Fatal(err)
		}
		if err := p.TruncateFrom(2); err != nil {
			t.Fatal(err)
		}
		mustClose(t, p)

		p = open()
		defer p.Close()
		st, log := mustLoad(t, p)
		if st != (HardState{Term: 2, VotedFor: "a"}) || !sameEntries(log, mkEntries(1, 1, 1)) {
			t.Fatalf("got %+v and %v", st, log)
		}
	})
}

// Raft keeps working with the slices it loaded; they must be copies, or a bug
// in the caller could silently rewrite "stable storage".
func TestPersisterLoadReturnsCopies(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		defer p.Close()

		input := mkEntries(1, 2, 1)
		mustAppend(t, p, input)
		input[0].Command[0] = 'X' // mutate the caller's slice after Append

		_, loaded := mustLoad(t, p)
		if string(loaded[0].Command) != "cmd-1" {
			t.Fatalf("Append kept a reference to the caller's slice: %q", loaded[0].Command)
		}
		loaded[0].Command[0] = 'Y' // mutate what Load returned
		loaded[1].Term = 99
		requireLog(t, p, mkEntries(1, 2, 1))
	})
}

func TestPersisterManyEntries(t *testing.T) {
	forEachPersister(t, func(t *testing.T, open openFunc) {
		p := open()
		const n = 1000
		for i := uint64(1); i <= n; i += 100 { // many small batches
			mustAppend(t, p, mkEntries(i, 100, 1+i/500))
		}
		if err := p.TruncateFrom(501); err != nil { // cut in the middle
			t.Fatal(err)
		}
		mustAppend(t, p, mkEntries(501, 10, 9))
		mustClose(t, p)

		p = open()
		defer p.Close()
		_, got := mustLoad(t, p)
		if len(got) != 510 {
			t.Fatalf("len(log) = %d, want 510", len(got))
		}
		for i, e := range got {
			if e.Index != uint64(i+1) {
				t.Fatalf("entry %d has index %d", i, e.Index)
			}
		}
		if got[509].Term != 9 || string(got[509].Command) != "cmd-510" {
			t.Fatalf("last entry = %+v", got[509])
		}
	})
}
