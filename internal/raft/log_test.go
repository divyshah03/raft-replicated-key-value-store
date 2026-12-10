package raft

import (
	"errors"
	"testing"
)

func TestLogEmpty(t *testing.T) {
	l := newRaftLog(nil)
	if l.lastIndex() != 0 || l.lastTerm() != 0 {
		t.Fatalf("empty log: lastIndex=%d lastTerm=%d, want 0 and 0", l.lastIndex(), l.lastTerm())
	}
	if term, ok := l.termAt(0); !ok || term != 0 {
		t.Errorf("termAt(0) = %d, %v; want 0, true (the sentinel position)", term, ok)
	}
	if _, ok := l.termAt(1); ok {
		t.Error("termAt(1) on an empty log should not be ok")
	}
	if _, ok := l.get(0); ok {
		t.Error("get(0) should not be ok: index 0 is not an entry")
	}
	if got := l.from(1, 0); len(got) != 0 {
		t.Errorf("from(1) on empty log = %v, want nothing", got)
	}
}

func TestLogAppendAndLookup(t *testing.T) {
	l := newRaftLog(nil)
	if err := l.append([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 4}}); err != nil {
		t.Fatal(err)
	}
	if l.lastIndex() != 3 || l.lastTerm() != 4 {
		t.Fatalf("lastIndex=%d lastTerm=%d, want 3 and 4", l.lastIndex(), l.lastTerm())
	}
	for i, wantTerm := range map[uint64]uint64{0: 0, 1: 1, 2: 1, 3: 4} {
		if term, ok := l.termAt(i); !ok || term != wantTerm {
			t.Errorf("termAt(%d) = %d, %v; want %d, true", i, term, ok, wantTerm)
		}
	}
	if _, ok := l.termAt(4); ok {
		t.Error("termAt(4) is past the end and should not be ok")
	}
	if e, ok := l.get(3); !ok || e.Term != 4 || e.Index != 3 {
		t.Errorf("get(3) = %+v, %v", e, ok)
	}
	if _, ok := l.get(4); ok {
		t.Error("get(4) is past the end and should not be ok")
	}
}

func TestLogAppendMustBeContiguous(t *testing.T) {
	l := newRaftLog([]Entry{{Index: 1, Term: 1}})
	for name, entries := range map[string][]Entry{
		"gap":     {{Index: 3, Term: 1}},
		"repeat":  {{Index: 1, Term: 1}},
		"start 0": {{Index: 0, Term: 1}},
	} {
		if err := l.append(entries); !errors.Is(err, ErrBadIndex) {
			t.Errorf("%s: append error = %v, want ErrBadIndex", name, err)
		}
	}
	if l.lastIndex() != 1 {
		t.Errorf("failed appends changed the log: lastIndex = %d", l.lastIndex())
	}
}

func TestLogFromBoundaries(t *testing.T) {
	l := newRaftLog(nil)
	_ = l.append(mkEntries(1, 5, 1))

	cases := []struct {
		name      string
		i         uint64
		max       int
		wantFirst uint64 // 0 means "expect nothing"
		wantLen   int
	}{
		{"first entry", 1, 0, 1, 5},
		{"last entry", 5, 0, 5, 1},
		{"past the end", 6, 0, 0, 0},
		{"limited", 2, 2, 2, 2},
		{"limit bigger than available", 4, 10, 4, 2},
		{"index 0 is treated as 1", 0, 0, 1, 5},
	}
	for _, tc := range cases {
		got := l.from(tc.i, tc.max)
		if len(got) != tc.wantLen {
			t.Errorf("%s: len = %d, want %d", tc.name, len(got), tc.wantLen)
			continue
		}
		if tc.wantLen > 0 && got[0].Index != tc.wantFirst {
			t.Errorf("%s: first index = %d, want %d", tc.name, got[0].Index, tc.wantFirst)
		}
	}

	// The slice is a copy: changing it must not change the log.
	got := l.from(1, 0)
	got[0].Term = 99
	if term, _ := l.termAt(1); term != 1 {
		t.Error("from() returned a slice that aliases the log")
	}
}

func TestLogTruncateFrom(t *testing.T) {
	l := newRaftLog(nil)
	_ = l.append(mkEntries(1, 6, 1))

	if err := l.truncateFrom(7); err != nil { // one past the end: no-op
		t.Fatal(err)
	}
	if l.lastIndex() != 6 {
		t.Fatalf("truncateFrom(7) changed the log: lastIndex = %d", l.lastIndex())
	}
	if err := l.truncateFrom(4); err != nil {
		t.Fatal(err)
	}
	if l.lastIndex() != 3 {
		t.Fatalf("after truncateFrom(4): lastIndex = %d, want 3", l.lastIndex())
	}
	// The log can grow again from the cut point, with a different term.
	if err := l.append([]Entry{{Index: 4, Term: 2}}); err != nil {
		t.Fatal(err)
	}
	if term, _ := l.termAt(4); term != 2 {
		t.Errorf("termAt(4) = %d, want 2", term)
	}

	for _, bad := range []uint64{0, 6, 100} {
		if err := l.truncateFrom(bad); !errors.Is(err, ErrBadIndex) {
			t.Errorf("truncateFrom(%d) = %v, want ErrBadIndex", bad, err)
		}
	}
	if err := l.truncateFrom(1); err != nil || l.lastIndex() != 0 {
		t.Errorf("truncateFrom(1): err=%v lastIndex=%d, want empty log", err, l.lastIndex())
	}
}

func TestRoleString(t *testing.T) {
	if Follower.String() != "follower" || Candidate.String() != "candidate" || Leader.String() != "leader" {
		t.Error("unexpected Role strings")
	}
}
