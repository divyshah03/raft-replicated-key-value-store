package raft

// raftLog is the in-memory copy of the log. It owns all index arithmetic so
// nothing else needs to remember that indexes start at 1 (entry i lives at
// position i-1) and that index 0 means "before the first entry" with term 0.
//
// It does no I/O: the node writes to the Persister first and only then updates
// this copy, so lastIndex never counts an entry that is not yet durable.
// Not safe for concurrent use; the node's mutex guards it.
type raftLog struct {
	entries []Entry
}

// newRaftLog builds a log from entries loaded from disk. They must already be
// contiguous from index 1 (the Persister guarantees this).
func newRaftLog(entries []Entry) *raftLog {
	return &raftLog{entries: entries}
}

func (l *raftLog) lastIndex() uint64 { return uint64(len(l.entries)) }

// lastTerm is the term of the last entry, or 0 for an empty log.
func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

// termAt returns the term of the entry at index i. Index 0 is the position
// before the first entry and has term 0. ok is false when i is past the end.
func (l *raftLog) termAt(i uint64) (term uint64, ok bool) {
	if i == 0 {
		return 0, true
	}
	if i > l.lastIndex() {
		return 0, false
	}
	return l.entries[i-1].Term, true
}

// get returns the entry at index i (1 or more).
func (l *raftLog) get(i uint64) (Entry, bool) {
	if i == 0 || i > l.lastIndex() {
		return Entry{}, false
	}
	return l.entries[i-1], true
}

// from returns up to max entries starting at index i (max <= 0 means no limit).
// The returned slice is a fresh copy of the Entry values; commands are shared,
// which is safe because commands are never modified.
func (l *raftLog) from(i uint64, max int) []Entry {
	if i == 0 {
		i = 1
	}
	if i > l.lastIndex() {
		return nil
	}
	src := l.entries[i-1:]
	if max > 0 && len(src) > max {
		src = src[:max]
	}
	return append([]Entry(nil), src...)
}

// append adds entries to the end. They must continue the log without gaps.
func (l *raftLog) append(entries []Entry) error {
	if err := checkAppend(l.lastIndex(), entries); err != nil {
		return err
	}
	l.entries = append(l.entries, entries...)
	return nil
}

// truncateFrom removes the entry at index i and everything after it.
func (l *raftLog) truncateFrom(i uint64) error {
	if err := checkTruncate(l.lastIndex(), i); err != nil {
		return err
	}
	l.entries = l.entries[:i-1]
	return nil
}
