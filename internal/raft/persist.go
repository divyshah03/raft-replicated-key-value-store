package raft

import "errors"

// HardState is the part of a node's state that Raft requires to survive a
// crash, other than the log: the latest term seen and who we voted for in it.
// They are saved together so a crash can never leave a term without its vote
// (which could let a node vote twice in one term).
type HardState struct {
	Term     uint64
	VotedFor NodeID // "" if no vote has been cast in Term
}

// Persister durably stores everything Raft must not forget across a crash.
// A node must call it, and wait for it to return, BEFORE sending any reply
// that depends on the change (Figure 2: "updated on stable storage before
// responding to RPCs").
//
// Implementations are safe for concurrent use.
type Persister interface {
	// Load returns the saved state and the whole saved log, oldest first.
	// A brand new persister returns the zero HardState and an empty log.
	Load() (HardState, []Entry, error)

	// SaveState durably replaces the saved term and vote.
	SaveState(HardState) error

	// Append durably adds entries to the end of the log. The first entry's
	// Index must be exactly one past the current last index, and the rest must
	// follow without gaps; otherwise nothing is written (ErrBadIndex).
	Append(entries []Entry) error

	// TruncateFrom durably removes the entry at index and everything after it.
	// index must be between 1 and lastIndex+1; lastIndex+1 removes nothing.
	// Raft uses this when a leader's log conflicts with a follower's.
	TruncateFrom(index uint64) error

	// Close releases resources. Saved data stays saved.
	Close() error
}

var (
	// ErrBadIndex means Append or TruncateFrom was given an index that does
	// not fit the current log.
	ErrBadIndex = errors.New("raft: log index out of sequence")

	// ErrCommandTooLarge means an entry's command exceeds MaxCommandSize.
	ErrCommandTooLarge = errors.New("raft: command too large")

	// ErrCorrupt means saved data is damaged in a way that is not explained by
	// a crash during a write, so we refuse to guess and report it instead.
	ErrCorrupt = errors.New("raft: corrupt persisted state")

	// ErrClosed means the persister was used after Close.
	ErrClosed = errors.New("raft: persister is closed")
)

// MaxCommandSize bounds a single log entry's command. It also lets recovery
// reject an absurd length field without trying to allocate it.
const MaxCommandSize = 64 << 20 // 64 MiB

// checkAppend verifies that entries continue a log whose last index is
// lastIndex, and that no command is too large. Shared by both persisters so
// they enforce identical rules.
func checkAppend(lastIndex uint64, entries []Entry) error {
	next := lastIndex + 1
	for _, e := range entries {
		if e.Index != next {
			return ErrBadIndex
		}
		if len(e.Command) > MaxCommandSize {
			return ErrCommandTooLarge
		}
		next++
	}
	return nil
}

// checkTruncate verifies index is a valid argument for TruncateFrom.
func checkTruncate(lastIndex, index uint64) error {
	if index < 1 || index > lastIndex+1 {
		return ErrBadIndex
	}
	return nil
}

// cloneEntries deep-copies entries so callers and the persister never share
// command slices.
func cloneEntries(entries []Entry) []Entry {
	out := make([]Entry, len(entries))
	for i, e := range entries {
		out[i] = Entry{Index: e.Index, Term: e.Term, Command: append([]byte(nil), e.Command...)}
	}
	return out
}
