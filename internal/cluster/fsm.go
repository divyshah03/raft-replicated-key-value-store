package cluster

import (
	"errors"
	"sync"

	"logkv/internal/storage"
)

// FSM is the replicated state machine: it applies committed Raft commands to a
// storage engine. Raft never imports this package or the storage package; it
// only sees the raft.StateMachine interface this type satisfies.
//
// Request-ID deduplication lives HERE, in the apply path, and not in whatever
// accepts client requests. A retried request can reach the log twice (for
// example after a leader change), and every replica must make the same decision
// about it. Deciding at apply time, from log contents alone, guarantees that.
// The dedup table is therefore a pure function of the log prefix applied so far,
// and replaying the log after a restart rebuilds it exactly.
type FSM struct {
	store storage.Storage

	mu       sync.Mutex
	sessions map[string]session // by client id
}

// session remembers the latest request seen from one client. Keeping only the
// latest assumes a client has one request in flight at a time.
type session struct {
	seq    uint64
	result []byte
}

func NewFSM(store storage.Storage) *FSM {
	return &FSM{store: store, sessions: map[string]session{}}
}

// Apply implements raft.StateMachine.
func (f *FSM) Apply(index uint64, data []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	cmd, err := DecodeCommand(data)
	if err != nil {
		// Same bytes decode the same way on every replica, so this is a normal,
		// deterministic result, not a node failure.
		return Result{Status: StatusInvalid, Value: []byte(err.Error())}.Encode(), nil
	}

	if cmd.ClientID != "" {
		if cmd.Seq == 0 {
			return Result{Status: StatusInvalid, Value: []byte("sequence numbers start at 1")}.Encode(), nil
		}
		s := f.sessions[cmd.ClientID]
		switch {
		case cmd.Seq == s.seq:
			return s.result, nil // a retry: answer again without applying again
		case cmd.Seq < s.seq:
			return Result{Status: StatusStale, Value: []byte("a newer request from this client was already applied")}.Encode(), nil
		}
	}

	result, err := f.execute(cmd)
	if err != nil {
		return nil, err
	}
	if cmd.ClientID != "" {
		f.sessions[cmd.ClientID] = session{seq: cmd.Seq, result: result}
	}
	return result, nil
}

// execute runs one command against the store. An error return means the store
// itself failed, which this node cannot recover from. A bad request (empty key,
// oversized value) is reported in the Result instead: it depends only on the
// command, so every replica reaches the same verdict.
func (f *FSM) execute(cmd Command) ([]byte, error) {
	var err error
	switch cmd.Op {
	case OpPut:
		err = f.store.Put(cmd.Key, cmd.Value)
	case OpDelete:
		err = f.store.Delete(cmd.Key)
	case OpGet:
		var value []byte
		value, err = f.store.Get(cmd.Key)
		if err == nil {
			return Result{Status: StatusOK, Value: value}.Encode(), nil
		}
	}

	switch {
	case err == nil:
		return Result{Status: StatusOK}.Encode(), nil
	case errors.Is(err, storage.ErrNotFound):
		return Result{Status: StatusNotFound}.Encode(), nil
	case errors.Is(err, storage.ErrEmptyKey), errors.Is(err, storage.ErrKeyTooLarge), errors.Is(err, storage.ErrValueTooLarge):
		return Result{Status: StatusInvalid, Value: []byte(err.Error())}.Encode(), nil
	default:
		return nil, err
	}
}

// sessionSeqs returns each client's latest applied sequence number. For tests.
func (f *FSM) sessionSeqs() map[string]uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]uint64, len(f.sessions))
	for id, s := range f.sessions {
		out[id] = s.seq
	}
	return out
}
