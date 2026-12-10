package raft

import "sync"

// MemoryPersister is a Persister that keeps everything in memory. It stands in
// for a disk in tests: it outlives any Node that uses it, so handing the same
// MemoryPersister to a new Node simulates that node restarting after a crash.
type MemoryPersister struct {
	mu    sync.Mutex
	state HardState
	log   []Entry
}

var _ Persister = (*MemoryPersister)(nil)

// NewMemoryPersister returns an empty MemoryPersister.
func NewMemoryPersister() *MemoryPersister { return &MemoryPersister{} }

func (p *MemoryPersister) Load() (HardState, []Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, cloneEntries(p.log), nil
}

func (p *MemoryPersister) SaveState(s HardState) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = s
	return nil
}

func (p *MemoryPersister) Append(entries []Entry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := checkAppend(p.lastIndex(), entries); err != nil {
		return err
	}
	p.log = append(p.log, cloneEntries(entries)...)
	return nil
}

func (p *MemoryPersister) TruncateFrom(index uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := checkTruncate(p.lastIndex(), index); err != nil {
		return err
	}
	p.log = p.log[:index-1] // entry i lives at position i-1
	return nil
}

// Close does nothing: data in a MemoryPersister is meant to outlive its users.
func (p *MemoryPersister) Close() error { return nil }

func (p *MemoryPersister) lastIndex() uint64 { return uint64(len(p.log)) }
