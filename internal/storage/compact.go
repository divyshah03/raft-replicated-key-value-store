package storage

import (
	"errors"
	"os"
	"slices"
)

// Compact rewrites the live records into fresh data files and deletes the old
// ones, reclaiming the space taken by overwritten values and deleted keys.
//
// Design:
//   - It holds the write lock for the whole run. Simple and obviously correct,
//     at the cost of blocking reads and writes while it runs (a known limitation).
//   - Merged files get ids just above the current newest file, so on replay they
//     sort after every old file and before the new active file.
//   - It is crash-safe: merged files are fsynced before anything is deleted, and
//     old files are deleted oldest first. A crash at any point leaves a set of
//     files that replays to the same state (see the Compact tests).
//   - Nothing in memory changes until every step that can fail has succeeded,
//     so an error leaves the store exactly as it was.
//
// Compact is specific to Bitcask, so it is not part of the Storage interface.
func (b *Bitcask) Compact() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}

	oldIDs := b.fileIDs()
	oldActive := b.active

	// 1. Copy every live record into new files. Only live records are in the
	// index, so overwritten values and deleted keys are simply never copied.
	out := &mergeOutput{b: b, nextID: b.activeID + 1}
	newIndex, err := b.copyLive(out)
	if err != nil {
		out.abort()
		return err
	}

	// 2. Open read handles for the merged files, then start a fresh active
	// file after them. After this point nothing below can fail.
	newReaders, err := out.openReaders()
	if err != nil {
		out.abort()
		return err
	}
	// The merged files must be durable, directory entry included, before any
	// old file is deleted.
	if err := syncDir(b.dir); err != nil {
		closeAll(newReaders)
		out.abort()
		return err
	}
	if err := b.startNewFile(out.nextID); err != nil {
		closeAll(newReaders)
		out.abort()
		return err
	}

	// 3. Commit: swap the index and handles, then delete the old files.
	b.index = newIndex
	for id, f := range newReaders {
		b.readers[id] = f
	}
	return b.removeOld(oldIDs, oldActive)
}

// copyLive copies each live record into out and returns the new index.
func (b *Bitcask) copyLive(out *mergeOutput) (map[string]location, error) {
	newIndex := make(map[string]location, len(b.index))
	for key, loc := range b.index {
		// fetch verifies the checksum, so compaction never launders a corrupt
		// record into a "good" new file.
		_, raw, err := b.fetch(loc)
		if err != nil {
			return nil, err
		}
		newLoc, err := out.write(raw)
		if err != nil {
			return nil, err
		}
		newIndex[key] = newLoc
	}
	if err := out.finish(); err != nil {
		return nil, err
	}
	return newIndex, nil
}

// removeOld closes and deletes the pre-compaction files, oldest first. Order
// matters: a tombstone lives in a newer file than the value it deletes, so
// removing oldest first can never leave a deleted value without its tombstone.
// It stops at the first error for the same reason.
func (b *Bitcask) removeOld(ids []uint32, oldActive *os.File) error {
	oldActive.Close()
	for _, id := range ids {
		b.readers[id].Close()
		delete(b.readers, id)
	}
	for _, id := range ids {
		if err := os.Remove(b.path(id)); err != nil {
			return err
		}
	}
	return nil
}

// fileIDs returns the ids of all current data files, oldest first.
func (b *Bitcask) fileIDs() []uint32 {
	ids := make([]uint32, 0, len(b.readers))
	for id := range b.readers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// mergeOutput writes records into a series of new data files, starting a new
// file whenever the current one would pass MaxFileSize (same rule as Put).
type mergeOutput struct {
	b      *Bitcask
	nextID uint32   // id for the next file to create; after finish, the first unused id
	f      *os.File // file currently being written
	size   int64
	ids    []uint32 // every file created so far
}

// write appends one raw record and returns where it landed.
func (m *mergeOutput) write(raw []byte) (location, error) {
	if m.f != nil && m.size > 0 && m.size+int64(len(raw)) > m.b.opts.MaxFileSize {
		if err := m.closeCurrent(); err != nil {
			return location{}, err
		}
	}
	if m.f == nil {
		if err := m.create(); err != nil {
			return location{}, err
		}
	}
	if _, err := m.f.Write(raw); err != nil {
		return location{}, err
	}
	loc := location{fileID: m.ids[len(m.ids)-1], offset: m.size, size: uint32(len(raw))}
	m.size += int64(len(raw))
	return loc, nil
}

func (m *mergeOutput) create() error {
	f, err := os.OpenFile(m.b.path(m.nextID), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	m.f, m.size = f, 0
	m.ids = append(m.ids, m.nextID)
	m.nextID++
	return nil
}

// closeCurrent fsyncs and closes the file being written.
func (m *mergeOutput) closeCurrent() error {
	err := errors.Join(m.f.Sync(), m.f.Close())
	m.f = nil
	return err
}

// finish makes the last file durable. All merged data is on disk afterwards.
func (m *mergeOutput) finish() error {
	if m.f == nil {
		return nil
	}
	return m.closeCurrent()
}

// openReaders opens a read handle for every merged file.
func (m *mergeOutput) openReaders() (map[uint32]*os.File, error) {
	readers := make(map[uint32]*os.File, len(m.ids))
	for _, id := range m.ids {
		f, err := os.Open(m.b.path(id))
		if err != nil {
			closeAll(readers)
			return nil, err
		}
		readers[id] = f
	}
	return readers, nil
}

// abort discards everything written so far. Old files are untouched.
func (m *mergeOutput) abort() {
	if m.f != nil {
		m.f.Close()
		m.f = nil
	}
	for _, id := range m.ids {
		os.Remove(m.b.path(id))
	}
}

func closeAll(files map[uint32]*os.File) {
	for _, f := range files {
		f.Close()
	}
}

// syncDir fsyncs a directory so newly created files survive a power failure.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
