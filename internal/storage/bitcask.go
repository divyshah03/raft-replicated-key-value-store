package storage

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultMaxFileSize is used when Options.MaxFileSize is not set.
const DefaultMaxFileSize = 64 << 20 // 64 MiB

// Options configures a Bitcask store.
type Options struct {
	// MaxFileSize is the size at which the active data file is closed and a
	// new one is started. A single record larger than this still gets written,
	// alone in its own file.
	MaxFileSize int64

	// SyncOnWrite fsyncs after every Put/Delete. Safer, but much slower;
	// without it a power failure can lose the most recent writes (a process
	// crash alone cannot, because the OS still has the data).
	SyncOnWrite bool
}

// location says where a key's latest value lives on disk. Keeping only this
// in memory (not the value) is the core Bitcask trade: RAM use is proportional
// to the number of keys, and every read is one disk seek.
type location struct {
	fileID uint32
	offset int64  // byte offset of the record within the file
	size   uint32 // total record size (header + key + value)
}

// Bitcask is a log-structured key-value store: writes are appended to the
// active data file and an in-memory hash map tracks the newest record per key.
type Bitcask struct {
	mu     sync.RWMutex // readers share; writers are exclusive
	dir    string
	opts   Options
	closed bool

	index   map[string]location
	readers map[uint32]*os.File // read-only handle for every data file

	active     *os.File // append-only handle for the newest file
	activeID   uint32
	activeSize int64
}

var _ Storage = (*Bitcask)(nil) // compile-time check that we satisfy Storage

// Open opens (or creates) a store in dir, rebuilding the in-memory index by
// scanning every data file in order.
func Open(dir string, opts Options) (*Bitcask, error) {
	if opts.MaxFileSize <= 0 {
		opts.MaxFileSize = DefaultMaxFileSize
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	ids, err := listDataFiles(dir)
	if err != nil {
		return nil, err
	}

	b := &Bitcask{
		dir:     dir,
		opts:    opts,
		index:   make(map[string]location),
		readers: make(map[uint32]*os.File),
	}

	// Replay oldest to newest so later records overwrite earlier ones.
	for i, id := range ids {
		newest := i == len(ids)-1
		if err := b.loadFile(id, newest); err != nil {
			b.closeFiles()
			return nil, err
		}
	}

	if len(ids) == 0 {
		err = b.startNewFile(1)
	} else {
		err = b.openActive(ids[len(ids)-1])
	}
	if err != nil {
		b.closeFiles()
		return nil, err
	}
	return b, nil
}

// loadFile scans one data file and applies its records to the index.
//
// Damage handling: a bad record at the end of the newest file is the normal
// footprint of a crash mid-write, so we truncate it away. A bad record in an
// older file cannot be a torn write (we had moved on from that file), so it is
// reported as an error rather than silently dropping data.
func (b *Bitcask) loadFile(id uint32, newest bool) error {
	path := b.path(id)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	b.readers[id] = f // registered now so closeFiles cleans up on any error

	info, err := f.Stat()
	if err != nil {
		return err
	}
	size := info.Size()

	r := bufio.NewReader(f)
	var offset int64
	for {
		rec, n, err := readRecord(r, size-offset)
		if err == io.EOF {
			return nil // clean end of file
		}
		if errors.Is(err, errCorrupt) {
			if !newest {
				return fmt.Errorf("%s: offset %d: %w", filepath.Base(path), offset, err)
			}
			// Drop the damaged tail so future appends start at a valid boundary.
			// Everything after a bad record is dropped too: with no sync markers
			// in the format we cannot tell where the next record would begin.
			return os.Truncate(path, offset)
		}
		if err != nil {
			return err
		}

		if rec.tombstone {
			delete(b.index, string(rec.key))
		} else {
			b.index[string(rec.key)] = location{fileID: id, offset: offset, size: uint32(n)}
		}
		offset += int64(n)
	}
}

// Get returns the value for key, or ErrNotFound.
func (b *Bitcask) Get(key []byte) ([]byte, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, ErrClosed
	}

	loc, ok := b.index[string(key)]
	if !ok {
		return nil, ErrNotFound
	}

	rec, _, err := b.fetch(loc)
	if err != nil {
		return nil, err
	}
	return rec.value, nil
}

// fetch reads and verifies the record at loc. It returns the decoded record
// and its raw bytes (compaction copies the raw bytes without re-encoding).
func (b *Bitcask) fetch(loc location) (*record, []byte, error) {
	// One positioned read fetches the whole record. ReadAt is safe to call
	// concurrently, which is why Get only needs the read lock.
	buf := make([]byte, loc.size)
	if _, err := b.readers[loc.fileID].ReadAt(buf, loc.offset); err != nil {
		return nil, nil, fmt.Errorf("storage: read file %d offset %d: %w", loc.fileID, loc.offset, err)
	}
	// Re-verifying the checksum on every read catches bit rot after the fact.
	rec, _, err := readRecord(bytes.NewReader(buf), int64(len(buf)))
	if err != nil {
		return nil, nil, fmt.Errorf("storage: file %d offset %d: %w", loc.fileID, loc.offset, err)
	}
	return rec, buf, nil
}

// Put stores value under key, overwriting any previous value.
func (b *Bitcask) Put(key, value []byte) error {
	if err := validateKey(key); err != nil {
		return err
	}
	if len(value) > MaxValueSize {
		return ErrValueTooLarge
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}

	loc, err := b.append(&record{timestamp: now(), key: key, value: value})
	if err != nil {
		return err
	}
	// Update the index only after the record is safely appended, so the index
	// never points at data that is not in the log.
	b.index[string(key)] = loc
	return nil
}

// Delete appends a tombstone and forgets the key. The old record stays on disk
// until compaction (a later stage) rewrites the files.
func (b *Bitcask) Delete(key []byte) error {
	if err := validateKey(key); err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}

	if _, ok := b.index[string(key)]; !ok {
		return nil // nothing to delete; skip writing a useless tombstone
	}
	if _, err := b.append(&record{timestamp: now(), key: key, tombstone: true}); err != nil {
		return err
	}
	delete(b.index, string(key))
	return nil
}

// Close syncs the active file and releases all file handles. It is idempotent.
func (b *Bitcask) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true

	var errs []error
	if b.active != nil {
		errs = append(errs, b.active.Sync())
	}
	errs = append(errs, b.closeFiles())
	return errors.Join(errs...) // Join drops nil entries
}

// append writes rec to the active file (rotating first if it is full) and
// returns where it landed. Caller must hold the write lock.
func (b *Bitcask) append(rec *record) (location, error) {
	buf := rec.encode()

	// Rotate before writing so no file exceeds MaxFileSize (except a lone
	// oversized record). The activeSize > 0 check avoids rotating an empty file.
	if b.activeSize > 0 && b.activeSize+int64(len(buf)) > b.opts.MaxFileSize {
		if err := b.rotate(); err != nil {
			return location{}, err
		}
	}

	if _, err := b.active.Write(buf); err != nil {
		// Undo a possible partial write so a torn record is not left in the
		// middle of the log, where later appends would bury it.
		_ = b.active.Truncate(b.activeSize)
		return location{}, err
	}
	if b.opts.SyncOnWrite {
		if err := b.active.Sync(); err != nil {
			return location{}, err
		}
	}

	loc := location{fileID: b.activeID, offset: b.activeSize, size: uint32(len(buf))}
	b.activeSize += int64(len(buf))
	return loc, nil
}

// rotate seals the active file (it stays readable, never written again) and
// starts the next one. Immutable old files are what make compaction safe later.
func (b *Bitcask) rotate() error {
	old := b.active
	if err := old.Sync(); err != nil {
		return err
	}
	// Create the new file before closing the old one: if this fails, the old
	// file is still the active one and the store keeps working.
	if err := b.startNewFile(b.activeID + 1); err != nil {
		return err
	}
	return old.Close()
}

// startNewFile creates data file id and makes it the active file.
func (b *Bitcask) startNewFile(id uint32) error {
	// O_EXCL: fail rather than clobber an existing file with this id.
	f, err := os.OpenFile(b.path(id), os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	r, err := os.Open(b.path(id))
	if err != nil {
		f.Close()
		os.Remove(b.path(id)) // don't leave an empty file that blocks a retry (O_EXCL)
		return err
	}
	b.readers[id] = r
	b.active, b.activeID, b.activeSize = f, id, 0
	return nil
}

// openActive reopens the newest existing file for appending.
func (b *Bitcask) openActive(id uint32) error {
	f, err := os.OpenFile(b.path(id), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	b.active, b.activeID, b.activeSize = f, id, info.Size()
	return nil
}

// closeFiles closes every read handle and the active handle.
func (b *Bitcask) closeFiles() error {
	var errs []error
	for id, f := range b.readers {
		errs = append(errs, f.Close())
		delete(b.readers, id)
	}
	if b.active != nil {
		errs = append(errs, b.active.Close())
		b.active = nil
	}
	return errors.Join(errs...)
}

func (b *Bitcask) path(id uint32) string { return filepath.Join(b.dir, dataFileName(id)) }

func dataFileName(id uint32) string { return fmt.Sprintf("%09d.data", id) }

func parseDataFileName(name string) (uint32, bool) {
	s, ok := strings.CutSuffix(name, ".data")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 32)
	return uint32(n), err == nil
}

// listDataFiles returns the ids of data files in dir, oldest first.
func listDataFiles(dir string) ([]uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, e := range entries {
		if id, ok := parseDataFileName(e.Name()); ok && !e.IsDir() {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func validateKey(key []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	return nil
}

func now() uint64 { return uint64(time.Now().UnixNano()) }
