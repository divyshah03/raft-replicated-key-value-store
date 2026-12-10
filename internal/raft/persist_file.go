package raft

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FilePersister keeps Raft's persistent state in two files inside one directory:
//
//	meta  the current term and vote, replaced atomically on every change
//	log   the Raft log: an append-only sequence of checksummed records
//
// This is deliberately separate from the Bitcask storage engine. The Raft log
// must sometimes be cut back (TruncateFrom) when a leader overwrites a
// follower's conflicting entries, and Bitcask is a hash index with no notion of
// "remove everything from position N".
type FilePersister struct {
	mu   sync.Mutex
	dir  string
	opts FileOptions

	log     *os.File // opened for append; also truncated and read with ReadAt
	offsets []int64  // offsets[i] is where the record for entry index i+1 starts
	size    int64    // current length of the log file
	closed  bool
}

// FileOptions configures a FilePersister.
type FileOptions struct {
	// NoSync skips fsync. It exists only to make tests and benchmarks fast.
	// Without fsync a power failure can lose acknowledged data, which breaks
	// Raft's safety guarantees, so it must never be used in a real deployment.
	NoSync bool
}

var _ Persister = (*FilePersister)(nil)

const (
	metaFileName    = "meta"
	metaTmpFileName = "meta.tmp"
	logFileName     = "log"

	// Log record layout (little-endian), checksum covers everything after it:
	//
	//	| crc32 4 | index 8 | term 8 | command size 4 | command ... |
	//
	// The index is stored so recovery can notice a record that is intact but in
	// the wrong place.
	recordHeaderSize = 4 + 8 + 8 + 4

	// Meta layout: | crc32 4 | term 8 | vote length 4 | vote ... |
	metaHeaderSize = 4 + 8 + 4
)

// OpenFilePersister opens (creating if needed) the persister in dir and
// recovers the log: a torn record at the end of the log file is cut off, the
// way a crash during an append would leave it.
func OpenFilePersister(dir string, opts FileOptions) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// A leftover temp file means a crash happened while replacing meta. The real
	// meta file is still the last complete version, so the temp file is junk.
	if err := os.Remove(filepath.Join(dir, metaTmpFileName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	f, err := os.OpenFile(filepath.Join(dir, logFileName), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	p := &FilePersister{dir: dir, opts: opts, log: f}
	if err := p.recoverLog(); err != nil {
		f.Close()
		return nil, err
	}
	return p, nil
}

// recoverLog scans the log file, remembers where each record starts, and drops
// a torn tail.
func (p *FilePersister) recoverLog() error {
	info, err := p.log.Stat()
	if err != nil {
		return err
	}
	_, offsets, goodEnd, err := scanLog(io.NewSectionReader(p.log, 0, info.Size()), info.Size())
	if err != nil {
		return err
	}
	if goodEnd < info.Size() {
		if err := p.log.Truncate(goodEnd); err != nil {
			return err
		}
		if err := p.sync(p.log); err != nil {
			return err
		}
	}
	p.offsets, p.size = offsets, goodEnd
	return nil
}

func (p *FilePersister) Load() (HardState, []Entry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return HardState{}, nil, ErrClosed
	}
	state, err := p.readMeta()
	if err != nil {
		return HardState{}, nil, err
	}
	entries, _, _, err := scanLog(io.NewSectionReader(p.log, 0, p.size), p.size)
	if err != nil {
		return HardState{}, nil, err
	}
	return state, entries, nil
}

func (p *FilePersister) SaveState(s HardState) (err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}

	// Replace the file atomically: write a complete new copy next to it, flush
	// it to disk, then rename over the old one. A crash at any point leaves
	// either the old meta or the new meta, never a half-written mix.
	tmp := filepath.Join(p.dir, metaTmpFileName)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			os.Remove(tmp)
		}
	}()
	if _, err = f.Write(encodeMeta(s)); err != nil {
		f.Close()
		return err
	}
	if err = p.sync(f); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, filepath.Join(p.dir, metaFileName)); err != nil {
		return err
	}
	// The rename itself lives in the directory, so flush the directory too.
	if !p.opts.NoSync {
		return syncDir(p.dir)
	}
	return nil
}

func (p *FilePersister) Append(entries []Entry) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	if err := checkAppend(uint64(len(p.offsets)), entries); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}

	// Build every record in memory first and write them with a single Write,
	// then fsync once for the whole batch.
	var buf []byte
	newOffsets := make([]int64, 0, len(entries))
	for _, e := range entries {
		newOffsets = append(newOffsets, p.size+int64(len(buf)))
		buf = append(buf, encodeEntry(e)...)
	}

	if _, err := p.log.Write(buf); err != nil {
		p.discardAfter(p.size)
		return err
	}
	if err := p.sync(p.log); err != nil {
		p.discardAfter(p.size)
		return err
	}
	p.offsets = append(p.offsets, newOffsets...)
	p.size += int64(len(buf))
	return nil
}

func (p *FilePersister) TruncateFrom(index uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	if err := checkTruncate(uint64(len(p.offsets)), index); err != nil {
		return err
	}
	if index == uint64(len(p.offsets))+1 {
		return nil // nothing at or after index
	}

	cut := p.offsets[index-1]
	if err := p.log.Truncate(cut); err != nil {
		return err
	}
	p.offsets, p.size = p.offsets[:index-1], cut
	return p.sync(p.log)
}

func (p *FilePersister) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	return p.log.Close()
}

// discardAfter cuts the log file back to size after a failed write, so a
// half-written batch is not left behind for a later append to bury. Best effort:
// if this fails too, the next recovery will cut the torn tail anyway.
func (p *FilePersister) discardAfter(size int64) { _ = p.log.Truncate(size) }

func (p *FilePersister) sync(f *os.File) error {
	if p.opts.NoSync {
		return nil
	}
	return f.Sync()
}

// readMeta loads the term and vote. A missing file means "never saved", which
// is term 0 and no vote. Because meta is replaced atomically, a file that
// exists but fails its checksum is not a crash artifact, so it is an error:
// silently treating it as term 0 could let this node vote twice in a term.
func (p *FilePersister) readMeta() (HardState, error) {
	data, err := os.ReadFile(filepath.Join(p.dir, metaFileName))
	if errors.Is(err, os.ErrNotExist) {
		return HardState{}, nil
	}
	if err != nil {
		return HardState{}, err
	}
	return decodeMeta(data)
}

// ---- encoding ----

func encodeMeta(s HardState) []byte {
	buf := make([]byte, metaHeaderSize+len(s.VotedFor))
	binary.LittleEndian.PutUint64(buf[4:12], s.Term)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(s.VotedFor)))
	copy(buf[metaHeaderSize:], s.VotedFor)
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

func decodeMeta(data []byte) (HardState, error) {
	if len(data) < metaHeaderSize {
		return HardState{}, fmt.Errorf("%w: meta file is %d bytes", ErrCorrupt, len(data))
	}
	voteLen := binary.LittleEndian.Uint32(data[12:16])
	if uint64(len(data)) != uint64(metaHeaderSize)+uint64(voteLen) {
		return HardState{}, fmt.Errorf("%w: meta length does not match its header", ErrCorrupt)
	}
	if crc32.ChecksumIEEE(data[4:]) != binary.LittleEndian.Uint32(data[0:4]) {
		return HardState{}, fmt.Errorf("%w: meta checksum mismatch", ErrCorrupt)
	}
	return HardState{
		Term:     binary.LittleEndian.Uint64(data[4:12]),
		VotedFor: NodeID(data[metaHeaderSize:]),
	}, nil
}

func encodeEntry(e Entry) []byte {
	buf := make([]byte, recordHeaderSize+len(e.Command))
	binary.LittleEndian.PutUint64(buf[4:12], e.Index)
	binary.LittleEndian.PutUint64(buf[12:20], e.Term)
	binary.LittleEndian.PutUint32(buf[20:24], uint32(len(e.Command)))
	copy(buf[recordHeaderSize:], e.Command)
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

// scanLog reads records from r (a log file of the given size) and returns the
// entries, the start offset of each record, and goodEnd: the offset just past
// the last valid record.
//
// goodEnd < size means the file ends in a torn record, the normal footprint of
// a crash during an append, and the caller should cut the file back to goodEnd.
// A torn record is one that is cut short, or whose checksum fails but which is
// the very last thing in the file. A bad record with more data after it cannot
// be explained by a crash, so that returns ErrCorrupt instead of dropping data.
//
// Limitation: a damaged size field in the middle of the file looks like a record
// that runs past the end, so it is treated as a torn tail.
func scanLog(r io.Reader, size int64) (entries []Entry, offsets []int64, goodEnd int64, err error) {
	br := bufio.NewReader(r)
	var offset int64
	for offset < size {
		remaining := size - offset
		if remaining < recordHeaderSize {
			return entries, offsets, offset, nil // torn header
		}
		var hdr [recordHeaderSize]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return nil, nil, 0, err
		}
		wantCRC := binary.LittleEndian.Uint32(hdr[0:4])
		index := binary.LittleEndian.Uint64(hdr[4:12])
		term := binary.LittleEndian.Uint64(hdr[12:20])
		cmdSize := binary.LittleEndian.Uint32(hdr[20:24])

		recLen := int64(recordHeaderSize) + int64(cmdSize)
		if recLen > remaining {
			return entries, offsets, offset, nil // torn body (or garbage size); never allocate it
		}
		if cmdSize > MaxCommandSize {
			return nil, nil, 0, fmt.Errorf("%w: record at offset %d claims %d command bytes", ErrCorrupt, offset, cmdSize)
		}
		cmd := make([]byte, cmdSize)
		if _, err := io.ReadFull(br, cmd); err != nil {
			return nil, nil, 0, err
		}

		if crc32.Update(crc32.ChecksumIEEE(hdr[4:]), crc32.IEEETable, cmd) != wantCRC {
			if offset+recLen == size {
				return entries, offsets, offset, nil // damaged final record
			}
			return nil, nil, 0, fmt.Errorf("%w: checksum mismatch at offset %d with data after it", ErrCorrupt, offset)
		}
		if want := uint64(len(entries)) + 1; index != want {
			return nil, nil, 0, fmt.Errorf("%w: record at offset %d has index %d, expected %d", ErrCorrupt, offset, index, want)
		}

		entries = append(entries, Entry{Index: index, Term: term, Command: cmd})
		offsets = append(offsets, offset)
		offset += recLen
	}
	return entries, offsets, offset, nil
}

// syncDir fsyncs a directory so a rename or new file in it survives power loss.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
