package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
)

// On-disk record layout (little-endian):
//
//	+---------+-----------+----------+------------+-----+-------+
//	| crc32   | timestamp | key size | value size | key | value |
//	| 4 bytes | 8 bytes   | 4 bytes  | 4 bytes    |     |       |
//	+---------+-----------+----------+------------+-----+-------+
//
// The CRC covers every byte after the CRC field itself, so a torn write or a
// flipped bit anywhere in the record is detected.
const (
	headerSize = 4 + 8 + 4 + 4

	// A value size of tombstoneMarker means "this key was deleted" and no
	// value bytes follow. Using a reserved size (instead of an empty value)
	// keeps "deleted" distinct from "set to empty".
	tombstoneMarker = math.MaxUint32

	// MaxKeySize and MaxValueSize bound what we will write, and what we are
	// willing to believe when reading a (possibly corrupt) header.
	MaxKeySize   = 64 << 10 // 64 KiB
	MaxValueSize = 1 << 30  // 1 GiB
)

// errCorrupt means a record is truncated, fails its checksum, or has an
// impossible header. At the tail of the newest file this is expected after a
// crash and is repaired by truncation; anywhere else it is a real error.
var errCorrupt = errors.New("storage: corrupt record")

type record struct {
	timestamp uint64
	key       []byte
	value     []byte
	tombstone bool
}

// encode serializes the record into a single buffer so it can be appended
// with one Write call (fewer chances for a partial write).
func (r *record) encode() []byte {
	valueSize := uint32(len(r.value))
	if r.tombstone {
		valueSize = tombstoneMarker
	}

	buf := make([]byte, headerSize+len(r.key)+len(r.value))
	binary.LittleEndian.PutUint64(buf[4:12], r.timestamp)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(r.key)))
	binary.LittleEndian.PutUint32(buf[16:20], valueSize)
	copy(buf[headerSize:], r.key)
	copy(buf[headerSize+len(r.key):], r.value)

	// Checksum last, over everything except the CRC field.
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

// readRecord decodes one record from r. remaining is how many bytes are left
// in the file, used to reject absurd sizes before allocating.
//
// It returns the record and its total size on disk. At a clean end of input it
// returns io.EOF; for any damaged record it returns an error wrapping errCorrupt.
func readRecord(r io.Reader, remaining int64) (*record, int, error) {
	var hdr [headerSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return nil, 0, io.EOF // no bytes at all: clean end of file
		}
		if err == io.ErrUnexpectedEOF {
			return nil, 0, fmt.Errorf("%w: truncated header", errCorrupt)
		}
		return nil, 0, err
	}

	wantCRC := binary.LittleEndian.Uint32(hdr[0:4])
	timestamp := binary.LittleEndian.Uint64(hdr[4:12])
	keySize := binary.LittleEndian.Uint32(hdr[12:16])
	valueSize := binary.LittleEndian.Uint32(hdr[16:20])

	tombstone := valueSize == tombstoneMarker
	if tombstone {
		valueSize = 0
	}
	if keySize == 0 || keySize > MaxKeySize || valueSize > MaxValueSize {
		return nil, 0, fmt.Errorf("%w: invalid sizes (key=%d value=%d)", errCorrupt, keySize, valueSize)
	}
	bodySize := int64(keySize) + int64(valueSize)
	if int64(headerSize)+bodySize > remaining {
		return nil, 0, fmt.Errorf("%w: record extends past end of file", errCorrupt)
	}

	body := make([]byte, bodySize)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, 0, fmt.Errorf("%w: truncated body", errCorrupt)
		}
		return nil, 0, err
	}

	// Checksum is computed incrementally: header (minus CRC) then body.
	got := crc32.Update(crc32.ChecksumIEEE(hdr[4:]), crc32.IEEETable, body)
	if got != wantCRC {
		return nil, 0, fmt.Errorf("%w: checksum mismatch", errCorrupt)
	}

	rec := &record{
		timestamp: timestamp,
		key:       body[:keySize],
		value:     body[keySize:],
		tombstone: tombstone,
	}
	return rec, headerSize + int(bodySize), nil
}
