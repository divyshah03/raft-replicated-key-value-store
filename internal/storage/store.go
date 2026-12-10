// Package storage defines the Store interface and its engine implementations.
package storage

import "errors"

var (
	// ErrNotFound is returned by Get when the key does not exist.
	ErrNotFound = errors.New("storage: key not found")
	// ErrClosed is returned when a Store is used after Close.
	ErrClosed = errors.New("storage: store is closed")
	// ErrEmptyKey is returned when a key has zero length.
	ErrEmptyKey = errors.New("storage: key must not be empty")
	// ErrKeyTooLarge / ErrValueTooLarge guard against sizes the record
	// format cannot represent (and against corrupt length fields on read).
	ErrKeyTooLarge   = errors.New("storage: key too large")
	ErrValueTooLarge = errors.New("storage: value too large")
)

// Store is the contract every storage engine implements. The Raft layer will
// depend only on this interface, so engines (Bitcask, LSM tree) are swappable.
//
// Implementations must be safe for concurrent use by multiple goroutines.
type Store interface {
	// Get returns the value for key, or ErrNotFound.
	Get(key []byte) ([]byte, error)

	// Put stores value under key, overwriting any previous value.
	Put(key, value []byte) error

	// Delete removes key. Deleting a missing key is not an error, which keeps
	// the operation idempotent (important when Raft replays commands).
	Delete(key []byte) error

	// Close flushes and releases resources. The Store is unusable afterwards.
	Close() error
}
