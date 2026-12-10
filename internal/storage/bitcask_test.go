package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// ---- helpers ----

func openStore(t *testing.T, dir string, opts Options) *Bitcask {
	t.Helper()
	b, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return b
}

func mustPut(t *testing.T, s Store, k, v string) {
	t.Helper()
	if err := s.Put([]byte(k), []byte(v)); err != nil {
		t.Fatalf("Put(%q): %v", k, err)
	}
}

func mustGet(t *testing.T, s Store, k, want string) {
	t.Helper()
	got, err := s.Get([]byte(k))
	if err != nil {
		t.Fatalf("Get(%q): %v", k, err)
	}
	if string(got) != want {
		t.Fatalf("Get(%q) = %q, want %q", k, got, want)
	}
}

func mustMiss(t *testing.T, s Store, k string) {
	t.Helper()
	if _, err := s.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%q) error = %v, want ErrNotFound", k, err)
	}
}

func dataFilePaths(t *testing.T, dir string) []string {
	t.Helper()
	ids, err := listDataFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, len(ids))
	for i, id := range ids {
		paths[i] = filepath.Join(dir, dataFileName(id))
	}
	return paths
}

// ---- basic operations ----

func TestPutGetDeleteOverwrite(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{})
	defer s.Close()

	mustMiss(t, s, "a")

	mustPut(t, s, "a", "1")
	mustGet(t, s, "a", "1")

	mustPut(t, s, "a", "2") // overwrite
	mustGet(t, s, "a", "2")

	if err := s.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	mustMiss(t, s, "a")

	// Deleting a missing key is a no-op, not an error.
	if err := s.Delete([]byte("never-existed")); err != nil {
		t.Fatalf("Delete of missing key: %v", err)
	}
}

func TestEmptyValueIsNotADelete(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	mustPut(t, s, "k", "")
	mustGet(t, s, "k", "")
	s.Close()

	// The distinction must also survive replay from disk.
	s = openStore(t, dir, Options{})
	defer s.Close()
	mustGet(t, s, "k", "")
}

func TestInvalidInputsAndClosedStore(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{})

	if err := s.Put(nil, []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Errorf("Put empty key: got %v, want ErrEmptyKey", err)
	}
	if err := s.Put(make([]byte, MaxKeySize+1), nil); !errors.Is(err, ErrKeyTooLarge) {
		t.Errorf("Put huge key: got %v, want ErrKeyTooLarge", err)
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("second Close should be a no-op, got %v", err)
	}
	if _, err := s.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Errorf("Get after Close: got %v, want ErrClosed", err)
	}
	if err := s.Put([]byte("a"), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Put after Close: got %v, want ErrClosed", err)
	}
	if err := s.Delete([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Errorf("Delete after Close: got %v, want ErrClosed", err)
	}
}

func TestGetReturnsIndependentCopy(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{})
	defer s.Close()

	val := []byte("original")
	if err := s.Put([]byte("k"), val); err != nil {
		t.Fatal(err)
	}
	val[0] = 'X' // mutating the caller's slice must not affect the store

	got, _ := s.Get([]byte("k"))
	if string(got) != "original" {
		t.Fatalf("got %q, want %q", got, "original")
	}
}

// ---- persistence ----

func TestDataSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	mustPut(t, s, "keep", "v1")
	mustPut(t, s, "overwritten", "old")
	mustPut(t, s, "overwritten", "new")
	mustPut(t, s, "deleted", "x")
	if err := s.Delete([]byte("deleted")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openStore(t, dir, Options{})
	defer s.Close()
	mustGet(t, s, "keep", "v1")
	mustGet(t, s, "overwritten", "new")
	mustMiss(t, s, "deleted")

	// The reopened store must be writable and append to the existing file.
	mustPut(t, s, "after", "reopen")
	mustGet(t, s, "after", "reopen")
}
// ---- file damage helpers ----

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// chopTail removes the last n bytes of the file.
func chopTail(t *testing.T, path string, n int64) {
	t.Helper()
	if err := os.Truncate(path, fileSize(t, path)-n); err != nil {
		t.Fatal(err)
	}
}

func flipLastByte(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func appendBytes(t *testing.T, path string, b []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(b); err != nil {
		t.Fatal(err)
	}
}
