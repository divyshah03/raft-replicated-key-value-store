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

func mustPut(t *testing.T, s Storage, k, v string) {
	t.Helper()
	if err := s.Put([]byte(k), []byte(v)); err != nil {
		t.Fatalf("Put(%q): %v", k, err)
	}
}

func mustGet(t *testing.T, s Storage, k, want string) {
	t.Helper()
	got, err := s.Get([]byte(k))
	if err != nil {
		t.Fatalf("Get(%q): %v", k, err)
	}
	if string(got) != want {
		t.Fatalf("Get(%q) = %q, want %q", k, got, want)
	}
}

func mustMiss(t *testing.T, s Storage, k string) {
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

// ---- crash recovery ----

func TestCrashRecovery(t *testing.T) {
	const n = 10
	key := func(i int) string { return fmt.Sprintf("key-%02d", i) }
	val := func(i int) string { return fmt.Sprintf("value-%02d", i) }
	lastRecordSize := int64(headerSize + len(key(n-1)) + len(val(n-1)))

	cases := []struct {
		name   string
		damage func(t *testing.T, path string)
	}{
		{"truncated mid-body", func(t *testing.T, path string) {
			chopTail(t, path, lastRecordSize/2)
		}},
		{"truncated mid-header", func(t *testing.T, path string) {
			chopTail(t, path, lastRecordSize-5) // only 5 bytes of the record remain
		}},
		{"last record is one byte short", func(t *testing.T, path string) {
			chopTail(t, path, 1)
		}},
		{"flipped bit in last value", func(t *testing.T, path string) {
			flipLastByte(t, path)
		}},
		{"garbage appended", func(t *testing.T, path string) {
			appendBytes(t, path, bytes.Repeat([]byte{0xAB}, 37))
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := openStore(t, dir, Options{})
			for i := 0; i < n; i++ {
				mustPut(t, s, key(i), val(i))
			}
			s.Close()

			path := dataFilePaths(t, dir)[0]
			validEnd := fileSize(t, path) - lastRecordSize
			tc.damage(t, path)

			s = openStore(t, dir, Options{})
			// Everything before the damaged record is intact.
			for i := 0; i < n-1; i++ {
				mustGet(t, s, key(i), val(i))
			}
			// The damaged record is gone ("garbage appended" damages nothing
			// that was acknowledged, so the last key is legitimately present).
			if tc.name != "garbage appended" {
				mustMiss(t, s, key(n-1))
				if got := fileSize(t, path); got != validEnd {
					t.Errorf("file size after recovery = %d, want %d (damaged tail removed)", got, validEnd)
				}
			} else {
				mustGet(t, s, key(n-1), val(n-1))
			}

			// New writes land on a clean record boundary and persist.
			mustPut(t, s, "post-crash", "ok")
			s.Close()
			s = openStore(t, dir, Options{})
			defer s.Close()
			mustGet(t, s, "post-crash", "ok")
			mustGet(t, s, key(0), val(0))
		})
	}
}

func TestCorruptionInOlderFileIsAnError(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{MaxFileSize: 128})
	for i := 0; i < 20; i++ {
		mustPut(t, s, fmt.Sprintf("k%02d", i), "some-value")
	}
	s.Close()

	paths := dataFilePaths(t, dir)
	if len(paths) < 2 {
		t.Fatalf("need multiple files for this test, got %d", len(paths))
	}
	flipLastByte(t, paths[0]) // damage a sealed, non-newest file

	if _, err := Open(dir, Options{MaxFileSize: 128}); !errors.Is(err, errCorrupt) {
		t.Fatalf("Open error = %v, want errCorrupt (must not silently drop data)", err)
	}
}

// ---- rotation ----

func TestFileRotation(t *testing.T) {
	dir := t.TempDir()
	const maxSize = 256
	opts := Options{MaxFileSize: maxSize}
	s := openStore(t, dir, opts)

	const n = 50
	for i := 0; i < n; i++ {
		mustPut(t, s, fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d", i))
	}
	mustPut(t, s, "key-000", "rewritten") // overwrite lands in a newer file than the original
	if err := s.Delete([]byte("key-001")); err != nil {
		t.Fatal(err)
	}

	paths := dataFilePaths(t, dir)
	if len(paths) < 3 {
		t.Fatalf("expected several data files, got %d", len(paths))
	}
	for _, p := range paths {
		if sz := fileSize(t, p); sz > maxSize {
			t.Errorf("%s is %d bytes, exceeds max %d", filepath.Base(p), sz, maxSize)
		}
	}

	check := func(s *Bitcask) {
		t.Helper()
		mustGet(t, s, "key-000", "rewritten")
		mustMiss(t, s, "key-001")
		for i := 2; i < n; i++ {
			mustGet(t, s, fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d", i))
		}
	}
	check(s) // reads spanning many files while open
	s.Close()

	s = openStore(t, dir, opts)
	defer s.Close()
	check(s) // and after rebuilding the index from all files
}

func TestOversizedRecordGetsItsOwnFile(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{MaxFileSize: 64})
	defer s.Close()

	big := string(bytes.Repeat([]byte("x"), 500)) // far larger than MaxFileSize
	mustPut(t, s, "small-1", "a")
	mustPut(t, s, "big", big)
	mustPut(t, s, "small-2", "b")

	mustGet(t, s, "small-1", "a")
	mustGet(t, s, "big", big)
	mustGet(t, s, "small-2", "b")
}

// ---- concurrency ----

func TestConcurrentAccess(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{MaxFileSize: 1024})
	defer s.Close()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := []byte(fmt.Sprintf("w%d-k%d", w, i%20))
				v := []byte(fmt.Sprintf("v%d", i))
				if err := s.Put(k, v); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if got, err := s.Get(k); err != nil || !bytes.Equal(got, v) {
					t.Errorf("Get(%s) = %q, %v; want %q", k, got, err, v)
					return
				}
			}
		}(w)
	}
	wg.Wait()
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
