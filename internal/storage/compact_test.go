package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// ---- helpers ----

// model is the expected contents of a store: a present key maps to its value,
// and a key set to deleted must be absent.
type model struct {
	live    map[string]string
	deleted []string
}

func (m model) check(t *testing.T, s Storage) {
	t.Helper()
	for k, v := range m.live {
		mustGet(t, s, k, v)
	}
	for _, k := range m.deleted {
		mustMiss(t, s, k)
	}
}

// buildWorkload writes n keys, overwrites every third one, and deletes every
// fifth one, so the log is full of garbage. It returns the expected state.
func buildWorkload(t *testing.T, s Storage, n int) model {
	t.Helper()
	m := model{live: map[string]string{}}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key-%03d", i)
		v := fmt.Sprintf("value-%03d", i)
		mustPut(t, s, k, v)
		m.live[k] = v
	}
	for i := 0; i < n; i += 3 {
		k := fmt.Sprintf("key-%03d", i)
		v := fmt.Sprintf("rewritten-%03d", i)
		mustPut(t, s, k, v)
		m.live[k] = v
	}
	for i := 0; i < n; i += 5 {
		k := fmt.Sprintf("key-%03d", i)
		if err := s.Delete([]byte(k)); err != nil {
			t.Fatal(err)
		}
		delete(m.live, k)
		m.deleted = append(m.deleted, k)
	}
	return m
}

func totalDataSize(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	for _, p := range dataFilePaths(t, dir) {
		total += fileSize(t, p)
	}
	return total
}

// snapshotFiles returns the contents of every data file, keyed by file name.
func snapshotFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	snap := map[string][]byte{}
	for _, p := range dataFilePaths(t, dir) {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		snap[filepath.Base(p)] = data
	}
	return snap
}

func mustCompact(t *testing.T, s *Bitcask) {
	t.Helper()
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

// ---- tests ----

func TestCompactKeepsLiveDataAndShrinksFiles(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MaxFileSize: 512}
	s := openStore(t, dir, opts)
	want := buildWorkload(t, s, 60)

	before := totalDataSize(t, dir)
	mustCompact(t, s)
	after := totalDataSize(t, dir)

	if after >= before {
		t.Errorf("disk usage did not shrink: before=%d after=%d", before, after)
	}
	want.check(t, s)

	// New writes work after compaction, and everything survives a reopen
	// (including deleted keys staying deleted).
	mustPut(t, s, "after-compact", "ok")
	want.live["after-compact"] = "ok"
	want.check(t, s)
	s.Close()

	s = openStore(t, dir, opts)
	defer s.Close()
	want.check(t, s)
}

func TestCompactLeavesOnlyLiveRecords(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	defer s.Close()
	mustPut(t, s, "a", "1")
	mustPut(t, s, "a", "2")
	mustPut(t, s, "a", "3")
	mustPut(t, s, "gone", "x")
	if err := s.Delete([]byte("gone")); err != nil {
		t.Fatal(err)
	}
	mustCompact(t, s)

	// Exactly one record (key "a") should remain: header + 1-byte key + 1-byte value.
	want := int64(headerSize + 1 + 1)
	if got := totalDataSize(t, dir); got != want {
		t.Errorf("data size after compaction = %d, want %d", got, want)
	}
}

func TestCompactAcrossManyFiles(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MaxFileSize: 200} // small, so merged output spans several files
	s := openStore(t, dir, opts)
	want := buildWorkload(t, s, 80)

	mustCompact(t, s)
	if n := len(dataFilePaths(t, dir)); n < 3 {
		t.Errorf("expected merged output in several files, got %d files", n)
	}
	for _, p := range dataFilePaths(t, dir) {
		if sz := fileSize(t, p); sz > opts.MaxFileSize {
			t.Errorf("%s is %d bytes, exceeds max %d", filepath.Base(p), sz, opts.MaxFileSize)
		}
	}
	want.check(t, s)
	mustCompact(t, s) // compacting an already-compact store is harmless
	want.check(t, s)
	s.Close()

	s = openStore(t, dir, opts)
	defer s.Close()
	want.check(t, s)
}

func TestCompactEmptyStore(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	mustPut(t, s, "k", "v")
	if err := s.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	mustCompact(t, s) // nothing live: every old file is dropped
	mustMiss(t, s, "k")
	mustPut(t, s, "k2", "v2")
	s.Close()

	s = openStore(t, dir, Options{})
	defer s.Close()
	mustGet(t, s, "k2", "v2")
	mustMiss(t, s, "k")
}

// A crash during compaction can leave old files behind. These tests recreate
// that: compact, then put the old files back, and check that reopening still
// gives exactly the same data.
func TestCompactCrashLeavesOldFilesBehind(t *testing.T) {
	cases := []struct {
		name        string
		skipOldest  int // old files already deleted when the "crash" happened
		description string
	}{
		{"no old file deleted yet", 0, "crash right after the merged files were written"},
		{"oldest file deleted", 1, "crash partway through deleting old files"},
		{"three oldest files deleted", 3, "crash later in the deletion pass"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{MaxFileSize: 256}
			s := openStore(t, dir, opts)
			want := buildWorkload(t, s, 60)

			old := snapshotFiles(t, dir)
			names := make([]string, 0, len(old))
			for name := range old {
				names = append(names, name)
			}
			slices.Sort(names) // file names are zero-padded, so this is oldest first

			mustCompact(t, s)
			s.Close()

			// Put back the old files that "survived" the crash. Deletion is
			// oldest first, so the survivors are always the newest old files.
			for _, name := range names[tc.skipOldest:] {
				if err := os.WriteFile(filepath.Join(dir, name), old[name], 0o644); err != nil {
					t.Fatal(err)
				}
			}

			s = openStore(t, dir, opts)
			defer s.Close()
			want.check(t, s)
		})
	}
}

func TestCompactAbortsOnCorruptRecord(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	defer s.Close()
	mustPut(t, s, "a", "1")
	mustPut(t, s, "b", "2")
	mustPut(t, s, "c", "3")

	path := dataFilePaths(t, dir)[0]
	flipLastByte(t, path) // corrupts the value of "c" on disk
	before := snapshotFiles(t, dir)

	err := s.Compact()
	if !errors.Is(err, errCorrupt) {
		t.Fatalf("Compact error = %v, want errCorrupt", err)
	}

	// The failed compaction left no trace: same files, same bytes, store usable.
	after := snapshotFiles(t, dir)
	if len(after) != len(before) {
		t.Fatalf("file set changed: %d files before, %d after", len(before), len(after))
	}
	for name, data := range before {
		if string(after[name]) != string(data) {
			t.Errorf("%s was modified by a failed compaction", name)
		}
	}
	mustGet(t, s, "a", "1")
	mustGet(t, s, "b", "2")
	mustPut(t, s, "d", "4")
	mustGet(t, s, "d", "4")
}

func TestCompactOnClosedStore(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{})
	s.Close()
	if err := s.Compact(); !errors.Is(err, ErrClosed) {
		t.Errorf("Compact on closed store = %v, want ErrClosed", err)
	}
}

// Run with -race: compaction swaps the index and file handles, so concurrent
// readers and writers must never see a half-updated state.
func TestCompactConcurrentWithReadsAndWrites(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{MaxFileSize: 512})
	defer s.Close()
	for i := 0; i < 50; i++ {
		mustPut(t, s, fmt.Sprintf("stable-%02d", i), fmt.Sprintf("v%02d", i))
	}

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("w%d-%d", w, i%10)
				v := fmt.Sprintf("v%d", i)
				if err := s.Put([]byte(k), []byte(v)); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if got, err := s.Get([]byte(k)); err != nil || string(got) != v {
					t.Errorf("Get(%s) = %q, %v; want %q", k, got, err, v)
					return
				}
				stable := fmt.Sprintf("stable-%02d", i%50)
				if _, err := s.Get([]byte(stable)); err != nil {
					t.Errorf("Get(%s): %v", stable, err)
					return
				}
			}
		}(w)
	}
	for i := 0; i < 5; i++ {
		if err := s.Compact(); err != nil {
			t.Errorf("Compact: %v", err)
		}
	}
	wg.Wait()
}
