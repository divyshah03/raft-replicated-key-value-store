package main

import (
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"logkv/internal/storage"
)

func tempDir(prefix string) (string, func()) {
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		fatal(err)
	}
	return dir, func() { _ = os.RemoveAll(dir) }
}

func keyFor(i int) []byte { return []byte(fmt.Sprintf("key-%010d", i)) }

func dirSize(dir string) int64 {
	var total int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func perSec(n int, d time.Duration) string { return fmt.Sprintf("%.0f", float64(n)/d.Seconds()) }

// benchStorage measures the single-node Bitcask engine on its own: no Raft, no network.
func benchStorage(w io.Writer, o options) error {
	fmt.Fprintf(w, "## Single node storage engine (Bitcask, no Raft, no network)\n\n")
	fmt.Fprintf(w, "One goroutine. Writes are Puts of distinct keys; reads are Gets of random existing keys. ")
	fmt.Fprintf(w, "\"fsync\" means every Put is synced to disk before it returns.\n\n")
	table(w, "Value size", "fsync", "Operations", "Writes/sec", "Reads/sec")

	for _, valueSize := range []int{100, 1024} {
		for _, sync := range []bool{false, true} {
			n := 200_000
			if sync {
				n = 2_000
			}
			if o.quick {
				n /= 10
			}
			writes, reads, err := runStorage(valueSize, sync, n)
			if err != nil {
				return err
			}
			row(w, fmt.Sprintf("%d B", valueSize), sync, n, perSec(n, writes), perSec(n, reads))
		}
	}
	fmt.Fprintln(w)
	return nil
}

func runStorage(valueSize int, sync bool, n int) (writes, reads time.Duration, err error) {
	dir, cleanup := tempDir("logkv-bench-storage-")
	defer cleanup()
	db, err := storage.Open(dir, storage.Options{SyncOnWrite: sync})
	if err != nil {
		return 0, 0, err
	}
	defer db.Close()

	value := make([]byte, valueSize)
	rand.New(rand.NewSource(1)).Read(value)

	start := time.Now()
	for i := 0; i < n; i++ {
		if err := db.Put(keyFor(i), value); err != nil {
			return 0, 0, err
		}
	}
	writes = time.Since(start)

	rng := rand.New(rand.NewSource(2))
	start = time.Now()
	for i := 0; i < n; i++ {
		if _, err := db.Get(keyFor(rng.Intn(n))); err != nil {
			return 0, 0, err
		}
	}
	reads = time.Since(start)
	return writes, reads, nil
}

// benchRecovery measures how long Open takes to rebuild the in-memory index by
// scanning the data files after a clean close.
func benchRecovery(w io.Writer, o options) error {
	fmt.Fprintf(w, "## Recovery: time to rebuild the index on open\n\n")
	fmt.Fprintf(w, "Keys have 100-byte values and are all distinct. Open scans every data file and rebuilds the hash index.\n\n")
	table(w, "Keys", "Data on disk", "Files", "Open time")

	sizes := []int{10_000, 100_000, 1_000_000}
	if o.quick {
		sizes = []int{10_000, 100_000}
	}
	for _, n := range sizes {
		dir, cleanup := tempDir("logkv-bench-recovery-")
		db, err := storage.Open(dir, storage.Options{})
		if err != nil {
			cleanup()
			return err
		}
		value := make([]byte, 100)
		for i := 0; i < n; i++ {
			if err := db.Put(keyFor(i), value); err != nil {
				cleanup()
				return err
			}
		}
		if err := db.Close(); err != nil {
			cleanup()
			return err
		}

		start := time.Now()
		db, err = storage.Open(dir, storage.Options{})
		took := time.Since(start)
		if err != nil {
			cleanup()
			return err
		}
		files, _ := filepath.Glob(filepath.Join(dir, "*.data"))
		size := dirSize(dir)
		// Spot-check that the rebuilt index is right, so we are not timing a broken open.
		if _, err := db.Get(keyFor(n - 1)); err != nil {
			_ = db.Close()
			cleanup()
			return fmt.Errorf("after reopen, last key missing: %w", err)
		}
		_ = db.Close()
		cleanup()
		row(w, n, humanBytes(size), len(files), took.Round(time.Millisecond))
	}
	fmt.Fprintln(w)
	return nil
}

// benchCompaction measures disk space before and after Compact on a store full of overwritten keys.
func benchCompaction(w io.Writer, o options) error {
	fmt.Fprintf(w, "## Compaction: disk space before and after\n\n")
	keys, versions := 50_000, 5
	if o.quick {
		keys = 10_000
	}
	fmt.Fprintf(w, "%d keys with 1 KiB values, each written %d times (so 4/5 of the data is dead), then 20%% of the keys deleted. Data files rotate at 8 MiB.\n\n", keys, versions)

	dir, cleanup := tempDir("logkv-bench-compact-")
	defer cleanup()
	db, err := storage.Open(dir, storage.Options{MaxFileSize: 8 << 20})
	if err != nil {
		return err
	}
	defer db.Close()

	value := make([]byte, 1024)
	for v := 0; v < versions; v++ {
		for i := 0; i < keys; i++ {
			value[0] = byte(v)
			if err := db.Put(keyFor(i), value); err != nil {
				return err
			}
		}
	}
	for i := 0; i < keys; i += 5 {
		if err := db.Delete(keyFor(i)); err != nil {
			return err
		}
	}
	before := dirSize(dir)

	start := time.Now()
	if err := db.Compact(); err != nil {
		return err
	}
	took := time.Since(start)
	after := dirSize(dir)

	// The newest version of every live key must have survived.
	for i := 0; i < keys; i++ {
		_, err := db.Get(keyFor(i))
		deleted := i%5 == 0
		if deleted && err == nil || !deleted && err != nil {
			return fmt.Errorf("after compaction key %d: deleted=%v err=%v", i, deleted, err)
		}
	}

	table(w, "Before", "After", "Saved", "Compaction time")
	row(w, humanBytes(before), humanBytes(after), fmt.Sprintf("%.0f%%", 100*(1-float64(after)/float64(before))), took.Round(time.Millisecond))
	fmt.Fprintln(w)
	return nil
}
