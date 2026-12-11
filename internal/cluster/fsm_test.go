package cluster

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"logkv/internal/storage"
)

func openStore(t *testing.T, dir string) *storage.Bitcask {
	t.Helper()
	s, err := storage.Open(dir, storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func newTestFSM(t *testing.T) (*FSM, *storage.Bitcask) {
	t.Helper()
	store := openStore(t, t.TempDir())
	return NewFSM(store), store
}

func apply(t *testing.T, f *FSM, cmd Command) Result {
	t.Helper()
	data, err := f.Apply(1, cmd.Encode())
	if err != nil {
		t.Fatalf("Apply(%+v): %v", cmd, err)
	}
	r, err := DecodeResult(data)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func put(client string, seq uint64, k, v string) Command {
	return Command{Op: OpPut, ClientID: client, Seq: seq, Key: []byte(k), Value: []byte(v)}
}
func get(client string, seq uint64, k string) Command {
	return Command{Op: OpGet, ClientID: client, Seq: seq, Key: []byte(k)}
}
func del(client string, seq uint64, k string) Command {
	return Command{Op: OpDelete, ClientID: client, Seq: seq, Key: []byte(k)}
}

func mustValue(t *testing.T, s storage.Storage, k, want string) {
	t.Helper()
	got, err := s.Get([]byte(k))
	if err != nil || string(got) != want {
		t.Fatalf("store[%q] = %q, %v; want %q", k, got, err, want)
	}
}

func TestFSMPutGetDelete(t *testing.T) {
	f, store := newTestFSM(t)
	if r := apply(t, f, put("c", 1, "k", "v1")); r.Status != StatusOK {
		t.Fatalf("put: %+v", r)
	}
	mustValue(t, store, "k", "v1")
	if r := apply(t, f, get("c", 2, "k")); r.Status != StatusOK || string(r.Value) != "v1" {
		t.Fatalf("get: %+v", r)
	}
	if r := apply(t, f, del("c", 3, "k")); r.Status != StatusOK {
		t.Fatalf("delete: %+v", r)
	}
	if r := apply(t, f, get("c", 4, "k")); r.Status != StatusNotFound {
		t.Fatalf("get after delete: %+v, want not found", r)
	}
	// Deleting a missing key succeeds (it is idempotent).
	if r := apply(t, f, del("c", 5, "never-existed")); r.Status != StatusOK {
		t.Fatalf("delete of missing key: %+v", r)
	}
}

func TestFSMRetryIsNotAppliedAgain(t *testing.T) {
	f, store := newTestFSM(t)
	first := apply(t, f, put("c1", 1, "x", "1"))
	apply(t, f, put("c2", 1, "x", "2")) // someone else overwrites x

	// c1's reply was lost, so it retries the SAME request. Applying it again
	// would wrongly set x back to 1.
	retry := apply(t, f, put("c1", 1, "x", "1"))
	mustValue(t, store, "x", "2")
	if !reflect.DeepEqual(retry, first) {
		t.Errorf("retry got %+v, want the original answer %+v", retry, first)
	}
}

func TestFSMRetryOfAGetReturnsTheOriginalAnswer(t *testing.T) {
	f, _ := newTestFSM(t)
	apply(t, f, put("w", 1, "x", "old"))
	first := apply(t, f, get("r", 1, "x"))
	apply(t, f, put("w", 2, "x", "new"))

	retry := apply(t, f, get("r", 1, "x"))
	if string(first.Value) != "old" || string(retry.Value) != "old" {
		t.Errorf("first = %q, retry = %q; want both to be the value at the time of the original read", first.Value, retry.Value)
	}
}

func TestFSMStaleSequenceIsIgnored(t *testing.T) {
	f, store := newTestFSM(t)
	apply(t, f, put("c", 5, "x", "five"))
	r := apply(t, f, put("c", 3, "x", "three")) // arrives late, after seq 5
	if r.Status != StatusStale {
		t.Fatalf("status = %v, want StatusStale", r.Status)
	}
	mustValue(t, store, "x", "five")
	// Gaps are fine: only "older than the latest" is refused.
	if r := apply(t, f, put("c", 9, "x", "nine")); r.Status != StatusOK {
		t.Fatalf("seq 9 after 5: %+v", r)
	}
}

func TestFSMClientsAreIndependent(t *testing.T) {
	f, store := newTestFSM(t)
	apply(t, f, put("a", 1, "ka", "va"))
	if r := apply(t, f, put("b", 1, "kb", "vb")); r.Status != StatusOK { // same seq, different client
		t.Fatalf("%+v", r)
	}
	mustValue(t, store, "ka", "va")
	mustValue(t, store, "kb", "vb")
}

func TestFSMWithoutClientIDIsNeverDeduplicated(t *testing.T) {
	f, store := newTestFSM(t)
	apply(t, f, put("", 0, "x", "1"))
	apply(t, f, put("", 0, "x", "2"))
	apply(t, f, put("", 0, "x", "1"))
	mustValue(t, store, "x", "1")
	if n := len(f.sessionSeqs()); n != 0 {
		t.Errorf("%d sessions recorded for anonymous requests", n)
	}
}

func TestFSMRejectsBadRequestsDeterministically(t *testing.T) {
	f, store := newTestFSM(t)
	cases := map[string][]byte{
		"garbage":       {0xFF, 0xFF},
		"empty key":     put("c", 1, "", "v").Encode(),
		"oversized key": put("c", 1, string(bytes.Repeat([]byte("k"), storage.MaxKeySize+1)), "v").Encode(),
		"seq zero":      put("c", 0, "k", "v").Encode(),
	}
	for name, data := range cases {
		res, err := f.Apply(1, data)
		if err != nil {
			t.Errorf("%s: Apply returned error %v; a bad request is a result, not a node failure", name, err)
			continue
		}
		if r, _ := DecodeResult(res); r.Status != StatusInvalid {
			t.Errorf("%s: status = %v, want StatusInvalid", name, r.Status)
		}
	}
	if _, err := store.Get([]byte("k")); err == nil {
		t.Error("an invalid request changed the store")
	}
}

func TestFSMStoreFailureIsAnError(t *testing.T) {
	f, store := newTestFSM(t)
	_ = store.Close()
	if _, err := f.Apply(1, put("c", 1, "k", "v").Encode()); err == nil {
		t.Fatal("a failing store must surface as an error so the node stops")
	}
}

// The scenario the dedup table exists for, and the reason it must be rebuilt by
// replay: a duplicate of an early request sits at the end of the log.
func TestFSMDuplicateAtTheEndOfTheLog(t *testing.T) {
	log := []Command{
		put("c1", 1, "x", "1"), // R1
		put("c2", 1, "x", "2"), // R2
		put("c1", 1, "x", "1"), // R1 again (a retry that made it into the log twice)
	}

	// With dedup: x ends at 2.
	f, store := newTestFSM(t)
	for i, c := range log {
		if _, err := f.Apply(uint64(i+1), c.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	mustValue(t, store, "x", "2")

	// Without dedup (control): the duplicate wrongly reverts x to 1.
	f2, store2 := newTestFSM(t)
	for i, c := range log {
		c.ClientID = ""
		if _, err := f2.Apply(uint64(i+1), c.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	mustValue(t, store2, "x", "1")
}

func TestFSMReplayRebuildsTheSameStateAndSessions(t *testing.T) {
	var log []Command
	for i := 1; i <= 20; i++ {
		client := fmt.Sprintf("c%d", i%3)
		log = append(log, put(client, uint64(i), fmt.Sprintf("k%d", i%5), fmt.Sprintf("v%d", i)))
		if i%4 == 0 {
			log = append(log, put(client, uint64(i), "k0", "DUPLICATE")) // a retry of request i
		}
		if i%7 == 0 {
			log = append(log, del(client, uint64(i+100), fmt.Sprintf("k%d", i%5)))
		}
	}
	applyAll := func(f *FSM) {
		for i, c := range log {
			if _, err := f.Apply(uint64(i+1), c.Encode()); err != nil {
				t.Fatal(err)
			}
		}
	}
	dump := func(s storage.Storage) map[string]string {
		out := map[string]string{}
		for i := 0; i < 5; i++ {
			k := fmt.Sprintf("k%d", i)
			if v, err := s.Get([]byte(k)); err == nil {
				out[k] = string(v)
			}
		}
		return out
	}

	// Two replicas fed the same log end up identical.
	a, storeA := newTestFSM(t)
	b, storeB := newTestFSM(t)
	applyAll(a)
	applyAll(b)
	if !reflect.DeepEqual(dump(storeA), dump(storeB)) || !reflect.DeepEqual(a.sessionSeqs(), b.sessionSeqs()) {
		t.Fatal("two replicas applying the same log diverged")
	}
	for k, v := range dump(storeA) {
		if v == "DUPLICATE" {
			t.Fatalf("a duplicate request was applied to %s", k)
		}
	}

	// A restarted node has a fresh FSM (empty table) over a store that ALREADY
	// holds the final state. Replaying the whole log must leave both the store
	// and the table exactly as they were.
	wantStore, wantSessions := dump(storeA), a.sessionSeqs()
	replayed := NewFSM(storeA)
	applyAll(replayed)
	if got := dump(storeA); !reflect.DeepEqual(got, wantStore) {
		t.Errorf("replay changed the store:\n got  %v\n want %v", got, wantStore)
	}
	if got := replayed.sessionSeqs(); !reflect.DeepEqual(got, wantSessions) {
		t.Errorf("replay rebuilt a different dedup table:\n got  %v\n want %v", got, wantSessions)
	}
}
