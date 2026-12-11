package cluster

import "testing"

func TestPutAndDeleteReachEveryNodesStore(t *testing.T) {
	c := newKVCluster(t, 3)
	leader := c.waitLeader()

	if r := c.mustSubmit(leader, put("c1", 1, "color", "blue")); r.Status != StatusOK {
		t.Fatalf("put: %+v", r)
	}
	c.waitStoreValue("color", "blue")

	if r := c.mustSubmit(leader, get("c1", 2, "color")); r.Status != StatusOK || string(r.Value) != "blue" {
		t.Fatalf("get: %+v", r)
	}
	c.mustSubmit(leader, del("c1", 3, "color"))
	c.waitStoreValue("color", "")
	if r := c.mustSubmit(leader, get("c1", 4, "color")); r.Status != StatusNotFound {
		t.Fatalf("get after delete: %+v", r)
	}
}

// The client's first attempt is committed, then the leader dies before the
// client hears back. The client retries the same request on the new leader.
// Both copies of the request end up in the log; it must be applied once.
func TestRetryAfterLeaderFailureIsAppliedOnce(t *testing.T) {
	c := newKVCluster(t, 5)
	first := c.waitLeader()

	original := c.mustSubmit(first, put("alice", 1, "balance", "100"))
	c.mustSubmit(first, put("bob", 1, "balance", "250")) // another client then changes the value
	c.waitStoreValue("balance", "250")

	c.crash(first)
	second := c.waitLeader()
	retry := c.mustSubmit(second, put("alice", 1, "balance", "100")) // alice's retry, same request id

	c.waitStoreValue("balance", "250", c.running()...)
	if retry.Status != original.Status {
		t.Errorf("retry result = %+v, want the original %+v", retry, original)
	}
	// Every surviving node recorded alice's request exactly once.
	for _, id := range c.running() {
		if seqs := c.node(id).fsm.sessionSeqs(); seqs["alice"] != 1 || seqs["bob"] != 1 {
			t.Errorf("%s sessions = %v", id, seqs)
		}
	}
}

func TestStoresStayIdenticalAcrossAWorkload(t *testing.T) {
	c := newKVCluster(t, 3)
	leader := c.waitLeader()
	for i := 1; i <= 50; i++ {
		key := string(rune('a' + i%7))
		c.mustSubmit(leader, put("c", uint64(i), key, key+string(rune('0'+i%10))))
	}
	c.mustSubmit(leader, del("c", 51, "a"))
	last := c.node(leader).raft.Status().LastLogIndex
	eventually(t, "everyone applied the log", func() bool {
		for _, id := range c.running() {
			if c.node(id).raft.Status().LastApplied < last {
				return false
			}
		}
		return true
	})
	for _, k := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		var want string
		var wantErr error
		for i, id := range c.running() {
			v, err := c.node(id).store.Get([]byte(k))
			if i == 0 {
				want, wantErr = string(v), err
			} else if string(v) != want || (err == nil) != (wantErr == nil) {
				t.Errorf("key %q differs between nodes: %q/%v vs %q/%v", k, v, err, want, wantErr)
			}
		}
	}
}
