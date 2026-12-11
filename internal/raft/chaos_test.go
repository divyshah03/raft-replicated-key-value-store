package raft

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The chaos test runs a 5-node cluster while a "nemesis" randomly crashes and
// restarts nodes, isolates nodes, splits the network, and makes it slow, lossy
// and duplicating. A client keeps writing the whole time. When the faults stop,
// the cluster must converge, and every safety property must have held throughout
// and every acknowledged write must be present exactly once.
//
// The seed fixes the nemesis's decisions and the network's randomness, and is
// printed so a failing run can be repeated. (Goroutine scheduling still varies
// from run to run, so a seed makes a failure likely to repeat, not certain.)
//
// Defaults are short enough for normal `go test`. For a long soak:
//
//	LOGKV_CHAOS_SEEDS=50 LOGKV_CHAOS_SECONDS=10 go test -race -run TestChaos ./internal/raft/
func TestChaos(t *testing.T) {
	seeds := envInt("LOGKV_CHAOS_SEEDS", 3)
	seconds := envInt("LOGKV_CHAOS_SECONDS", 3)
	for seed := 1; seed <= seeds; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Logf("chaos seed %d, %ds of faults (rerun with LOGKV_CHAOS_SEEDS/LOGKV_CHAOS_SECONDS)", seed, seconds)
			runChaos(t, int64(seed), time.Duration(seconds)*time.Second)
		})
	}
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func runChaos(t *testing.T, seed int64, duration time.Duration) {
	c := newClusterWith(t, 5, clusterOpts{netSeed: seed})
	rng := rand.New(rand.NewSource(seed))

	var wg sync.WaitGroup
	stopFaults := make(chan struct{})

	// ---- the client: writes unique commands and records which were acknowledged ----
	var ackMu sync.Mutex
	var acked []string
	var attempts atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		crng := rand.New(rand.NewSource(seed * 31))
		for i := 0; ; i++ {
			select {
			case <-stopFaults:
				return
			default:
			}
			running := c.running()
			if len(running) == 0 {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			target := c.node(running[crng.Intn(len(running))])
			if target == nil {
				continue
			}
			cmd := fmt.Sprintf("w%d-%d", seed, i)
			attempts.Add(1)
			ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
			_, err := target.Submit(ctx, []byte(cmd))
			cancel()
			if err == nil {
				ackMu.Lock()
				acked = append(acked, cmd)
				ackMu.Unlock()
			} else {
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	// ---- the monitor: watches safety invariants continuously ----
	wg.Add(1)
	go func() {
		defer wg.Done()
		ic := newInvariantChecker()
		for {
			for _, id := range c.running() {
				if n := c.node(id); n != nil {
					for _, v := range ic.observe(snapshotOf(n)) {
						t.Errorf("INVARIANT VIOLATED (seed %d): %s", seed, v)
					}
				}
			}
			select {
			case <-stopFaults:
				return
			case <-time.After(15 * time.Millisecond):
			}
		}
	}()

	// ---- the nemesis: random faults until time is up ----
	down := map[NodeID]bool{}
	isolated := map[NodeID]bool{}
	deadline := time.Now().Add(duration)
	faults := 0
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(40+rng.Intn(160)) * time.Millisecond)
		id := c.ids[rng.Intn(len(c.ids))]
		faults++
		switch rng.Intn(8) {
		case 0, 1: // crash a node (never more than two down, so a majority can exist)
			if !down[id] && len(down) < 2 {
				c.crash(id)
				down[id] = true
			}
		case 2: // restart a crashed node
			for d := range down {
				c.start(d)
				delete(down, d)
				break
			}
		case 3: // isolate a node that is still running
			if !down[id] {
				c.net.Disconnect(id)
				isolated[id] = true
			}
		case 4: // reconnect isolated nodes
			for i := range isolated {
				if !down[i] {
					c.net.Connect(i)
				}
				delete(isolated, i)
			}
		case 5: // split the network in two random groups
			var a, b []NodeID
			for _, n := range c.ids {
				if rng.Intn(2) == 0 {
					a = append(a, n)
				} else {
					b = append(b, n)
				}
			}
			c.net.Partition(a, b)
		case 6:
			c.net.Heal()
		case 7: // change how bad the network is
			c.net.SetDelay(0, time.Duration(rng.Intn(15))*time.Millisecond)
			c.net.SetDropRate(float64(rng.Intn(20)) / 100)
			c.net.SetDuplicateRate(float64(rng.Intn(15)) / 100)
		}
	}

	// ---- end the faults and let the cluster settle ----
	c.net.Heal()
	c.net.SetDelay(0, 0)
	c.net.SetDropRate(0)
	c.net.SetDuplicateRate(0)
	for id := range isolated {
		if !down[id] {
			c.net.Connect(id)
		}
	}
	for id := range down {
		c.start(id)
	}
	// Keep the client and monitor running through the settling period, so a
	// violation during recovery is also caught. Then stop them.
	leader := c.waitForAgreement()
	finalCmd := fmt.Sprintf("final-%d", seed)
	var finalIdx uint64
	eventually(t, waitLong, "the final command to be accepted", func() bool {
		l, ok := c.leaderAmong(nil)
		if !ok {
			return false
		}
		idx, _, err := c.node(l).Propose([]byte(finalCmd))
		if err != nil {
			return false
		}
		finalIdx = idx
		leader = l
		return true
	})
	close(stopFaults)
	wg.Wait()
	_ = leader

	// Every node ends up with the same log, fully committed and applied. (The
	// final command may have been overwritten if leadership changed once more
	// right after it was proposed, so wait on whatever the common log is.)
	var finalLog []Entry
	eventually(t, waitLong, "all nodes to converge on one fully applied log", func() bool {
		finalLog = c.logOf(c.ids[0])
		last := uint64(len(finalLog))
		for _, id := range c.ids {
			st := c.status(id)
			if st.LastApplied < last || st.LastLogIndex != last || !sameEntries(c.logOf(id), finalLog) {
				return false
			}
		}
		return last >= finalIdx-1
	})

	// Leader completeness, end to end: every acknowledged write is in the final
	// log and was applied exactly once on every node.
	ackMu.Lock()
	defer ackMu.Unlock()
	inLog := map[string]int{}
	for _, e := range finalLog {
		inLog[string(e.Command)]++
	}
	for _, cmd := range acked {
		if inLog[cmd] != 1 {
			t.Errorf("seed %d: acknowledged write %q appears %d times in the final log, want exactly 1", seed, cmd, inLog[cmd])
		}
	}
	for _, id := range c.ids {
		applied := map[string]int{}
		for _, a := range c.smOf(id).snapshot() {
			applied[a.cmd]++
		}
		for _, cmd := range acked {
			if applied[cmd] != 1 {
				t.Errorf("seed %d: %s applied acknowledged write %q %d times, want exactly 1", seed, id, cmd, applied[cmd])
			}
		}
	}
	c.checkLogMatching()
	t.Logf("seed %d: %d faults injected, %d writes attempted, %d acknowledged, final log has %d entries",
		seed, faults, attempts.Load(), len(acked), len(finalLog))
	if len(acked) == 0 {
		t.Errorf("seed %d: no write was ever acknowledged; the test proved nothing", seed)
	}
}
