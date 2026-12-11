package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"logkv/internal/api"
	"logkv/internal/cluster"
	"logkv/internal/raft"
)

// liveCluster is a set of real nodes in this process, on localhost ports.
type liveCluster struct {
	ids   []raft.NodeID
	peers map[raft.NodeID]string
	dirs  map[raft.NodeID]string
	addrs map[raft.NodeID]string
	nodes map[raft.NodeID]*cluster.Node
	noSyn bool
	root  string
}

func newLiveCluster(n int, noSync bool) (*liveCluster, error) {
	root, err := os.MkdirTemp("", "logkv-bench-cluster-")
	if err != nil {
		return nil, err
	}
	c := &liveCluster{
		peers: map[raft.NodeID]string{}, dirs: map[raft.NodeID]string{}, addrs: map[raft.NodeID]string{},
		nodes: map[raft.NodeID]*cluster.Node{}, noSyn: noSync, root: root,
	}
	listeners := map[raft.NodeID]net.Listener{}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			c.close()
			return nil, err
		}
		c.ids = append(c.ids, id)
		listeners[id] = ln
		c.addrs[id] = ln.Addr().String()
		c.peers[id] = "http://" + ln.Addr().String()
		c.dirs[id] = filepath.Join(root, string(id))
	}
	for _, id := range c.ids {
		if err := c.start(id, listeners[id]); err != nil {
			c.close()
			return nil, err
		}
	}
	return c, nil
}

// start launches a node with the server's default timing (500-1000 ms election
// timeout, 100 ms heartbeat), i.e. what you get from `server` with no flags.
func (c *liveCluster) start(id raft.NodeID, ln net.Listener) error {
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", c.addrs[id]); err != nil {
			return err
		}
	}
	node, err := cluster.Start(cluster.Config{
		ID: id, Peers: c.peers, DataDir: c.dirs[id], Listener: ln, NoSync: c.noSyn,
	})
	if err != nil {
		return err
	}
	c.nodes[id] = node
	return nil
}

func (c *liveCluster) stop(id raft.NodeID) {
	if n := c.nodes[id]; n != nil {
		_ = n.Stop()
		delete(c.nodes, id)
	}
}

func (c *liveCluster) close() {
	for id := range c.nodes {
		c.stop(id)
	}
	_ = os.RemoveAll(c.root)
}

func (c *liveCluster) urls() []string {
	var out []string
	for _, id := range c.ids {
		out = append(out, c.peers[id])
	}
	return out
}

// leader returns the ready leader among running nodes, or "".
func (c *liveCluster) leader() raft.NodeID {
	for id, n := range c.nodes {
		if st := n.Raft().Status(); st.Role == raft.Leader && st.LeaderReady {
			return id
		}
	}
	return ""
}

func (c *liveCluster) waitLeader(timeout time.Duration) (raft.NodeID, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id := c.leader(); id != "" {
			return id, nil
		}
		time.Sleep(time.Millisecond)
	}
	return "", fmt.Errorf("no leader within %v", timeout)
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

// benchCluster measures write throughput and latency through the client API,
// on 3 and 5 nodes, with fsync on (the default) and off.
func benchCluster(w io.Writer, o options) error {
	fmt.Fprintf(w, "## Cluster write throughput and latency\n\n")
	fmt.Fprintf(w, "%d concurrent clients (one `api.Client` each) PUT distinct keys with 100-byte values through the HTTP API for %v per run, after a 1 s warm-up. ", o.clients, o.clusterTime)
	fmt.Fprintf(w, "Latency is the time for one PUT to be acknowledged (committed on a majority and applied on the leader). ")
	fmt.Fprintf(w, "All nodes run in this one process and talk over localhost, so there is no real network latency. ")
	fmt.Fprintf(w, "\"fsync on\" is the server default: every Raft state change is synced to disk before replying.\n\n")
	table(w, "Nodes", "fsync", "Writes/sec", "p50", "p99", "Writes measured", "Failed")

	for _, n := range []int{3, 5} {
		for _, noSync := range []bool{false, true} {
			res, err := runClusterWrites(n, noSync, o)
			if err != nil {
				return err
			}
			fsync := "on"
			if noSync {
				fsync = "off"
			}
			row(w, n, fsync, fmt.Sprintf("%.0f", res.perSec), res.p50.Round(10*time.Microsecond), res.p99.Round(10*time.Microsecond), res.count, res.failed)
		}
	}
	fmt.Fprintln(w)
	return nil
}

type writeResult struct {
	perSec   float64
	p50, p99 time.Duration
	count    int
	failed   int
}

func runClusterWrites(nodes int, noSync bool, o options) (writeResult, error) {
	c, err := newLiveCluster(nodes, noSync)
	if err != nil {
		return writeResult{}, err
	}
	defer c.close()
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		return writeResult{}, err
	}

	var (
		mu        sync.Mutex
		latencies []time.Duration
		failed    int
		measuring sync.WaitGroup
	)
	warmupEnd := time.Now().Add(time.Second)
	end := warmupEnd.Add(o.clusterTime)
	value := make([]byte, 100)

	for i := 0; i < o.clients; i++ {
		measuring.Add(1)
		go func(id int) {
			defer measuring.Done()
			cl := api.NewClient(c.urls(), api.ClientOptions{AttemptTimeout: 10 * time.Second})
			defer cl.Close()
			for j := 0; time.Now().Before(end); j++ {
				key := fmt.Sprintf("c%d-%d", id, j)
				start := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				err := cl.Put(ctx, key, value)
				cancel()
				took := time.Since(start)
				if start.Before(warmupEnd) {
					continue
				}
				mu.Lock()
				if err != nil {
					failed++
				} else {
					latencies = append(latencies, took)
				}
				mu.Unlock()
			}
		}(i)
	}
	measuring.Wait()

	sort.Slice(latencies, func(a, b int) bool { return latencies[a] < latencies[b] })
	return writeResult{
		perSec: float64(len(latencies)) / o.clusterTime.Seconds(),
		p50:    percentile(latencies, 0.50), p99: percentile(latencies, 0.99),
		count: len(latencies), failed: failed,
	}, nil
}

// benchFailover kills the leader and measures how long until a new leader is
// ready to serve (elected AND its state machine caught up to its own no-op).
func benchFailover(w io.Writer, o options) error {
	fmt.Fprintf(w, "## Failover: time to a new ready leader after killing the leader\n\n")
	fmt.Fprintf(w, "Default server timing: election timeout random in 500-1000 ms, heartbeat 100 ms. ")
	fmt.Fprintf(w, "The timer starts when the leader's process-equivalent has stopped (its node, HTTP server and files closed) ")
	fmt.Fprintf(w, "and ends when a different node reports it is leader and has applied its own no-op entry. ")
	fmt.Fprintf(w, "%d kills per cluster size; the killed node is restarted and must rejoin before the next kill.\n\n", o.failovers)
	table(w, "Nodes", "Kills", "Min", "Median", "p90", "Max")

	for _, n := range []int{3, 5} {
		times, err := runFailovers(n, o.failovers)
		if err != nil {
			return err
		}
		sort.Slice(times, func(a, b int) bool { return times[a] < times[b] })
		row(w, n, len(times), times[0].Round(time.Millisecond), percentile(times, 0.5).Round(time.Millisecond),
			percentile(times, 0.9).Round(time.Millisecond), times[len(times)-1].Round(time.Millisecond))
	}
	fmt.Fprintln(w)
	return nil
}

func runFailovers(nodes, kills int) ([]time.Duration, error) {
	c, err := newLiveCluster(nodes, true) // fsync does not affect election time
	if err != nil {
		return nil, err
	}
	defer c.close()

	var times []time.Duration
	for k := 0; k < kills; k++ {
		old, err := c.waitLeader(15 * time.Second)
		if err != nil {
			return nil, err
		}
		c.stop(old)
		start := time.Now()
		if _, err := c.waitLeader(15 * time.Second); err != nil {
			return nil, err
		}
		times = append(times, time.Since(start))

		if err := c.start(old, nil); err != nil {
			return nil, err
		}
		// Let the restarted node learn the new leader so every kill starts from a full cluster.
		deadline := time.Now().Add(15 * time.Second)
		for c.nodes[old].Raft().Status().Leader == "" {
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("restarted %s never learned the leader", old)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	return times, nil
}
