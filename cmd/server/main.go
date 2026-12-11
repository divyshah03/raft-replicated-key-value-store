// Command server runs one LogKV node.
//
//	server -id node1 -listen :8080 -data ./data/node1 \
//	       -peers node1=http://node1:8080,node2=http://node2:8080,node3=http://node3:8080
//
// Add -client-urls (same format as -peers) when clients reach the nodes at
// different addresses than the nodes use among themselves.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"logkv/internal/cluster"
	"logkv/internal/raft"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "logkv:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	id := fs.String("id", "", "this node's id; must be one of the ids in -peers")
	listen := fs.String("listen", ":8080", "address to listen on for clients and for other nodes")
	data := fs.String("data", "./data", "directory for this node's files")
	peers := fs.String("peers", "", "all nodes, including this one: id=url,id=url,... (url is how others reach the node)")
	clientURLs := fs.String("client-urls", "", "same format as -peers, but the URLs CLIENTS use (put in redirects). Default: same as -peers")
	noSync := fs.Bool("no-sync", false, "skip fsync of Raft state (for benchmarks only: acknowledged writes can be lost in a power failure)")
	electionMin := fs.Duration("election-timeout", 500*time.Millisecond, "minimum election timeout (the maximum is twice this)")
	heartbeat := fs.Duration("heartbeat", 0, "heartbeat interval (default: a fifth of the election timeout)")
	maxValue := fs.Int64("max-value-bytes", 1<<20, "largest value a client may store")
	if err := fs.Parse(args); err != nil {
		return err
	}

	peerMap, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	var clientMap map[raft.NodeID]string
	if *clientURLs != "" {
		if clientMap, err = parsePeers(*clientURLs); err != nil {
			return fmt.Errorf("-client-urls: %w", err)
		}
	}
	node, err := cluster.Start(cluster.Config{
		ID: raft.NodeID(*id), Peers: peerMap, ClientURLs: clientMap, DataDir: *data, ListenAddr: *listen, NoSync: *noSync,
		ElectionTimeoutMin: *electionMin, HeartbeatInterval: *heartbeat, MaxValueBytes: *maxValue,
		Logf: log.Printf,
	})
	if err != nil {
		return err
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	sig := <-stop
	log.Printf("received %v, shutting down", sig)
	return node.Stop()
}

// parsePeers parses "id=url,id=url".
func parsePeers(s string) (map[raft.NodeID]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, fmt.Errorf("-peers is required, e.g. -peers n1=http://localhost:8081,n2=http://localhost:8082,n3=http://localhost:8083")
	}
	out := map[raft.NodeID]string{}
	for _, part := range strings.Split(s, ",") {
		id, url, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || id == "" || url == "" {
			return nil, fmt.Errorf("bad peer %q: want id=url", part)
		}
		if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
			return nil, fmt.Errorf("bad peer %q: the url must start with http:// or https://", part)
		}
		if _, dup := out[raft.NodeID(id)]; dup {
			return nil, fmt.Errorf("peer id %q appears twice", id)
		}
		out[raft.NodeID(id)] = url
	}
	return out, nil
}
