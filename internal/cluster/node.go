package cluster

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"logkv/internal/api"
	"logkv/internal/raft"
	"logkv/internal/raft/nettransport"
	"logkv/internal/storage"
)

// Config describes one LogKV server process.
type Config struct {
	ID raft.NodeID

	// Peers maps every node id, this one included, to the base URL other nodes
	// and clients use to reach it, such as "http://node2:8080".
	Peers map[raft.NodeID]string

	// ClientURLs maps node ids to the URLs CLIENTS should use, which a follower
	// puts in its redirect to the leader. It defaults to Peers. They differ when
	// nodes reach each other by one name (a container network, say) but clients
	// reach them by another (a published port on localhost).
	ClientURLs map[raft.NodeID]string

	// DataDir holds this node's files: DataDir/raft (term, vote, log) and
	// DataDir/kv (the Bitcask store).
	DataDir string

	// Listener, if set, is used as is. Otherwise the node listens on ListenAddr.
	Listener   net.Listener
	ListenAddr string

	// NoSync skips fsync of Raft state. For benchmarks and tests only: without
	// fsync a power failure can lose acknowledged writes.
	NoSync bool

	// Raft timing. Zero values give defaults suited to a LAN.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration

	// MaxValueBytes and RequestTimeout are passed to the client API.
	MaxValueBytes  int64
	RequestTimeout time.Duration

	// WrapTransport, if set, wraps the outgoing Raft transport. Tests use it to
	// inject network faults. It is nil in production.
	WrapTransport func(raft.Transport) raft.Transport

	// Logf receives informational messages. Nil discards them.
	Logf func(format string, args ...any)
}

func (c *Config) withDefaults() {
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = 500 * time.Millisecond
	}
	if c.ElectionTimeoutMax == 0 {
		c.ElectionTimeoutMax = 2 * c.ElectionTimeoutMin
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = c.ElectionTimeoutMin / 5
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = c.ElectionTimeoutMin / 2
	}
	if c.ClientURLs == nil {
		c.ClientURLs = c.Peers
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

func (c *Config) validate() error {
	if c.ID == "" {
		return errors.New("cluster: node id is required")
	}
	if _, ok := c.Peers[c.ID]; !ok {
		return fmt.Errorf("cluster: peers must include this node (%q)", c.ID)
	}
	if c.DataDir == "" {
		return errors.New("cluster: data directory is required")
	}
	if c.Listener == nil && c.ListenAddr == "" {
		return errors.New("cluster: a listener or listen address is required")
	}
	return nil
}

// Node is a running LogKV server: Raft, the storage engine, and the HTTP server
// that carries both client requests and Raft's peer-to-peer RPCs.
type Node struct {
	cfg    Config
	raft   *raft.Node
	store  *storage.Bitcask
	client *nettransport.Client
	srv    *http.Server
	ln     net.Listener
	served chan struct{}
}

// Start opens the node's files, recovers its state, and begins serving.
func Start(cfg Config) (*Node, error) {
	cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	persister, err := raft.OpenFilePersister(filepath.Join(cfg.DataDir, "raft"), raft.FileOptions{NoSync: cfg.NoSync})
	if err != nil {
		return nil, fmt.Errorf("open raft state: %w", err)
	}
	store, err := storage.Open(filepath.Join(cfg.DataDir, "kv"), storage.Options{})
	if err != nil {
		_ = persister.Close()
		return nil, fmt.Errorf("open store: %w", err)
	}

	var ids []raft.NodeID
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	sortIDs(ids) // every node must list peers in a way that does not matter, but keep it stable

	client := nettransport.NewClient(cfg.Peers)
	var transport raft.Transport = client
	if cfg.WrapTransport != nil {
		transport = cfg.WrapTransport(transport)
	}

	node, err := raft.NewNode(raft.Config{
		ID: cfg.ID, Peers: ids, Persister: persister, Transport: transport,
		StateMachine:       NewFSM(store),
		ElectionTimeoutMin: cfg.ElectionTimeoutMin, ElectionTimeoutMax: cfg.ElectionTimeoutMax,
		HeartbeatInterval: cfg.HeartbeatInterval, RPCTimeout: cfg.RPCTimeout,
		Seed: seedFor(cfg.ID),
		OnRoleChange: func(id raft.NodeID, term uint64, role raft.Role) {
			cfg.Logf("%s is now a %s in term %d", id, role, term)
		},
	})
	if err != nil {
		_ = persister.Close()
		_ = store.Close()
		return nil, err
	}

	ln := cfg.Listener
	if ln == nil {
		if ln, err = net.Listen("tcp", cfg.ListenAddr); err != nil {
			_ = persister.Close()
			_ = store.Close()
			return nil, err
		}
	}

	raftHandler := nettransport.Handler(node, 0)
	apiHandler := api.NewHandler(api.Config{
		Backend: &service{node: node}, PeerURLs: cfg.ClientURLs,
		MaxValueBytes: cfg.MaxValueBytes, RequestTimeout: cfg.RequestTimeout,
	})
	// The Raft RPCs and the client API share one port. There is no authentication,
	// so a deployment must keep the port on a trusted network.
	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/raft/") {
			raftHandler.ServeHTTP(w, r)
			return
		}
		apiHandler.ServeHTTP(w, r)
	})

	n := &Node{
		cfg: cfg, raft: node, store: store, client: client, ln: ln, served: make(chan struct{}),
		srv: &http.Server{Handler: root, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second},
	}
	go func() {
		defer close(n.served)
		if err := n.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("logkv: http server stopped: %v", err)
		}
	}()
	node.Start()
	cfg.Logf("node %s listening on %s, data in %s", cfg.ID, ln.Addr(), cfg.DataDir)
	return n, nil
}

// Stop shuts the node down: stops serving, stops Raft, and closes the files.
func (n *Node) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownErr := n.srv.Shutdown(ctx)
	if shutdownErr != nil {
		_ = n.srv.Close() // connections that would not drain
	}
	<-n.served
	raftErr := n.raft.Stop() // also closes the Raft persister
	storeErr := n.store.Close()
	n.client.Close()
	return errors.Join(raftErr, storeErr)
}

// Addr is the address the node is listening on.
func (n *Node) Addr() string { return n.ln.Addr().String() }

// Raft exposes the underlying Raft node, for status checks in tests.
func (n *Node) Raft() *raft.Node { return n.raft }

// Store exposes the storage engine, for inspection in tests.
func (n *Node) Store() storage.Storage { return n.store }

func seedFor(id raft.NodeID) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	// Mix in the clock and pid so restarts and sibling processes do not share a sequence.
	return int64(h.Sum64()) ^ time.Now().UnixNano() ^ int64(os.Getpid())<<32
}

func sortIDs(ids []raft.NodeID) {
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j] < ids[j-1]; j-- {
			ids[j], ids[j-1] = ids[j-1], ids[j]
		}
	}
}
