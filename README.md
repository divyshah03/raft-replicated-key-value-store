# LogKV

A replicated key-value store written in Go, built in stages to learn how real
storage systems work. Standard library only, no third-party dependencies.

- **Storage engine:** Bitcask-style. Append-only log files plus an in-memory hash index.
- **Replication:** Raft consensus across a 3 to 5 node cluster (leader election, log
  replication, persistence, restart recovery), implemented from the paper.
- **Client API:** HTTP. Followers redirect to the leader. Every write carries a request ID,
  so a retried write is never applied twice.

## Quick start

```
docker compose up
```

This builds the image and starts a 3-node cluster. The nodes are on ports 8081, 8082 and
8083. Use `curl -L` so redirects to the leader are followed; writes need a client ID and a
request ID (a number that goes up by one for each new request from that client):

```
curl -L -X PUT -H 'X-Client-ID: me' -H 'X-Request-ID: 1' --data-binary 'hello' localhost:8081/kv/greeting
curl -L -H 'X-Client-ID: me' -H 'X-Request-ID: 2' localhost:8082/kv/greeting      # hello
curl -L -X DELETE -H 'X-Client-ID: me' -H 'X-Request-ID: 3' localhost:8083/kv/greeting
curl localhost:8081/status                                                          # role, term, leader
```

Without Docker, run three local processes:

```
go build -o logkv ./cmd/server
P=n1=http://127.0.0.1:8081,n2=http://127.0.0.1:8082,n3=http://127.0.0.1:8083
for i in 1 2 3; do ./logkv -id n$i -listen 127.0.0.1:808$i -data ./data/n$i -peers $P & done
```

From Go, use the client in `internal/api`: it follows redirects, remembers the leader, skips
dead nodes, and retries with the same request ID.

## Architecture

```
                     clients (curl, api.Client)
                               │  HTTP: PUT/GET/DELETE /kv/{key}
                               ▼
   ┌──────────────────────── node (one process) ────────────────────────┐
   │  HTTP server  ── /kv/*  ──► api handler ──► Raft.Submit(command)    │
   │       │                      (follower: 307 redirect to leader)     │
   │       └──── /raft/* ──► Raft RPC handler                            │
   │                                                                     │
   │  Raft node ── persists term, vote, log ──► FilePersister (fsync)    │
   │      │  replicates the log to peers over HTTP+JSON                  │
   │      ▼  committed entries, in order                                 │
   │  FSM (state machine): request-ID dedup table + Storage interface    │
   │      ▼                                                              │
   │  Bitcask (append-only files + in-memory index)                      │
   └─────────────────────────────────────────────────────────────────────┘
        ▲ AppendEntries / RequestVote ▲              (same on each node)
        └───────── node 2 ────────────┴───────── node 3
```

- Raft's log (the shared list of commands) and the storage engine (the state machine those
  commands are applied to) are separate. Raft never depends on a specific engine: it hands
  committed commands to a `StateMachine` interface, and `internal/cluster` adapts that to
  the `Storage` interface.
- Only the leader accepts requests. Reads also go through the log, which makes them
  linearizable at the cost of a log entry per read.
- A request ID is decided at apply time, inside the state machine, so every replica makes
  the same decision. The dedup table is rebuilt by replaying the log on restart.
- Raft state (term, vote, log) is fsynced before replying to any RPC that depends on it.

Read these first: `docs/raft-plan.md` (the design and the reasons for each choice),
`internal/raft/replication.go` and `election.go` (the protocol), `internal/cluster/fsm.go`
(dedup), `internal/storage/bitcask.go` (the engine).

## Layout

```
cmd/server/        the server binary (flags: -id -listen -data -peers -client-urls -no-sync)
internal/storage/  Storage interface and the Bitcask engine (with compaction)
internal/raft/     Raft consensus, persistence, in-memory test network
internal/raft/nettransport/  Raft RPCs over HTTP+JSON
internal/api/      client-facing HTTP handler and the Go client
internal/cluster/  wiring: Raft + FSM + Bitcask + HTTP server, request-ID dedup
test/              failure tests on real nodes (kills, partitions, restarts)
bench/             benchmark tool and recorded results
docs/raft-plan.md  the approved Stage 2 design
```

## Benchmark results

Measured by `go run ./bench` on one machine (Apple M3 Pro, 11 cores, 18 GiB RAM, macOS, local SSD).
The full output is in [`bench/results/results.md`](bench/results/results.md). Every number below
was measured by that run; nothing is estimated. A single run was recorded, so treat small
differences as noise.

Things to know when reading the cluster numbers:

- **fsync on is the default and is the honest durability number.** Go's `File.Sync` on macOS asks
  the drive for a full flush, which takes about 2 to 3 ms. Raft state is synced once per
  write and there is no group commit, so throughput is roughly one write per sync (about 330 writes/sec).
  The single-node storage rows with fsync show the same ceiling.
- **fsync off** shows what the code itself costs (HTTP, JSON, Raft, Bitcask). It is not safe against power loss.
- All nodes share one machine and one process, and talk over localhost, so a real network
  would add latency, and nodes sharing CPU and disk makes 5 nodes look slower than they would on 5 machines.
- Failover time is dominated by the election timeout (500 to 1000 ms by default), so it can be
  lowered with `-election-timeout`, at the risk of spurious elections on a slow network.

- Run: 2026-12-10 19:10 EST
- Go: go1.27.5, darwin/arm64, 11 CPUs

### Single node storage engine (Bitcask, no Raft, no network)

One goroutine. Writes are Puts of distinct keys; reads are Gets of random existing keys. "fsync" means every Put is synced to disk before it returns.

| Value size | fsync | Operations | Writes/sec | Reads/sec |
|---|---|---|---|---|
| 100 B | false | 200000 | 481583 | 1321724 |
| 100 B | true | 2000 | 339 | 388236 |
| 1024 B | false | 200000 | 324193 | 781369 |
| 1024 B | true | 2000 | 452 | 313498 |

### Recovery: time to rebuild the index on open

Keys have 100-byte values and are all distinct. Open scans every data file and rebuilds the hash index.

| Keys | Data on disk | Files | Open time |
|---|---|---|---|
| 10000 | 1.3 MiB | 1 | 2ms |
| 100000 | 12.8 MiB | 1 | 30ms |
| 1000000 | 127.8 MiB | 2 | 265ms |

### Compaction: disk space before and after

50000 keys with 1 KiB values, each written 5 times (so 4/5 of the data is dead), then 20% of the keys deleted. Data files rotate at 8 MiB.

| Before | After | Saved | Compaction time |
|---|---|---|---|
| 252.6 MiB | 40.4 MiB | 84% | 201ms |

### Cluster write throughput and latency

32 concurrent clients (one `api.Client` each) PUT distinct keys with 100-byte values through the HTTP API for 8s per run, after a 1 s warm-up. Latency is the time for one PUT to be acknowledged (committed on a majority and applied on the leader). All nodes run in this one process and talk over localhost, so there is no real network latency. "fsync on" is the server default: every Raft state change is synced to disk before replying.

| Nodes | fsync | Writes/sec | p50 | p99 | Writes measured | Failed |
|---|---|---|---|---|---|---|
| 3 | on | 331 | 97.66ms | 126.08ms | 2650 | 0 |
| 3 | off | 64460 | 480µs | 990µs | 515678 | 0 |
| 5 | on | 325 | 98.93ms | 125.31ms | 2602 | 0 |
| 5 | off | 52806 | 580µs | 1.18ms | 422447 | 0 |

### Failover: time to a new ready leader after killing the leader

Default server timing: election timeout random in 500-1000 ms, heartbeat 100 ms. The timer starts when the leader's process-equivalent has stopped (its node, HTTP server and files closed) and ends when a different node reports it is leader and has applied its own no-op entry. 10 kills per cluster size; the killed node is restarted and must rejoin before the next kill.

| Nodes | Kills | Min | Median | p90 | Max |
|---|---|---|---|---|---|
| 3 | 10 | 547ms | 599ms | 825ms | 893ms |
| 5 | 10 | 552ms | 636ms | 698ms | 747ms |


## Failure scenarios tested

All of these run on every `go test ./...` and pass with the race detector.

Raft, on an in-process network with fault injection (`internal/raft`):

- Leader crash and re-election in a higher term; a stable cluster does not re-elect.
- Minority leader cannot commit; majority keeps committing; a healed old leader steps down.
- Divergent logs from the Raft paper's Figure 7 are repaired; an entry from an old term is
  never committed by counting replicas (Figure 8).
- Delayed, duplicated and dropped messages.
- Full-cluster restart, follower and leader restarts, majority-only and minority-only
  restarts: the term never goes backwards and no committed entry is lost.
- A torn write at the end of the Raft log or the storage file is detected by its checksum
  and discarded.
- A seeded chaos test (random crashes, restarts, partitions, delay, drops, duplicates, a
  concurrent writer) with a continuous invariant checker: election safety, log matching,
  leader completeness, state machine safety, and every acknowledged write present exactly once.

Whole cluster, real nodes over HTTP with real files (`test/`, `internal/cluster`):

- Leader killed while a client is writing: no acknowledged write is lost, and the old leader
  catches up when it returns. Repeated three times in a row.
- Isolated leader: it cannot acknowledge a write, and the write it accepted but could not
  commit is gone from every node after the partition heals.
- A 5-node cluster split 2 vs 3: the minority side cannot write, the majority can.
- A follower cut off for 25 writes catches up after healing.
- Full-cluster restart after a leader crash keeps every acknowledged write.
- A retried request with the same client and request ID, sent to a new leader, is applied once.
- No quorum means no answer (not a wrong answer) for reads and writes.

Storage (`internal/storage`): put, get, delete, overwrite, reopen, file rotation, compaction
(never loses the newest version of a live key), and crash tests that truncate or corrupt the
last record.

## Known limitations

- **Fixed membership.** The node list is set at startup. There are no membership changes.
- **No log compaction or snapshots in Raft.** The Raft log grows forever. Restart replays the
  whole committed log into the store, which re-appends every committed write to the Bitcask
  files, so the store's files also grow with each restart until `Compact` is run.
- **Every read is a log entry.** Reads are linearizable but cost as much as a write.
  (ReadIndex or leader leases would fix this.)
- **No session expiry.** The dedup table keeps one entry per client ID forever. A client ID
  should be stable for the life of one client; a client may have one request in flight.
- **Writes are fsynced one at a time.** There is no group commit, so with fsync on, write
  throughput is bounded by how fast the disk can sync (see the results table).
- **No authentication or encryption.** Raft RPCs and client requests share one port. Keep
  it on a trusted network.
- **Bitcask limits.** `Compact` holds the write lock for its whole run and is only run by
  hand. Startup scans every data file (no hint files). All keys must fit in memory.
- **Values up to 1 MiB** through the API (configurable with `-max-value-bytes`).
- **Benchmarks run on one machine** with all nodes in one process over localhost, so they say
  nothing about real network latency.

## Development

```
go build ./...
go test -race ./...
go vet ./...
go run ./bench            # full benchmark run (takes a few minutes)
go run ./bench -quick     # fast sanity check, sizes reduced
LOGKV_CHAOS_SEEDS=50 LOGKV_CHAOS_SECONDS=10 go test -race -run TestChaos ./internal/raft/   # long chaos soak
```

## Roadmap

- [x] Stage 1: single-node Bitcask engine
- [x] Stage 1b: compaction
- [x] Stage 2: Raft (election, replication, persistence, restart recovery, fault injection, HTTP transport)
- [x] Stage 2b: client API with leader redirect and request IDs
- [x] Stage 2c: failure tests, benchmarks, Docker Compose
- [ ] Stage 3 (optional): LSM-tree engine behind the same `Storage` interface
