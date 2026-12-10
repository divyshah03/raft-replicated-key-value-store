# LogKV

A replicated key-value store written in Go, built in stages to learn how real
storage systems work. Standard library only for the storage engine.

## Design

- **Storage engine**: a Bitcask-style log-structured store. All writes are
  appended to a data file, and an in-memory hash map points each key at the
  location of its latest value. Reads cost one hash lookup and one disk read.
- **Replication** (planned): Raft consensus across 3 to 5 nodes.
- **Pluggable engines** (planned): the engine sits behind a small `Storage`
  interface, so a Raft layer can use Bitcask or an LSM tree interchangeably.

## Layout

```
cmd/server/        server binary (later stages)
internal/storage/  Storage interface and the Bitcask engine
internal/raft/     Raft consensus (later stage)
internal/api/      client-facing API (later stage)
internal/cluster/  node config and wiring (later stage)
test/              integration tests
bench/             benchmarks
```

## Roadmap

- [x] **Stage 1: single-node Bitcask engine**: append-only log, in-memory index,
      file rotation, crash recovery using checksums
- [ ] **Stage 2: compaction**: merge old data files, drop overwritten and deleted
      records, write hint files for faster startup
- [ ] **Stage 3: network API**: expose Get/Put/Delete over HTTP or gRPC
- [ ] **Stage 4: Raft**: leader election, log replication, 3 to 5 nodes
- [ ] **Stage 5: LSM-tree engine** (optional): memtable, SSTables, behind the same
      `Storage` interface
- [ ] **Stage 6: benchmarks**: compare engines and measure replication overhead

## Development

```
go test ./...
go vet ./...
```
