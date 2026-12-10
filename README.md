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
- [x] **Stage 1b: compaction**: merge old data files and drop overwritten and
      deleted records (hint files for faster startup are not implemented)
- [ ] **Stage 2: Raft**: leader election, log replication, persistence, 3 to 5 nodes
- [ ] **Stage 2b: client API**: leader redirect and request IDs
- [ ] **Stage 2c: failure tests, benchmarks, Docker Compose**
- [ ] **Stage 3: LSM-tree engine** (optional): memtable, SSTables, behind the same
      `Storage` interface

## Known limitations

- `Compact` holds the write lock for its whole run, so reads and writes block
  while it runs. It is also called manually; nothing triggers it automatically.
- Startup scans every data file to rebuild the index (no hint files yet).
- All keys must fit in memory, since the index holds one entry per key.

## Development

```
go test ./...
go vet ./...
```
