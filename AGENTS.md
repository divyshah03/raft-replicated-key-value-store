# AGENTS.md

Guidance for AI coding agents working on LogKV.

## Project overview

LogKV is a replicated key-value store written in Go. It is a learning and portfolio project, so the code must stay simple and readable, and the owner needs to be able to explain every part of it in an interview.

- Storage engine: Bitcask-style (append-only log files plus an in-memory hash index).
- Replication: Raft consensus across a 3 to 5 node cluster.
- Optional later: an LSM-tree engine behind the same storage interface.

## Current stage

Update this section as the project moves forward.

- [x] Stage 1: single-node Bitcask engine (put, get, delete, rotation, crash recovery)
- [x] Stage 1b: compaction
- [ ] Stage 2: Raft (leader election, log replication, persistence). Steps from docs/raft-plan.md:
  - [x] Step 0: persisted state
  - [x] Step 1: types, config, in-memory log
  - [x] Step 2: transport interface, in-memory network, test harness
  - [x] Step 3: leader election
  - [x] Step 4: log replication and commit
  - [ ] Step 5: apply committed entries to the Storage interface (with request-ID dedup)
  - [ ] Step 6: restart recovery
  - [ ] Step 7: randomized fault injection and invariant checks
  - [ ] Step 8: HTTP+JSON network transport

- [ ] Stage 2b: client API with leader redirect and request IDs
- [ ] Stage 2c: failure tests, benchmarks, Docker Compose
- [ ] Stage 3 (optional): LSM-tree engine

Only work on the current stage. Do not build ahead.

## Repo layout

```
cmd/server/          main entry point
internal/storage/    storage engine and the Storage interface
internal/raft/       consensus module
internal/api/        gRPC or HTTP handlers
internal/cluster/    node config and wiring
test/                failure and partition tests
bench/               benchmark tools and results
```

## Architecture rules

- The storage engine sits behind a `Storage` interface (`Get`, `Put`, `Delete`, `Close`). Raft must never depend on a specific engine.
- Raft's log and the storage engine are separate things. Raft's log is the shared list of commands. The storage engine is the state machine those commands are applied to.
- Only the Raft leader accepts writes. Followers redirect clients to the leader.
- Client requests carry a request ID so a retried write is not applied twice.
- Raft state (current term, voted for, log) must be persisted before replying to any RPC that depends on it.

## Storage engine rules

- Data files are append-only. Never edit a record in place.
- Record format: checksum (CRC32), timestamp, key size, value size, key, value.
- Deletes write a tombstone record.
- On startup, rebuild the index by scanning the files. Discard a partial or corrupted record at the end of the newest file using the checksum.
- Compaction must never lose the newest version of any live key.

## Code style

- Standard library only unless a dependency is clearly needed. Ask before adding one. gRPC and a test helper library are acceptable later.
- Keep code simple and readable. Prefer clear names over clever tricks.
- Short comments for non-obvious logic only.
- Return errors, do not panic for normal failures.
- Run `gofmt` on everything.
- Keep functions small and focused.

## Commands

```
go build ./...
go test ./...
go test -race ./...
go vet ./...
```

Run `go test -race ./...` and `go vet ./...` before saying a task is done. Anything touching concurrency must pass with the race detector.

## Testing rules

- Every feature needs tests. Do not mark a stage done without them.
- Storage: put, get, delete, overwrite, reopen, file rotation, compaction, and a crash test that truncates or corrupts the last record and checks recovery.
- Raft: kill the leader during writes and verify no acknowledged write is lost. Add partition tests (isolate the leader, isolate a minority) and a full-cluster restart test.
- Prefer deterministic tests. If a test needs timing, use configurable timeouts, not fixed sleeps.

## Benchmarks

Keep results in `bench/` and summarize them in the README. Report:

- Single node: writes/sec and reads/sec (100B and 1KB values).
- Cluster: writes/sec and p50/p99 latency on 3 and 5 nodes.
- Failover: time to elect a new leader after killing the current one.
- Recovery: time to rebuild the index for N keys.
- Compaction: disk space before and after.

Never invent numbers. Only record results that were actually measured.

## Working style

- Make small, reviewable changes. One logical change per commit.
- Briefly explain design choices, since the owner is learning from the code.
- Do not implement features from a later stage.
- If a requirement is unclear, ask instead of guessing.
- Do not rewrite or delete working code without saying why.

## README

Keep README.md up to date. It must include an architecture diagram, one-command setup (`docker compose up`), a results table with real benchmark numbers, a "failure scenarios tested" section, and known limitations.