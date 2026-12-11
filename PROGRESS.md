# Progress log

Resume point for an interrupted session. Newest entries at the bottom. Work happens on
branch `stage2`. Rules are in `AGENTS.md`; the design is in `docs/raft-plan.md`.

- Stage 1 (Bitcask engine) and Stage 1b (compaction): done, on `main`.
- Raft Step 0 (persisted state): done. Next: Step 1 (types, config, in-memory log).
- Raft Step 1 (types, config, in-memory log): done. Next: Step 2 (transport, in-memory network, harness).
- Raft Step 2 (transport, in-memory network, harness): done. Next: Step 3 (leader election).
- Raft Step 3 (leader election): done. Node, election timer, RequestVote, heartbeats (minimal AppendEntries), no-op on election, cluster test harness with election-safety invariant. Tests pass with -race -count=10. Design notes: handlers return (reply, error) so a stopped or failed node refuses RPCs; a persistence failure takes the node out of service (safe, looks like a crash). Next: Step 4 (log replication and commit).
