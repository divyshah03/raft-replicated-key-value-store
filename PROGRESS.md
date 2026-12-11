# Progress log

Resume point for an interrupted session. Newest entries at the bottom. Work happens on
branch `stage2`. Rules are in `AGENTS.md`; the design is in `docs/raft-plan.md`.

- Stage 1 (Bitcask engine) and Stage 1b (compaction): done, on `main`.
- Raft Step 0 (persisted state): done. Next: Step 1 (types, config, in-memory log).
- Raft Step 1 (types, config, in-memory log): done. Next: Step 2 (transport, in-memory network, harness).
- Raft Step 2 (transport, in-memory network, harness): done. Next: Step 3 (leader election).
- Raft Step 3 (leader election): done. Node, election timer, RequestVote, heartbeats (minimal AppendEntries), no-op on election, cluster test harness with election-safety invariant. Tests pass with -race -count=10. Design notes: handlers return (reply, error) so a stopped or failed node refuses RPCs; a persistence failure takes the node out of service (safe, looks like a crash). Next: Step 4 (log replication and commit).
- Raft Step 4 (log replication and commit): done. Propose, per-peer replicators with a one-step backoff hint, majority commit restricted to current-term entries, follower handler with conflict-only truncation, commit index capped at the last entry in the message, defensive refusal to overwrite committed entries. Tests include Figure 7 divergent logs, the Figure 8 rule, minority leader, crash-after-commit, delayed/duplicate RPCs. Mutation-checked three rules. Passes -race -count=10. Next: Step 5 (applier, StateMachine, cluster FSM with dedup).
- Raft Step 5 (apply to Storage, with request-ID dedup): done. raft: StateMachine interface, applier goroutine, Submit with waiters (ErrLeadershipLost when outcome unknown), apply error takes node out of service, no-ops skipped by Raft itself (not the adapter; plan said adapter). cluster: Command codec with clientID+seq, FSM owns the dedup table, replay rebuilds it. Integration harness runs real Raft + FilePersister + Bitcask over MemNetwork. Passes -race -count=10. Next: Step 6 (restart recovery tests incl. full-cluster restart).
