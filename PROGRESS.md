# Progress log

Resume point for an interrupted session. Newest entries at the bottom. Work happens on
branch `stage2`. Rules are in `AGENTS.md`; the design is in `docs/raft-plan.md`.

- Stage 1 (Bitcask engine) and Stage 1b (compaction): done, on `main`.
- Raft Step 0 (persisted state): done. Next: Step 1 (types, config, in-memory log).
- Raft Step 1 (types, config, in-memory log): done. Next: Step 2 (transport, in-memory network, harness).
- Raft Step 2 (transport, in-memory network, harness): done. Next: Step 3 (leader election).
