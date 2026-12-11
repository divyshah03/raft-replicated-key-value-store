# Stage 2 plan: Raft consensus for LogKV

Status: **approved.** Open questions are resolved (see section 8). Build in the order of section 4.

Goal: replicate LogKV across 3 to 5 nodes with Raft, so that a write the cluster
has acknowledged is never lost when a minority of nodes crash or are partitioned.
The single-node Bitcask engine (Stage 1 and 1b) becomes the replicated state machine.

This plan follows the rules in `AGENTS.md`: Raft never depends on a specific
engine, Raft state is persisted before replying to any RPC that depends on it,
tests are deterministic (configurable timeouts, no fixed sleeps), standard library
only unless we agree otherwise.

## Design decisions in one place

| Decision | Choice | Why |
|---|---|---|
| Raft log storage | A small dedicated log file plus a metadata file. **Not** Bitcask. | Raft must truncate a suffix of its log when a follower's entries conflict with the leader's. Bitcask is a hash index with no ordered scan or range truncate. Keeping them separate also matches the AGENTS.md rule that the log and the state machine are different things. |
| Concurrency model | One mutex guarding node state, a ticker goroutine for timers, one replication goroutine per peer, one applier goroutine | Easiest model to reason about and explain. Rule: never hold the mutex while sending an RPC. |
| Log indexing | 1-based, with a sentinel entry at index 0 (term 0) | Matches the paper, so `prevLogIndex = 0` needs no special case. |
| Raft to state machine | Raft hands committed commands (opaque `[]byte`) to a `StateMachine` interface. An adapter in `internal/cluster` decodes them and calls `storage.Storage`. | Raft stays independent of both the engine and the key-value command format. |
| Cluster membership | Fixed at startup (static peer list) | Membership changes are out of scope (see section 7). |
| Time | Real timers with configurable, short timeouts and a seeded RNG per node. Tests wait with an `eventually(condition, timeout)` helper. | Simple. A fake clock would be more deterministic but costs a lot of machinery. |
| Real transport | HTTP with JSON, standard library only | Nothing to install, easy to explain and debug. gRPC can be added later behind the same interface. |
| Restart and the store | Replay the whole committed log into the store on every restart | The store cannot update an applied index atomically with its data, so we trust no applied index. Commands are idempotent. |
| Reads | Go through the log (decided now, built in Stage 2b) | Simple and linearizable; a read is ordered with writes. Slower than ReadIndex, which is out of scope. |
| Fsync | On by default; `NoSync` option to turn it off for tests and benchmarks only | Durability is the point of the persisted state. |
| Request-ID dedup | The dedup table is part of the **state machine** and is rebuilt by log replay (see section 2) | Every replica must make the same dedup decision, so it cannot live in the proposer or in memory outside the apply path. |

## 1. Package layout

```
internal/raft/
  types.go         NodeID, Entry, Role, RPC argument/reply structs
  config.go        Config: node id, peer ids, timeouts, persister, transport, state machine
  log.go           In-memory log: 1-based indexing, term lookup, append, truncate-from, slice
  persist.go       Persister interface, HardState, persistence errors
  persist_file.go  File-backed Persister (metadata file + log file)
  persist_mem.go   In-memory Persister, survives a simulated node crash (for fast tests)
  transport.go     Transport interface (outgoing calls) and RPCHandler interface (incoming calls)
  memtransport.go  In-process network with fault injection (drop, partition, delay)
  node.go          Node struct, Start/Stop, role transitions, term handling, public API
  election.go      Election timer, becoming a candidate, RequestVote sender and handler
  replication.go   AppendEntries sender (per-peer loop) and handler, commit index advance
  apply.go         Applier goroutine: feeds committed entries to the StateMachine in order
  *_test.go        Unit tests per file, plus cluster_test.go (test harness and scenario tests)

internal/cluster/
  fsm.go           Adapter: decodes Put/Delete commands and applies them to storage.Storage
  command.go       Command encoding (client id, request seq, op, key, value) shared by the proposer and the adapter
```

A later real transport (HTTP or gRPC) goes in its own subpackage,
`internal/raft/nettransport/`, so any third-party dependency stays out of the core
package.

Public surface of `internal/raft` (kept small on purpose):
- `NewNode(Config)`, `Start()`, `Stop()`
- `Propose(cmd []byte) (index, term uint64, err error)`: leader only; otherwise returns a
  `NotLeader` error carrying the leader hint if known
- `Status()`: id, role, term, leader id, commit index, last applied (used by tests and later the API)

## 2. Node state and where each piece lives

Names follow Figure 2 of the Raft paper.

### Persistent (survives a crash, written to disk before replying to any RPC)

| State | Stored in | Notes |
|---|---|---|
| `currentTerm` | `<dir>/raft/meta` | Written together with `votedFor` in one atomic file replace (write temp file, fsync, rename, fsync directory). |
| `votedFor` | `<dir>/raft/meta` | Same file as the term, so the pair can never disagree after a crash. |
| `log[]` | `<dir>/raft/log` | Append-only file of records: CRC32, index, term, command size, command. A torn record at the tail is discarded on startup using the CRC (same idea as Bitcask recovery). A conflicting suffix is removed by truncating the file at that entry's offset, then fsyncing. The log file is the Raft log, not a Bitcask data file, so truncating it does not break the "data files are append-only" rule for the storage engine. |

The full log is also held in memory (a slice) for fast access. The file is the
source of truth after a restart. Per-entry file offsets are kept in memory so
truncation knows where to cut.

### Volatile on all nodes (memory only, rebuilt after restart)

| State | Notes |
|---|---|
| `commitIndex` | Starts at 0 after any restart. A follower re-learns it from the `leaderCommit` field of the leader's AppendEntries. A leader re-learns it only when an entry **of its own term** commits, which is why it appends a no-op on election. See "Full-cluster restart" below. |
| `lastApplied` | Starts at 0 after a restart. The applier replays committed entries from the start. Safe because `Put` and `Delete` are idempotent (see "Restart and the state machine" below). |
| `role`, `leaderID` | Follower, candidate, or leader; best guess of who the leader is (for redirects later). |

### Volatile on leaders only (reinitialized after each election)

| State | Notes |
|---|---|
| `nextIndex[peer]` | Initialized to leader's last log index + 1. Decremented when a follower rejects an AppendEntries. |
| `matchIndex[peer]` | Initialized to 0. Highest index known to be replicated on that peer. The leader counts itself as always matching its own last index. |

### Restart and the state machine

The Bitcask store is durable, but we cannot update "last applied index" in it
atomically with the data. So after a restart we do not trust any applied index: the
applier starts at 0 and re-applies every committed entry in order. Re-applying
`Put k=v` and `Delete k` in log order always converges to the same final state
because each command is idempotent. The cost: briefly after a restart, an old value
may be visible in the store until replay reaches the end. That is acceptable because
reads will be served only by a leader whose applier has caught up (Stage 2b).

### Full-cluster restart, step by step

This is the case where there is no leader to tell anyone the commit index, so it
deserves a walkthrough. Suppose all three nodes are stopped and then started again.

1. **Every node starts knowing only what is on disk:** term, vote and log. `commitIndex = 0`
   and `lastApplied = 0` on every node, even if the log holds thousands of committed
   entries. Nobody can tell committed entries from uncommitted ones yet. Nothing is applied
   and no client request is answered.
2. **An election happens.** The "up-to-date" vote rule guarantees the winner has every entry that
   was ever acknowledged: an acknowledged entry was on a majority, a winner needs votes from a
   majority, and any two majorities overlap. Entries that were on a minority only (never
   acknowledged) may be kept or discarded; both are safe.
3. **The new leader appends a no-op entry** (index `L+1`, its new term) and starts replicating. Its
   own `commitIndex` is still 0, and it must not advance it by counting replicas of old-term entries
   (Figure 8).
4. **When a majority has the no-op, `commitIndex` jumps to `L+1`.** This commits the whole old log
   indirectly, because committing an entry commits everything before it.
5. **Followers learn the commit index** from `leaderCommit` on the next AppendEntries (the next
   heartbeat at the latest), and set `commitIndex = min(leaderCommit, index of last new entry)`.
6. **Every node's applier replays from index 1 up to `commitIndex`**, re-applying commands to
   its store and rebuilding the dedup table (next subsection). Only then does a node's state
   machine reflect the cluster.
7. **The leader is "ready" once its `lastApplied >= ` the index of its own no-op.** Stage 2b serves
   reads and returns request results only after that point. `Status()` exposes this so tests can
   wait for it. Until then `Propose` may accept entries, but they are not acknowledged before they commit.

If fewer than a majority of nodes come back, no leader is elected and the cluster is unavailable. That is
correct behavior: nothing is lost, and the cluster resumes when enough nodes return.

### Request-ID deduplication and replay

A client that does not hear back retries, possibly against a new leader, so the same command can
end up in the log twice. `AGENTS.md` requires that a retried write is not applied twice. The design
(from the Raft thesis, section 6.3):

- **The request ID is part of the command, so it is part of the log.** Every command carries
  `clientID` and a per-client increasing `seq`. The format reserves these fields from Step 5 so the
  log format does not change in Stage 2b.
- **The dedup table lives in the state machine adapter** (`internal/cluster/fsm.go`), not in the
  proposer. It maps `clientID` to the highest `seq` applied for that client and that request's result.
  When the adapter sees `seq <= lastSeq[clientID]` it skips the command and returns the saved result.
  Because every replica applies the same commands in the same order, every replica makes the same
  skip decision.
- **It is rebuilt by replay.** The table is a pure function of the applied log prefix. After a restart
  the table starts empty and the applier replays from index 1, so the table is rebuilt exactly as it was.
  A duplicate that was skipped before the crash is skipped again, because the original is replayed first.
- **Replay is still correct with a store that already has the final state.** Example: log has
  `R1: Put x=1`, `R2: Put x=2`, and a retried `R1` again. The store already holds `x=2`. Replay applies R1 (x=1),
  R2 (x=2), skips the duplicate R1: final `x=2`. Without dedup the duplicate would wrongly set `x=1`.
- **Table size:** one entry per client, keeping only the latest request. This assumes a client has one
  request in flight at a time. Entries for clients that disappear are never freed in Stage 2; that is
  a documented limitation.
- **Reads** also go through the log. During replay the adapter does not execute reads against the store
  (there is nobody to answer), it only advances the table.
- **Later, if snapshots are added**, the dedup table must be included in the snapshot, since replay would no
  longer start from index 1.

## 3. How nodes talk to each other

Two Raft RPCs, matching the paper: `RequestVote` and `AppendEntries` (heartbeats are
AppendEntries with no entries).

```go
// Sketch only, to show the shape. Not final.
type Transport interface {
    RequestVote(ctx context.Context, to NodeID, args RequestVoteArgs) (RequestVoteReply, error)
    AppendEntries(ctx context.Context, to NodeID, args AppendEntriesArgs) (AppendEntriesReply, error)
}

type RPCHandler interface { // implemented by Node; called by the transport on the receiving side
    HandleRequestVote(args RequestVoteArgs) RequestVoteReply
    HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply
}
```

A network error (peer down, partitioned, timed out) is a returned `error`. Raft
treats it like a lost message and relies on retries and timeouts.

### In-process transport (built first)

`memtransport.go` keeps a registry of nodes and calls `Handle*` on the target
directly, running the call on its own goroutine so the sender can time out. The test
controls the network:

- `Disconnect(id)` / `Connect(id)`: crash-like isolation of one node (both directions)
- `Partition(groupA, groupB)` / `Heal()`: split the cluster into groups that cannot talk
- `Block(from, to)`: one-way link failure (a real failure mode that two-way partitions miss)
- `SetDelay(...)` and `SetDropRate(...)` with a seeded RNG: reordered, delayed, duplicated, or lost messages

Why start here: tests run in milliseconds, failures are reproducible from a seed, and
there are no ports or flakiness from the OS.

### Real transport (built last, behind the same interface)

HTTP with JSON, using only the standard library (decided). One POST endpoint per RPC.
gRPC is allowed by `AGENTS.md` but needs `protoc`, generated code and a new dependency,
so it stays a possible later addition behind the same `Transport` interface.

## 4. Build order

Each step is a small change that can be built, tested and committed on its own.
**Definition of done for every step:** the new tests pass, `go test -race ./...` and
`go vet ./...` pass, and README/AGENTS.md are updated if anything user-visible changed.

### Step 0: persisted state
Files: `types.go` (only `NodeID` and `Entry` for now), `persist.go`, `persist_mem.go`, `persist_file.go`.
Responsibility: save/load term and vote atomically; append entries; truncate a suffix;
load everything on startup, discarding a torn tail. The in-memory persister implements
the same interface so most later tests run fast but can still "restart" a node. This comes
first because everything else in Raft depends on it, and the rule "persist before replying" can only
be tested once it exists.

### Step 1: types and the in-memory log
Files: the rest of `types.go` (roles and RPC structs), `config.go`, `log.go`.
Responsibility: a log with `lastIndex`, `lastTerm`, `termAt(i)`, `entriesFrom(i)`, `append`,
`truncateFrom(i)`, built on top of the entries the persister loads.

### Step 2: transport interface, in-memory network, and a test harness
Files: `transport.go`, `memtransport.go`, and `cluster_test.go` (harness: start N nodes,
crash and restart a node, `waitForLeader`, `eventually`, an invariant checker).
At this point nodes are inert; the step proves the network and harness work.

### Step 3: leader election
Files: `node.go`, `election.go`, plus a minimal `HandleAppendEntries` that only
handles term checks and resets the election timer (heartbeats).
Includes the "up-to-date" vote check (it needs the log, which is empty but typed).
A new leader also appends a **no-op entry** in its term; this is needed in step 4 so it
can commit entries from earlier terms (see section 6, item 8).

### Step 4: log replication and commit
Files: `replication.go`, completes `HandleAppendEntries`.
Responsibility: consistency check on `prevLogIndex/prevLogTerm`, conflict truncation,
per-peer `nextIndex` backoff (simple decrement first; the faster conflict-term
optimization is optional later), advancing `commitIndex` on a majority, followers
setting `commitIndex = min(leaderCommit, index of last new entry)`, and `Propose`.

### Step 5: apply committed entries to the Storage interface
Files: `internal/raft/apply.go`, `internal/cluster/fsm.go`, `internal/cluster/command.go`.
Responsibility: an applier goroutine advances `lastApplied` up to `commitIndex`, calling
`StateMachine.Apply` outside the lock. The adapter decodes Put/Delete commands and calls
`storage.Storage`. The command format carries `clientID` and `seq` from the start, and the
adapter owns the dedup table described in section 2 (the HTTP API that fills these in is Stage 2b,
but the replay behavior is built and tested here).

### Step 6: restart recovery
Responsibility: wire the file-backed persister into `NewNode`; on start load term, vote and
log; reset volatile state (`commitIndex = lastApplied = 0`); rejoin the cluster; expose
"leader ready" in `Status()`. Includes the torn-log-tail case and the full-cluster restart
walkthrough from section 2.

### Step 7: randomized fault-injection test and invariant checks
A seeded chaos test (random crashes, partitions, heals, proposals) that checks the
Raft safety properties after every run. This is where the bugs that scenario tests miss
usually show up.

### Step 8: real network transport
`internal/raft/nettransport/`, same `Transport` interface, a smoke test with three nodes
on localhost ports, and a re-run of a couple of the earlier scenario tests over it.

## 5. Tests for each step

Timing rule: tests never `time.Sleep` to wait for something to happen. They use
`eventually(cond, timeout)`, which polls and fails with a clear message. Election and
heartbeat timeouts are config values (tests use roughly 50 to 150 ms). Network faults
and elections use seeded RNGs, and the seed is printed on failure so a run can be
repeated.

### Step 0: persisted state
- Fresh persister loads zero state and an empty log.
- Term and vote round-trip through close and reopen; saving again replaces the old values; an empty vote is valid.
- Log append then reopen returns the same entries in order (including empty and binary commands).
- Appends must be contiguous: a gap, a repeat, or a wrong first index is rejected and changes nothing.
- Truncate then reopen: the removed entries stay gone (durability of truncation); appending after a
  truncate replaces them; truncating just past the end is a no-op; invalid indexes are rejected.
- Torn tail: chop bytes off the last record, flip a bit in it, append garbage. Reopen keeps
  earlier entries and discards the damaged record, and later appends land on a clean boundary.
- Metadata atomicity: leave a stray temp file (simulating a crash mid-write); reopen still reads
  the previous complete metadata. A corrupt metadata file is an error, not silently reset to term 0.
- Corruption in the middle of the log (a bad record with more data after it) is reported as an error, not
  silently dropped. Known limitation: a damaged *length field* in the middle of the log looks like a record that
  runs past the end of the file, so it is treated as a torn tail (same trade-off as the Bitcask recovery).
- A record whose checksum is valid but whose index is out of sequence is an error.
- The memory persister and the file persister pass the same behavior tests (shared test suite), and the
  entries returned by `Load` are copies that the caller cannot use to change stored data.
- `NoSync` mode behaves the same as the default (it only skips fsync), and a closed persister returns an error.

### Step 1: types and log
- Index math with the sentinel: empty log has `lastIndex = 0, lastTerm = 0`.
- `append`, `termAt`, `entriesFrom` boundaries (first, last, past the end).
- `truncateFrom(i)` removes `i` and everything after it; truncating past the end is a no-op.

### Step 2: transport and harness
- A message reaches the target and the reply returns.
- A disconnected node returns an error and receives nothing; reconnect restores delivery.
- Partition blocks messages across groups but not within a group; `Heal` restores them.
- One-way `Block` drops messages in only one direction.
- Delay and drop with a fixed seed produce the same pattern twice.
- Context timeout returns an error when a call is delayed past it.

### Step 3: leader election
- A 3-node and a 5-node cluster each elect exactly one leader.
- **Election safety invariant:** across the whole run there is at most one leader per term
  (the harness records every "became leader" event).
- **Leader crash:** disconnect the leader; the others elect a new leader in a higher term.
- **Old leader rejoins:** reconnect it; it sees the higher term and steps down to follower.
- **Minority partition:** an isolated node (or a 2-of-5 group) keeps timing out and
  incrementing its term but never becomes leader.
- **Majority partition:** the larger side elects a leader while the smaller side cannot.
- **Healing after a partition:** the cluster ends up with one leader; the term is the highest
  one seen; the disruptive node does not break a healthy cluster for long.
- **Split vote:** force simultaneous timeouts with identical timers in one test; randomized timeouts
  resolve it in later rounds.
- **Vote persistence:** a node that voted in term T, then restarts, cannot vote for a different
  candidate in term T. (Unit test on the handler with the persister; it fails if `votedFor`
  is not persisted before the reply.)
- **Up-to-date rule** (unit tests on the vote handler): a candidate with a lower last log term is
  rejected; same last term but shorter log is rejected; equal or better is granted.
- Stale-term requests are rejected and the reply carries the current term.

### Step 4: log replication and commit
- Propose on a leader replicates to all nodes; every log is identical; commit index advances.
- Propose on a follower returns `NotLeader` with the leader hint.
- **Follower catches up:** disconnect a follower, propose several entries, reconnect; its log
  converges.
- **Divergent logs (paper Figure 7):** preload persisters with the diverging logs from the figure
  (cases a to f), elect a leader, and confirm every follower's log is rewritten to match the leader's.
- **Leader crash after replicating to a majority, before the client sees the commit:** the
  entry is present on the new leader and is eventually committed (never lost).
- **Leader crash with the entry on a minority only:** the new leader may discard it. It must
  never have been acknowledged as committed.
- **Minority leader:** a leader partitioned with a minority accepts proposals into its log but
  can never advance `commitIndex`. After heal, its uncommitted entries are overwritten.
- **Figure 8 scenario:** an old-term entry on a majority is not committed by counting replicas; it
  becomes committed only after a current-term entry (the no-op) commits on top of it.
- **Duplicate, delayed and reordered AppendEntries:** an old RPC delivered late does not truncate
  entries that already match, and does not move `commitIndex` backwards.
- **Log Matching invariant** check in the harness: if two logs have an entry with the same index and
  term, all entries before it are identical.
- **Commit rule for followers:** `commitIndex` never exceeds the index of the last entry the leader
  actually sent in that RPC.

### Step 5: apply to Storage
- A Put proposed on the leader becomes visible in the `Storage` of all nodes.
- Delete removes the key on all nodes; Put, Put, Delete ordering is preserved.
- Entries are applied only after they are committed, exactly once per run, in index order.
- **State Machine Safety invariant:** for every index, no two nodes ever apply different commands.
- Failover mid-workload: writes proposed before and after a leader crash all end up applied.
- The no-op entries are skipped by Raft itself when applying (changed during Step 5: the adapter never sees them, so every
  `StateMachine` implementation is spared that rule; Raft still advances `lastApplied` past them).
- Command codec round-trips `clientID`, `seq`, op, and arbitrary keys and values (empty value, binary bytes).
- **Dedup:** a command with the same `clientID` and `seq` appended to the log twice is applied once on every
  node, and the second occurrence returns the saved result. A later `seq` from the same client is applied.
- **Dedup is decided at apply time, not propose time:** the same request proposed through two different leaders
  (client retry after failover) ends up applied exactly once on all nodes.
- **Dedup table is a pure function of the log:** two adapters fed the same sequence of entries end with equal
  tables; an adapter that replays the entries a second time ends with the same table and store contents.
- **Stale overwrite case:** log `Put x=1 (R1)`, `Put x=2 (R2)`, duplicate `R1`: the final value is `x=2`, both on first
  apply and after a replay into a store that already holds `x=2`.

### Step 6: restart recovery
- **Follower restart:** crash and restart a follower; it reloads term, vote and log, rejoins, and catches up.
- **Leader restart:** crash the leader; a new leader is elected; the old node returns as a follower.
- **Full-cluster restart (required by AGENTS.md):** write N entries, wait for acknowledgement, stop
  all nodes, restart all from disk. Checked in order, matching the walkthrough in section 2:
  1. Right after restart, before any election: every node has `commitIndex = 0` and `lastApplied = 0`, and
     nothing has been applied or acknowledged, even though each log still holds all N entries.
  2. A leader is elected and its log contains every acknowledged entry (leader completeness).
  3. Once the leader's no-op commits, the leader's `commitIndex >= ` the no-op index (so all N old entries count as
     committed), and each follower's `commitIndex` catches up through heartbeats.
  4. Every node's state machine converges: every acknowledged write is present, deleted keys are absent.
  5. The leader reports "ready" only after its applier has reached its no-op index.
  Variants: restart with only a majority back (cluster works); restart with only a minority back (no leader, no
  progress, and no data lost once the rest return).
- **Dedup across a full restart:** acknowledge `R1: Put x=1`, then restart all nodes, then resubmit the identical
  `R1` (a client that never saw the reply). It is not applied a second time, and the original result is returned.
  Also: after restart, the dedup table on every node equals the table from before the restart.
- **Torn log tail on restart:** damage the last log record on one node, restart; it discards the
  torn record, and the leader re-sends it.
- **No double vote across restart** (integration version of the step 3 test).
- **Re-applying after restart:** after restart the state machine converges to the same contents even
  though replay re-applies old entries.
- Restart during an election: the node comes back with its persisted term and does not regress.

### Step 7: randomized fault injection
- Seeded runs of: random leader kills, random partitions and heals, random message delay and drop,
  continuous proposals from a client loop.
- After each run, with all faults removed: the cluster elects a leader, all live nodes converge on the
  same log and state, **every acknowledged write is present** (a write counts as acknowledged only if
  `Propose` returned success and the entry was observed committed), and all four invariants hold:
  election safety, log matching, leader completeness (a committed entry is in every later leader's log),
  state machine safety.
- Runs with `-race`. A failing run prints its seed. A small number of fixed seeds runs in normal
  `go test`; a longer soak is opt-in (a flag or environment variable).

### Step 8: network transport
- Three nodes on localhost ports elect a leader and replicate a write.
- Closing a node's listener behaves like a crash (callers get errors, no hangs); a per-call timeout is honored.
- Malformed or oversized request bodies are rejected without crashing the server.
- Re-run the leader-crash and follower-catch-up scenarios over the real transport.

## 6. Easy-to-get-wrong parts of Figure 2, and how we avoid them

1. **Persisting too late.** `currentTerm`, `votedFor` and log entries must be on disk before the
   reply that depends on them is sent. We write persistence in the same function that mutates state,
   before returning the reply, and persist term and vote as one atomic file. Tests: the vote
   persistence tests in steps 3 and 6.
2. **Not updating term on higher-term messages.** Any request or reply with a higher term makes the node
   adopt that term, clear `votedFor`, and become a follower. One helper (`stepDown(term)`) does this, and
   every handler and every reply path calls it first.
3. **Acting on stale replies.** An RPC reply may arrive after the node's term or role changed. After every
   RPC returns we re-check `role == leader && currentTerm == termWhenSent` before touching `nextIndex`,
   `matchIndex`, or vote counts.
4. **Holding the lock across the network.** That deadlocks when two nodes call each other. Rule: copy the
   data to send under the lock, release it, send, re-lock, re-validate (item 3).
5. **Resetting the election timer at the wrong time.** Reset only when granting a vote or receiving
   AppendEntries from a leader with `term >= currentTerm`. Never on a rejected vote or a stale-term
   message, or a node with an out-of-date log (or a stale leader) could keep resetting everyone's timer and
   stop a new election from ever starting. Timeouts are
   re-randomized on each reset.
6. **Wrong "up-to-date" comparison.** Compare last log *term* first, and only if equal compare log length. Unit
   tested explicitly.
7. **Truncating the log too eagerly.** Only delete an existing entry when it *conflicts* (same index,
   different term). A delayed or duplicate AppendEntries with entries we already have must not
   remove entries that come after them. Tested with reordered and duplicate RPCs.
8. **Committing entries from older terms by counting replicas (Figure 8).** The leader advances
   `commitIndex` to N only if a majority has `matchIndex >= N` **and** `log[N].term == currentTerm`.
   A new leader appends a no-op entry so earlier entries can be committed indirectly. Tested with the
   Figure 8 scenario.
9. **Follower commit index.** Set `commitIndex = min(leaderCommit, index of last new entry in this RPC)`,
   not `min(leaderCommit, len(log))`, because the follower's log may have extra entries that do not match
   the leader's yet.
10. **`matchIndex` computed from the wrong value.** On success, set `matchIndex = prevLogIndex + len(entries)`
    *from the request we sent*, not the leader's current last index (the log may have grown since).
    `nextIndex = matchIndex + 1`. On failure, decrement `nextIndex` but never below 1.
11. **Leader counting.** The leader counts itself toward the majority using its own last log index, but
    only after its own entry is persisted.
12. **Vote granting rules.** Grant only if `term >= currentTerm`, `votedFor` is empty or the same candidate,
    and the candidate is up-to-date. Granting again to the same candidate in the same term (a retransmitted
    request) is correct.
13. **Off-by-one errors from 1-based log indices.** One helper layer in `log.go` owns all index math, and
    nothing else indexes the slice directly.
14. **Applying under the lock, or applying twice.** The applier copies the entries to apply under the lock, applies
    them with the lock released, and only then advances `lastApplied`. Apply must never see an entry above
    `commitIndex`.
15. **Candidate receiving AppendEntries.** If `term >= currentTerm` it becomes a follower. A stale-term
    AppendEntries is rejected with the current term.
16. **Leaving goroutines behind on Stop.** Every goroutine selects on a stop channel; tests check for leaks
    by calling `Stop` on every node and waiting for goroutines to exit.
17. **Treating a successful Propose as a successful commit.** `Propose` only means "appended to the leader's log".
    The caller learns about commit through the applied index. In Stage 2b the API layer must fail a waiting
    request if the entry at its index later has a different term.
18. **Assuming volatile state survives a restart.** `commitIndex` and `lastApplied` start at 0 after a restart. Tested
    by the full-cluster restart test. A new leader must not mark old-term entries committed by counting replicas;
    they become committed when its own no-op commits (item 8).
19. **Deduplicating in the wrong place.** If the leader dedups when a request arrives, a retry against a new leader
    (which has not seen the first attempt) puts the command in the log twice, and replicas would disagree if they
    ever decided differently. Dedup happens in the apply path, driven only by the log contents, so all replicas decide
    identically and a replay rebuilds the same table.
20. **Serving a read or an ack before the leader has caught up.** After an election the leader's store may be behind.
    The leader is "ready" only after its applier reaches its own no-op entry; Stage 2b answers requests only then.

## 7. Out of scope for now

- **Snapshots and log compaction.** The Raft log grows without bound and a node that is far behind receives
  every missing entry. (Bitcask compaction is unrelated; it compacts the state machine, not the Raft log.)
- **Membership changes.** The peer list is fixed at startup.
- **Pre-vote and check-quorum.** Without them, a partitioned node can force an election when it returns, and
  a stale leader does not step down until it hears a higher term. Documented as a known limitation.
- **Linearizable read optimizations (ReadIndex, leader leases).** Stage 2b will start with the simple correct
  option: send reads through the log.
- **The client-facing API for request IDs, session expiry, and freeing old dedup entries.** Stage 2b. (The command format,
  the apply-time dedup table, and its replay behavior are in scope now, at Step 5.)
- **Batching and pipelining optimizations**, and the faster conflict-term backoff (maybe later, after correctness).
- **Disk failure modes beyond torn writes** (silent corruption in the middle of the log is reported as an error).
- **Authentication and encryption between nodes.**

## 8. Decisions (resolved at review)

1. **Real transport:** HTTP with JSON, standard library only. gRPC may be added later behind the same interface.
2. **Restart and the applied index:** replay the whole committed log into the store on every restart. Commands are
   idempotent, and the dedup table is rebuilt by the same replay.
3. **Time in tests:** real timers with short, configurable timeouts, plus an `eventually` helper. No fake clock, and
   no fixed sleeps to wait for events.
4. **Reads:** go through the log (Stage 2b).
5. **Fsync:** on by default. A `NoSync` option exists for tests and benchmarks only, and must never be the default.

## Decisions made while building Stages 2b and 2c

- **Client redirects use a separate URL map.** A follower's 307 points at `ClientURLs[leader]`, which defaults to the peer
  URLs. They differ in Docker Compose, where nodes reach each other as `http://node2:8080` (a name that only resolves inside
  the compose network) but clients reach them at `http://localhost:8082`. Without the split, `curl -L` from the host would be
  redirected to an address it cannot resolve.
- **One HTTP port per node** serves both `/raft/*` (peer RPCs) and `/kv/*` (clients). Simple to deploy; the cost is that there is
  no authentication, so the port must sit on a trusted network (listed under known limitations).
- **Clients run one operation at a time.** The cluster keeps only the latest request per client id (a session table of size one
  per client), so a client may not have two requests in flight. `api.Client` enforces this with a mutex; for parallelism use one
  client per goroutine. This is the standard Raft client-session design, minus session expiry (out of scope, see section 7).
- **Reads go through the log**, as decided in section 8, so every GET costs a replicated log entry.

## 9. Step numbering note

Step 0 is persisted state (this plan originally put types and the in-memory log first; those moved to Step 1 because
persistence needs only the `Entry` type and is the foundation everything else relies on).
