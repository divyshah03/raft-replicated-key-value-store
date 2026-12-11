# LogKV benchmark results

- Run: 2026-12-10 19:10 EST
- Go: go1.27.5, darwin/arm64, 11 CPUs

## Single node storage engine (Bitcask, no Raft, no network)

One goroutine. Writes are Puts of distinct keys; reads are Gets of random existing keys. "fsync" means every Put is synced to disk before it returns.

| Value size | fsync | Operations | Writes/sec | Reads/sec |
|---|---|---|---|---|
| 100 B | false | 200000 | 481583 | 1321724 |
| 100 B | true | 2000 | 339 | 388236 |
| 1024 B | false | 200000 | 324193 | 781369 |
| 1024 B | true | 2000 | 452 | 313498 |

## Recovery: time to rebuild the index on open

Keys have 100-byte values and are all distinct. Open scans every data file and rebuilds the hash index.

| Keys | Data on disk | Files | Open time |
|---|---|---|---|
| 10000 | 1.3 MiB | 1 | 2ms |
| 100000 | 12.8 MiB | 1 | 30ms |
| 1000000 | 127.8 MiB | 2 | 265ms |

## Compaction: disk space before and after

50000 keys with 1 KiB values, each written 5 times (so 4/5 of the data is dead), then 20% of the keys deleted. Data files rotate at 8 MiB.

| Before | After | Saved | Compaction time |
|---|---|---|---|
| 252.6 MiB | 40.4 MiB | 84% | 201ms |

## Cluster write throughput and latency

32 concurrent clients (one `api.Client` each) PUT distinct keys with 100-byte values through the HTTP API for 8s per run, after a 1 s warm-up. Latency is the time for one PUT to be acknowledged (committed on a majority and applied on the leader). All nodes run in this one process and talk over localhost, so there is no real network latency. "fsync on" is the server default: every Raft state change is synced to disk before replying.

| Nodes | fsync | Writes/sec | p50 | p99 | Writes measured | Failed |
|---|---|---|---|---|---|---|
| 3 | on | 331 | 97.66ms | 126.08ms | 2650 | 0 |
| 3 | off | 64460 | 480µs | 990µs | 515678 | 0 |
| 5 | on | 325 | 98.93ms | 125.31ms | 2602 | 0 |
| 5 | off | 52806 | 580µs | 1.18ms | 422447 | 0 |

## Failover: time to a new ready leader after killing the leader

Default server timing: election timeout random in 500-1000 ms, heartbeat 100 ms. The timer starts when the leader's process-equivalent has stopped (its node, HTTP server and files closed) and ends when a different node reports it is leader and has applied its own no-op entry. 10 kills per cluster size; the killed node is restarted and must rejoin before the next kill.

| Nodes | Kills | Min | Median | p90 | Max |
|---|---|---|---|---|---|
| 3 | 10 | 547ms | 599ms | 825ms | 893ms |
| 5 | 10 | 552ms | 636ms | 698ms | 747ms |

