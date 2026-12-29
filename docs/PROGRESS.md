# Progress

The design was approved on 28 December 2026, with three copies and 500,000 vectors for the load test.

| Milestone | State |
|---|---|
| 1 Index | Done |
| 2 Storage | Done |
| 3 Service | Done |
| 4 Cluster | Done |
| 5 Replication | Done |
| 6 Proof | Done, except for one measurement (see below) |

## Milestone 1: index

- Distances (cosine, dot, L2) in pure Go, plus AVX2+FMA kernels in Go assembly.
- Exact search, and HNSW built in parallel and read without locks.
- **Why SIMD:** a profile of build and search at 384 dimensions showed 71% of CPU time in the pure Go
  dot product. The assembly is written by hand (two short functions), not generated.
- **Tried and removed:** software prefetching gave no measurable gain.
- **Found by the race build:** pruning could leave rows, or whole groups of duplicates, unreachable. The
  builder now repairs this, and `TestEveryRowIsReachable` proves it.
- **Known limit:** rows inserted at the same moment may not link to each other. All are reachable, but a
  given `efSearch` may still miss one, most visibly among thousands of identical vectors.

## Milestone 2: storage

- `wal`: checksums, group commit, torn-tail repair, truncation at both ends.
- `schema`, `filter`: typed attributes, filter parser, column indexes.
- `blockfile`, `shard`: checksummed segments, memtables, patches, folding, compaction, snapshots, recovery.
- `planner`: chooses exact, filtered or post-filtered search. The threshold was measured in
  milestone 6.

| Rule | Tests so far |
|---|---|
| R2 | `TestR2_*` in `wal` and `shard`: every byte cut, every bit flip |
| R4 | `TestR4_*` in `shard`: random history with crashes, changes during maintenance and during a search |
| R5 | `TestR5_ManyShardsAgreeWithOne`: engine level only, not yet over the network |
| R6 | `TestR6_*` in `shard`: every strategy, with concurrent patches |
| R7 | `TestR7_FilterCannotNameTheTenant`: parser only; identity comes in milestone 3 |
| R9 | `TestR9_*` in `distance` and `shard` |
| R1, R3, R8 | See milestones 4 and 5 |

**Do the tests notice a broken rule?** Eight safety mechanisms were removed one at a time in copies of the
code. Three removals went unnoticed at first, so the tests were strengthened. All eight are now caught.

**Differences from the design**

- Filter indexes are rebuilt from the columns at load time and are not stored in a file.
- A primary applies a write only once it is durable on its own disk too, not only on two followers.

## Milestone 3: service

- API, identity (keys, local tokens, Clerk), row-level security, limits, outbox and jobs, OpenAPI and docs page.
- `vector.Store` is the border to the data plane. Tests use `vector/local`: the real engine in one process.
- Integration tests (`task test:integration`) use real PostgreSQL and Redis, and stop each of them in turn.

| Rule | Tests added |
|---|---|
| R7 | `TestR7_TenantsCannotReachEachOther`: API, filter, body, and row-level security in the database |

**Found by the integration tests:** a PostgreSQL that is shutting down still answers, with `57P01`. That was
treated as a definite answer, which gave a 500 and dropped the cached identity. It now counts as an outage.

**Simplifications**

- The concurrency limit is counted per API process, not across all of them.
- An API key may use the tenant's whole rate; the per-user share applies to people only.
- `/readyz` fails while PostgreSQL is down, although searches still work from the cache for up to 6 minutes. A
  load balancer that removes every instance that is not ready would therefore stop these searches.
- Clerk tokens are verified by its SDK. No test does this, because it needs a Clerk account.
- The SIGTERM test is skipped on Windows, which has no such signal.

## Milestones 4 and 5: cluster and replication

They were built together, because the coordinator can only be tested against real replicas.

- `metadata`: a pure state machine, replicated by `hashicorp/raft`.
- `replication`: `Core` is the protocol without clocks, goroutines or network. `Replica` connects it to disk
  and network.
- `node`, `coordinator`, `rpc`: mutual TLS, placement, elections, hedged reads, shard moves.
- `vectordb` has the modes `api`, `worker`, `node`, `migrate`, `certs`, `tenant`, `token`, `seed`, `healthcheck`.

**How it is tested**

1. A seeded simulation drives `Core` and the real metadata state machine through random crashes, lost disks,
   partitions, delays and moves: 200 runs for each acknowledgement policy.
2. Directed tests cover orders of events that random runs hit too rarely.
3. `clustertest` runs whole clusters with real disks, TLS and gRPC, and a network that tests can cut or slow.
4. With the tag `failure`, the nodes are real processes that are killed.
5. Deliberate bugs were put into copies of the code: 16 in the protocol and 5 in the runtime. The tests now
   catch all of them. Several were caught only after tests were added or the simulation was made harsher.

| Rule | Tests |
|---|---|
| R1 | `TestR1_*` in `replication`, `metadata` and `clustertest`; `TestR1_R3_KilledPrimariesLoseNothing` |
| R3 | `TestR3_*` in the same packages |
| R5 | `TestR5_DistributedExactSearchEqualsOneNode` |
| R7, R9 | `TestR7_R9_NodesCheckRequestsThemselves` |
| R8 | `TestR8_MissingShardsAreReported`, `TestR8_ASlowShardMissesTheDeadline` |

**Bugs that these tests found**

- A primary whose disk failed kept leading, because the replica never looked at the log's error.
- A replica that needed a snapshot deleted its data first, which could cost a shard its majority.
- A replica under a new primary called itself fresh before it knew what the old primary had acknowledged.
- An isolated primary let writes wait until their deadline. It now refuses them once it has no lease, so clients
  move on to the new primary.

**Simplifications**

- After a failover, primaries stay where they are. Nothing moves them back to balance the load.
- A new collection waits about 2 s for its first primaries, because a replica that has just started cannot
  know whether it promised a lease before.
- A node keeps snapshots on its own disk. Copying them to another place is left to the operator.

## Milestone 6: proof

- `cmd/demo` passes, also from a clean clone that follows the README.
- Load, recall, filter, update and peak measurements with graphs, and a comparison with hnswlib on SIFT1M. See `RESULTS.md`.
- Metrics, alerts (checked with `promtool`), runbook, README, CI workflow.
- A shard was moved on the Compose cluster during searches and updates.

**Changed because of measurements**

- The planner's threshold: rows × share² under 2,000 means exact search. The design's guess was wrong for large segments.
- Raft's timeouts are 1.5 s, and index builds leave half of the CPUs free. Before, a busy laptop lost its metadata leader.
- Memtables hold 4,096 rows, because scanning 8,192 took about half of the search time.

**Checked on 29 December 2026 on the final code:** gofmt, vet, golangci-lint, govulncheck, race detector on all packages,
integration tests, failure tests, and the pure Go kernels. Every decoder was fuzzed for at least 20 s, two of them with few
inputs because they are slow: `FuzzOpen` about 1,100 and `FuzzDecodeColumns` about 7,200.

**Open**

- The latency with 500,000 vectors is unknown, because three copies do not fit into this laptop's memory. The target
  of a p99 under 50 ms is confirmed for 100,000 vectors only.
- The CI workflow has never run, because nothing has been pushed.
