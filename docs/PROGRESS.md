# Progress

The design was approved on 28 December 2026, with three copies and 500,000 vectors for the load test.

| Milestone | State |
|---|---|
| 1 Index | Done |
| 2 Storage | Done |
| 3 Service | Done, on a single-process store; the binary comes with milestone 4 |
| 4 Cluster | In progress |
| 5 Replication | In progress: protocol core and simulation |
| 6 Proof | Not started |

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
- `planner`: chooses exact, filtered or post-filtered search. The thresholds are still the design's
  starting points; the selectivity benchmark has not been run.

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
