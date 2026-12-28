# Progress

The design was approved on 28 December 2026, with three copies and 500,000 vectors for the load test.

| Milestone | State |
|---|---|
| 1 Index | Done |
| 2 Storage | In progress |
| 3 Service | Not started |
| 4 Cluster | Not started |
| 5 Replication | Not started |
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
