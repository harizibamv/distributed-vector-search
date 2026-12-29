# Results

Every number here was measured. Targets and estimates are in `DESIGN.md` only.

**All nodes, the API, the databases and the load generator shared one laptop.** These numbers show how the system
behaves. They are not the throughput of a cluster of separate machines.

| | |
|---|---|
| Laptop | AMD Ryzen 7 6800H (8 cores, 16 threads), 15.9 GB RAM, Windows 11 |
| Cluster | Docker Desktop virtual machine with 7.4 GB; three nodes with at most 1.8 GB each |
| Software | Go 1.27.5; HNSW with M=16, efConstruction=200; cosine distance; AVX2 kernel |
| Data | Synthetic dishes, embedded by the deterministic fake: 384 dimensions, 4 shards, 3 copies, `quorum` writes |
| Dates | 28 and 29 December 2026 |

Other projects ran on the laptop at the same time, in bursts of up to 8 CPUs. Where that disturbed a measurement,
the text says so.

## Loading 500,000 vectors

`loadtest load -count 500000 -collection bench`

| Vectors stored | Seconds | Vectors per second | Lowest memory available in the virtual machine |
|---|---|---|---|
| 500,000 (three copies of each) | 484 | 1,034 | 2.7 GB |

The speed fell from 3,004/s for the first 50,000 to about 1,000/s, because every replica builds its own graphs and
compaction takes more CPU as segments grow.

**Found by this test:** each node built its index with one thread per CPU, so three nodes used 48 threads on 16.
Heartbeats came too late, and shards changed their primary although no node had failed. The load still
finished without an error. Index builds now take at most half of the CPUs, and 2 threads per node in Compose. The load has not been
repeated with that change.

## Recall and latency, 500,000 vectors

`loadtest recall -collection bench -count 500000 -queries 200`: 121 s, one client, measured at the client.

| ef_search | recall@10 | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|
| 10 | 0.9940 | 16.5 | 31.6 | 44.1 |
| 20 | 0.9955 | 13.3 | 23.1 | 28.8 |
| 50 | 0.9995 | 16.2 | 23.5 | 31.1 |
| 100 | 1.0000 | 26.1 | 106.1 | 376.2 |
| 200 | 1.0000 | 30.7 | 80.6 | 145.0 |
| 400 | 1.0000 | 43.9 | 170.6 | 1290.9 |
| exact | 1.0000 | 45.4 | 227.6 | 727.1 |

**The recall is reliable, the latency is not.** Another project used 5 CPUs during part of this run. That is why
ef 20 looks faster than ef 10. The rows cannot be compared with each other, and they do not show whether the target
(p99 under 50 ms) is met.

Recall is high even for a small `ef_search` because a shard had 8 to 16 segments, and each one is searched
with its own graph. That costs CPU: the same recall would be cheaper with fewer, larger segments.

## Smaller collection, 50,000 vectors

The same cluster with less data, before the memtable was reduced from 8,192 to 4,096 rows.

| ef_search | recall@10 (100 queries) | p50 ms |
|---|---|---|
| 10 | 0.992 | 4.89 |
| 50 | 0.999 | 5.31 |
| 100 | 1.000 | 5.93 |
| 400 | 1.000 | 6.86 |
| exact | 1.000 | 6.57 |

| Measurement | Result |
|---|---|
| Loading | 2,119 vectors/s |
| Highest search rate, 16 clients | 458 to 485 searches/s |
| Search p99 without updates | 18.7 ms |
| Search p99 with 500 updates/s | 13.5 ms, no errors |

The p99 did not get worse with updates. That it looks better is noise, not an effect.

**Where the time goes:** a CPU profile of a node showed 63% in the distance function. About half of the search time was
the exact scan of the memtable, and half the graph. Reading vectors from memory costs about 95 ns each, against
22 ns when they are in the CPU's cache, so memory speed sets the limit and not arithmetic.

## The index alone

50,000 clustered vectors, 384 dimensions, one thread, no network:

| ef_search | recall@10 | ms per search |
|---|---|---|
| 50 | 0.967 | 0.21 |
| 100 | 0.988 | 0.40 |
| 200 | 0.997 | 0.69 |

The build took about 5 s. Links need 140.6 bytes per vector.

## SIFT1M compared with hnswlib

1,000,000 vectors, 128 dimensions, L2, 10,000 queries, one search thread, 8 build threads. Both use M=16 and
efConstruction=200. hnswlib 0.9.0 was compiled with `g++ -O3 -march=native`. Commands: `cmd/annbench` and
`bench/hnswlib/main.cpp`.

| ef | recall@10: ours | hnswlib | Searches/s: ours, two runs | hnswlib, one run |
|---|---|---|---|---|
| 10 | 0.707 | 0.709 | 8,498 and 10,700 | 11,590 |
| 20 | 0.838 | 0.840 | 6,462 and 7,090 | 8,315 |
| 50 | 0.946 | 0.947 | 3,576 and 3,671 | 4,324 |
| 100 | 0.983 | 0.983 | 1,782 and 2,044 | 2,295 |
| 200 | 0.996 | 0.996 | 771 and 1,253 | 1,365 |
| 400 | 0.999 | 0.999 | 415 and 606 | 626 |

Build: ours 171 s, hnswlib 180 s.

- **The recall matches hnswlib** to within 0.003, so the graph is as good as that of an established library.
- **Speed:** ours was slower at every ef, by 3% to 15% in the better run.
- **Speeds are approximate.** The laptop ran on battery, other programs used the CPU, and memory was short. The first of our
  runs includes a standby, so its build time (815 s) is not counted. The second hnswlib run was stopped because the
  battery was low.

## Failover

`task demo`: 4 writers and constant searches while the primary of a shard is killed with `docker compose kill`.

| Measurement | Result |
|---|---|
| Acknowledged writes, and how many were lost | 4,408, **0 lost** |
| New primary seen after the kill | 3.8 s |
| Longest time without a complete batch of writes | 3.3 s |
| Searches meanwhile | 537: 0 failed, 0 partial, 114 marked stale |
| Restarted node equal again | after 2.8 s |
| recall@10 before and after | 1.0000 and 1.0000 |

`task test:failure` kills real processes as well: 2,744 acknowledged writes, none lost, with a longest gap of 7.2 s.

## Not measured yet

- Latency by filter selectivity (0.1%, 1%, 10%, 50%) with 500,000 vectors. The run stopped at 1% because a search
  ran out of time while the laptop was overloaded. **The planner's thresholds are therefore still the starting points from the design.**
- Latency with and without updates, and the highest search rate, with 500,000 vectors.
