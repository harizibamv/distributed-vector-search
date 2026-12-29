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

**Found by this test:** the metadata group lost its leader several times, and shards changed their primary although no
node had failed. Two things were changed:

1. Each index build used every CPU, so three nodes ran 48 threads on 16. Builds now take at most half of the CPUs. This
   alone did not help: a load of 100,000 vectors still lost the leader 6 times.
2. Raft's default leader lease of 500 ms ended during short stalls of the busy laptop. It is now 1.5 s. The next load lost no
   leader. The laptop was also quieter then, so the change may not deserve all of the credit.

## 500,000 vectors do not fit into this laptop's memory

Searches at this size were attempted several times. **Their latency could not be measured, and the target of a p99 under 50 ms is
not confirmed for this size.**

- Recall was measured: 0.994 with `ef_search` 10, 0.9995 with 50, and 1.0000 from 100 on (200 queries).
- With one client, the median was 13 to 44 ms and the p99 28 ms to 1.3 s, depending on what else was running.
- With 100 searches/s, nearly all searches failed: they waited for vectors to be read from disk again.

The cause was measured. The three nodes had 50,000 to 200,000 major page faults per minute. The virtual machine
used 1.4 GB of swap, and Windows kept only 2.3 GB of its 7.4 GB in physical memory. Three copies of 500,000 vectors need about
2.3 GB for the vectors alone, next to the other projects on the laptop. A real node needs enough memory for all of
its vectors; without it, this design does not degrade gently.

## Search, 100,000 vectors, three copies

This size fits into memory. Each run waited until the other projects were quiet, and counts only if they used less than 1.5 CPUs
on average while it ran. That rule looks at their CPU use and never at the results. Commands are in `results/*.json`.

![Recall and latency by ef_search](results/recall.svg)

| ef_search | recall@10 | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|
| 10 | 0.9915 | 6.02 | 25.91 | 43.73 |
| 20 | 0.9885 | 5.42 | 10.76 | 21.73 |
| 50 | 0.9960 | 5.41 | 8.23 | 10.13 |
| 100 | 1.0000 | 5.98 | 8.52 | 10.31 |
| 200 | 1.0000 | 9.33 | 16.13 | 22.29 |
| 400 | 1.0000 | 13.41 | 22.89 | 37.93 |
| exact | 1.0000 | 11.63 | 24.51 | 39.42 |

One client, 200 queries. Up to ef 50 the latency hardly depends on ef, because fan-out, the memtable scan and the network
dominate. Why the tail of the
first row is longer was not examined.

| 100 searches/s for 20 s | p50 ms | p95 ms | p99 ms | Errors |
|---|---|---|---|---|
| Without updates | 6.18 | 9.24 | 14.48 | 0 |
| With 500 updates/s | 6.71 | 12.88 | 33.63 | 0 |

An earlier run gave a p99 of 18.0 and 22.4 ms. Updates make the tail slower, and it stays under 50 ms.

| Clients | Searches/s | p50 ms | p99 ms |
|---|---|---|---|
| 1 | 137 | 6.57 | 20.00 |
| 4 | 299 | 12.58 | 25.25 |
| 16 | 370 | 41.35 | 86.73 |
| 32 | 334 | 93.20 | 182.82 |

Repeated runs reached between 370 and 525 searches/s. **The p99 passes 50 ms somewhere between 4 and 16 busy clients.** That is the limit of
one laptop doing the work of three nodes.

Loading these 100,000 vectors ran at 1,176 to 3,469 vectors/s, depending on the load from other projects.

## Filters

![Latency by strategy and share of matching items](results/filters.svg)

Median latency in ms, 100 queries, `ef_search` 100. `auto` is what the planner chose.

| Matching | exact | filtered graph | post-filter (recall) | auto |
|---|---|---|---|---|
| 0.1% | 4.30 | 32.14 | 41.45 (1.000) | 4.35 |
| 1% | 3.74 | 23.10 | 20.65 (0.997) | 3.21 |
| 5% | 4.33 | 18.98 | 12.39 (0.949) | 4.81 |
| 10% | 4.84 | 13.35 | 9.52 (0.974) | 4.30 |
| 20% | 5.38 | 10.61 | 7.31 (1.000) | 5.31 |
| 50% | 8.03 | 6.92 | 5.43 (1.000) | 5.93 |

**Setting the planner's threshold.** The segments above are small. `annbench -filters n` therefore measured single segments of
SIFT vectors, without network, twice (`results/selectivity.txt`):

| Vectors in the segment | Exact and graph search cost the same at | rows × share² |
|---|---|---|
| 30,000 | about 27% | 2,200 |
| 100,000 | about 13% | 1,700 |
| 250,000 | about 9% | 2,000 |

The planner now compares every match while rows × share² is under 2,000. The design's guess (under 1% or 5,000 rows) was
wrong for large segments: with 2% of 250,000 vectors it chose the graph, which takes 18 to 25 ms instead of 0.4 to 0.7 ms.
The rule is not tested above 250,000 vectors per segment.

## Older run, 50,000 vectors

Measured before the planner was changed and before the memtable was reduced from 8,192 to 4,096 rows.

| ef_search | recall@10 (100 queries) | p50 ms |
|---|---|---|
| 10 | 0.992 | 4.89 |
| 50 | 0.999 | 5.31 |
| 100 | 1.000 | 5.93 |
| 400 | 1.000 | 6.86 |
| exact | 1.000 | 6.57 |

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

## Plain Go against AVX2 assembly

One distance between vectors of 384 dimensions, on mains power. `go test ./internal/engine/distance -bench .`, and again with
`-tags purego`. Each range covers four runs.

| | Plain Go | AVX2 | |
|---|---|---|---|
| Vectors in the CPU's cache (`BenchmarkDistance384/dot/active`) | 102 to 107 ns | 17.9 to 18.8 ns | 5.6 times faster |
| Vectors read from memory (`BenchmarkScan`) | 148 to 168 ns | 64 to 73 ns | 2.3 times faster |

Earlier runs on a busier laptop gave 22 ns and 95 ns for AVX2.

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

| Measurement | Run 1 | Run 2, from a clean clone |
|---|---|---|
| Acknowledged writes | 4,408 | 5,697 |
| **Lost** | **0** | **0** |
| New primary seen after the kill | 3.8 s | 3.8 s |
| Longest time without a complete batch of writes | 3.3 s | 3.2 s |
| Searches meanwhile | 537: 0 failed, 0 partial, 114 stale | 618: 0 failed, 0 partial, 135 stale |
| Restarted node equal again after | 2.8 s | 3.1 s |
| recall@10 before and after | 1.0000 and 1.0000 | 1.0000 and 1.0000 |

`task test:failure` kills real processes as well: 2,744 acknowledged writes, none lost, with a longest gap of 7.2 s.

## Moving a shard

A shard of 25,000 vectors moved to a fourth node and back, on the Compose cluster with 100 searches/s. The first move
took a shard away from its primary and needed 3.4 s. The second ran during 502 updates/s and needed 3.1 s. No request failed.

## Not measured

- Latency with 500,000 vectors, for the reason given above.
- Several machines, or running for days.
