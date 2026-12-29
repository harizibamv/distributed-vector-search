# Distributed Vector Search: Design

Status: **approved** on 28 December 2026. Current state: `docs/PROGRESS.md`.

Every number in this document is a **design target** or an **assumption**, unless the text says that it was measured.
Measurements will be published only in `docs/RESULTS.md`.

## 1. Requirements

### 1.1 Purpose

A distributed vector database written in Go, with its own storage engine and HNSW index. The first
use case is dish search: "something light and spicy under ₹200", limited to dishes that are open and
nearby. It runs on its own, and later becomes one component of a larger food-delivery platform.

### 1.2 Targets

| Target | Value |
|---|---|
| Corpus | 250,000 restaurants × 60 dishes = 15 million vectors, 384 dimensions, float32 |
| Search | 3,000/s at peak, p99 under 50 ms, recall@10 at least 0.95 against exact search |
| Updates | 500/s, searchable within 1 s |
| Failure | One lost node loses no acknowledged write (quorum policy); searches recover within 10 s |

### 1.3 Rules

R1 to R9 from `PROMPT.md` section 5 are binding. Section 9 maps each one to its mechanism and test.

### 1.4 Non-goals

IVF, DiskANN, product quantisation, GPU search, automatic resharding, a frontend, Kubernetes,
Terraform and multi-region deployment. Section 13 says when each index alternative would be better.

## 2. Capacity arithmetic

### 2.1 Memory and disk

| Item | Per vector | 15 M vectors |
|---|---|---|
| Raw vector: 384 × 4 B | 1,536 B | 23.04 GB (21.5 GiB) |
| HNSW layer 0, M = 16: 32 links × 4 B + 4 B count | 132 B | 1.98 GB |
| HNSW upper layers: 1/(M−1) = 0.067 levels × 68 B, + 4 B offset | 8.5 B | 0.13 GB |
| ID, location map, filter columns, bitmaps, payload (assumed) | 170 B | 2.55 GB |
| **One copy** | **1,847 B** | **27.7 GB** |
| **Three copies** | | **83.1 GB** |

The prompt's 23 GB is correct. The index adds only about 9%; the three copies are the real cost.
Disk needs about twice the live size, because compaction writes a new segment before it deletes the
old ones: about 166 GB plus logs.

### 2.2 Production shape

8 shards × 3 copies = 24 replicas on 6 nodes of 16 vCPU and 32 GB.

- Vectors per shard: 1.875 M. Replicas per node: 4. Data per node: 83.1 / 6 = **13.9 GB**.
- After one node is lost and its replicas are rebuilt on the other five: 16.6 GB per node.

### 2.3 Search CPU

> Milestone 1 measured 22 ns per distance with SIMD in the CPU cache, and about 95 ns from memory, close to the 0.1 µs assumed here.
> The rest of this section is still an estimate.

Assumptions, to be replaced by milestone 1 measurements: 2,500 distance computations per segment
search, 0.1 µs each with SIMD or 0.25 µs in pure Go (cache misses included), 3 segments per shard,
and 2 ms per query for memtable scans, filters, RPC and merging.

| | SIMD | Pure Go |
|---|---|---|
| Index CPU per query: 8 shards × 3 segments × 2,500 × cost | 6 ms | 15 ms |
| Total CPU per query | 8 ms | 17 ms |
| Cores busy at 3,000/s | 24 | 51 |
| Use of 96 vCPU (80 after losing a node) | 25% (30%) | 53% (64%) |

The target looks reachable on this shape. Pure Go leaves little room for a p99 of 50 ms during a
failure, so faster distance code is likely to be needed. Profiling decides.

Fan-out creates 3,000 × 8 = 24,000 shard calls/s. At about 1.6 KB out and 1.5 KB back, that is about
75 MB/s (0.6 Gbit/s) across the cluster.

### 2.4 Two corrections to the update assumption

**500 updates/s cannot mean 500 re-indexed vectors/s.** Sustained, it is 43.2 million updates a day,
or 2.9 times the whole corpus. As full upserts, each one tombstones a graph node and inserts another,
on three replicas, and compaction then repeats the work. Price and availability do not change the
embedding, so the design has a **patch** operation that changes attributes and never touches the graph.

| | Full upsert | Patch |
|---|---|---|
| Log record (approx.) | 1,750 B | 120 B |
| Log at 500/s, one copy | 0.88 MB/s | 0.06 MB/s |
| Log per day, one copy | 75.6 GB | 5.2 GB |
| HNSW inserts | 1 per replica, plus compaction | 0 |

**Opening times would exceed 500/s if stored as a flag.** If all 250,000 restaurants opened within one
hour, that would be 15 million dish updates, or **4,167/s**. So each dish stores `opens_min` and
`closes_min`, and "open now" is evaluated at query time. Normal opening and closing costs no writes.
Only exceptions patch the `accepting_orders` flag: one closed restaurant is 60 patches.

### 2.5 This laptop

8 cores / 16 threads and 15.9 GB RAM. During Phase 0 only **0.85 GB of RAM was free**, with 29.7 GB of
free disk. Docker's WSL2 virtual machine shares that RAM.

| Dataset | One copy | Three copies |
|---|---|---|
| 500,000 vectors | 0.92 GB | 2.8 GB |
| 1,000,000 vectors | 1.85 GB | 5.5 GB |

500,000 vectors with three copies fits an 8 GB stack with room for builds and compaction. One million
with three copies probably does not. Load tests need other applications closed first.

| Container | Limit |
|---|---|
| 3 data nodes | 1.8 GB each (5.4 GB) |
| API / worker | 512 MB / 256 MB |
| PostgreSQL / Redis | 512 MB / 128 MB |
| Prometheus (optional profile) | 256 MB |
| **Total** | **about 7.1 GB** |

Ollama (real embeddings) is a separate optional profile and does not run during load tests.

## 3. Architecture

### 3.1 Components

```mermaid
flowchart LR
  client[Client] -->|HTTPS + token| api
  subgraph control[Control plane]
    api[API: auth, limits, coordinator]
    worker[Worker: outbox, operations]
    pg[(PostgreSQL: tenants, keys, collections)]
    redis[(Redis: limits, job queue)]
  end
  api --> pg
  api --> redis
  worker --> pg
  worker --> redis
  api -. text only .-> emb[Embedder: fake or Ollama]
  subgraph data[Data plane]
    n1[Node 1: shards + metadata Raft]
    n2[Node 2: shards + metadata Raft]
    n3[Node 3: shards + metadata Raft]
    n1 <-->|log replication, Raft| n2
    n2 <-->|log replication, Raft| n3
    n1 <-->|log replication, Raft| n3
  end
  api -->|gRPC search and write| n1
  api -->|gRPC| n2
  api -->|gRPC| n3
  worker -->|gRPC admin| n1
```

One binary, `vectordb`, with separate modes: `api`, `worker`, `node`, `migrate`, plus the `seed` and
`certs` tools. The coordinator is a library inside the API process and keeps no durable state, so API
processes scale independently of nodes.

PostgreSQL is the source of truth for tenants, keys and collection definitions. The metadata Raft group
is the source of truth for shard placement, epochs and primaries. Vectors are only on the nodes.

**Searches keep working when PostgreSQL is down.** The API caches keys and collection definitions for
60 s and may use expired entries for up to 5 more minutes if PostgreSQL is unreachable. The cost is
that a revoked key can work for 60 s normally, and for up to 6 minutes during an outage.

### 3.2 Write path

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant A as API / coordinator
  participant P as Shard primary
  participant F as Followers (2)
  C->>A: upsert (id, vector, attributes)
  A->>A: verify identity, limits, dimensions, NaN/Inf, schema
  A->>P: Write(tenant, collection, shard, map version)
  P->>P: check epoch and lease, assign LSN
  par group commit
    P->>P: append to log, fsync
  and replicate
    P->>F: Append(epoch, previous LSN, records)
    F->>F: check epoch, append, fsync
    F-->>P: durable LSN
  end
  P->>P: 2 of 3 durable: advance commit LSN, apply to memtable
  P-->>A: ack (shard, epoch, LSN)
  A-->>C: 200 + consistency token
  P-)F: commit LSN (next append or heartbeat)
```

A write is applied, and so visible, only after it commits. An acknowledged write is therefore already
searchable on the primary, and on followers after the next message (at most 50 ms while healthy).

### 3.3 Search path

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant A as API / coordinator
  participant S as One replica of each shard
  C->>A: search (vector or text, filter, k)
  A->>A: verify identity, AND the server's tenant filter
  par every shard, with a deadline
    A->>S: Search(k, filter, deadline)
    S->>S: plan per segment, search memtable and segments
    S->>S: re-check deletes and filter, keep best k
    S-->>A: local top k, LSN, plan used
  end
  Note over A,S: on error or slowness, try another replica once
  A->>A: merge by (distance, id)
  A-->>C: results + complete flag + missing shards
```

## 4. Storage engine

### 4.1 Log

Records are `length (4) | CRC32C (4) | epoch (8) | LSN (8) | type (1) | payload`. The checksum covers
everything except itself. Files roll at 64 MB and start with a versioned header. Types are upsert,
patch, delete and no-op.

**Group commit.** One writer goroutine collects waiting records, writes them together and calls `fsync`
once. It does not wait for more records to arrive, so an idle system has no added latency.

**An `fsync` error stops the shard replica.** Retrying is unsafe, because the operating system may
already have dropped the dirty pages. The process must recover from disk.

**Recovery** distinguishes two cases:

- *Bad record at the very end of the last file:* treated as torn. It is cut off, logged and counted.
- *Bad record with valid data after it, or in an earlier file:* corruption. The replica refuses to
  start and is rebuilt from a peer. It never skips a record silently.

**Known limit:** a bit flip inside the very last record looks the same as a torn write. One node alone
cannot tell them apart. The replica reports its shortened log honestly and catches up from its peers;
data is lost only if a majority is damaged or lost at once.

### 4.2 Memtable and segments

The memtable is searched exactly, so new writes are searchable at once. It is sealed at 4,096 rows or
64 MB. A sealed memtable is still scanned exactly while its graph is built in the background. If more
than 4 are waiting, writes slow down and then return `429`.

A segment is a directory of files, each with a header and block checksums:

| File | Kind | Content |
|---|---|---|
| `vectors` | durable | rows × dimensions × float32, memory-mapped |
| `rows` | durable | external ID, LSN, tenant, payload |
| `columns` | durable | typed filter columns |
| `graph` | derived | HNSW links; rebuilt if missing or corrupt |
| `filters` | derived | bitmap and sorted-column indexes; rebuilt if missing or corrupt |

A **manifest** lists the live segments, their delete bitmaps and patch overlays, and the checkpoint
LSN. It is replaced by writing a new file, `fsync`, atomic rename and directory `fsync`.

### 4.3 Updates, patches and deletes

Each shard keeps an in-memory map from external ID to its current (segment, row). An upsert tombstones
the old row and adds a new one. A delete tombstones the row. A patch writes new attribute values into
the segment's **overlay**.

To filter a segment, the engine evaluates the immutable index, removes the patched rows, and evaluates
those rows directly from the overlay. When an overlay passes 10,000 rows, a background **fold** rewrites
only the column and filter files. The graph is not touched.

Before a shard returns results, it re-checks every candidate against current deletes and attributes
under a short read lock. This closes the race in which a dish is deleted or changed during a search,
and it backs R4 and R6. The shard fetches a few extra candidates to cover rows dropped here.

### 4.4 Compaction

Size-tiered, up to 1 million rows per segment, one job per node at a time. Compaction copies live rows,
builds a new graph and swaps the manifest. Under the swap lock it re-applies every delete and patch
that arrived while it ran, found through the location map. Without that step a deleted dish would come
back, so R4 has a dedicated test for it.

### 4.5 Snapshots and recovery

A snapshot is a manifest plus hard links to its immutable files, so it is quick and uses little space.
Recovery loads the manifest, checks checksums, rebuilds derived files if needed, and replays the log
after the checkpoint LSN. The log is kept until it is checkpointed **and** no follower needs it, up to
1 GB; beyond that, a slow follower receives a snapshot instead.

### 4.6 HNSW

Written from the paper: exponential level choice, greedy descent, best-first search with
`efConstruction`, the diversity heuristic for choosing neighbours, and pruning to M (2M on layer 0).
Defaults are M = 16, `efConstruction` = 200 and `efSearch` = 100, tuned per collection. Builds run in
parallel with per-node locks. A finished graph is a flat, read-only array, so searches take no locks.

**Distances.** Lower is always closer: `1 − cosine`, `−dot` and squared L2. Cosine vectors are
normalised on write, and a zero vector is rejected for cosine. Ties are broken by ID, which R5 needs.
All replicas must use the same distance code, because SIMD and pure Go can round differently; a node
reports its kernel when it joins and a mismatch is refused.

## 5. Filters and planner

Collections declare typed fields: `keyword`, `int`, `float`, `bool` and `geo`. Filters support `eq`,
`in`, `range`, `geo_radius`, `and`, `or` and `not`, with at most 32 conditions and 5 levels.
Unindexed payload can be returned but not filtered.

The planner works per segment, because the same filter can be rare in one and common in another:

| Estimated matches | Strategy | Reason |
|---|---|---|
| Few (rows × share² under 2,000: 14% of 100,000 rows, 4% of 1,000,000) | **Exact** scan of matching rows | Always correct, and cheaper than a graph walk that mostly meets non-matches |
| Some (more than that, up to 50%) | **Filtered** HNSW: walk through all nodes, return only matches | Keeps the graph connected; `efSearch` rises as matches get rarer |
| Most (over 50%) | **Post-filter** with oversampling | Lowest overhead |

The first threshold was measured (`RESULTS.md`). Comparing every match costs time in proportion to rows × share, and a
graph walk in proportion to 1 / share, so they cost the same where rows × share² is a constant.

Two safety nets: post-filtering that finds too few results retries once with more candidates, then uses
the exact path; and a filtered walk that exceeds its visit budget switches to exact. The response says
which strategy ran.

A real dish query (one city, open, under ₹200, within 5 km) usually matches well under 1%, so the exact
path will be common in practice.

## 6. Cluster

### 6.1 Metadata

`hashicorp/raft` with `raft-boltdb`, embedded in the first three nodes; more nodes join as non-voters.
Its state machine stores nodes, collections, shard placement, epochs, primaries and a map version.
Vectors never pass through this group. Nodes and API processes receive shard-map changes over a gRPC
stream, and every request carries its map version, so stale routing is rejected and refreshed.

Sharding is `xxhash64(id) mod shard_count`, fixed when the collection is created. Placement puts each
replica on a different node and balances replicas and primaries.

### 6.2 Replication

The metadata leader chooses the primary; the primary replicates its log directly. Each primary term has
an **epoch**, a number that only increases and is stored through Raft.

| Policy | Acknowledged when | Survives |
|---|---|---|
| `quorum` (default) | A majority of replicas have it on disk | Any one node (3 copies) |
| `primary` | The primary has it on disk | Only a primary restart; failover can lose recent writes |
| `all` | Every replica has it on disk | Any two nodes, but one slow replica blocks writes |

A write that misses its deadline returns `504` with `outcome: unknown`: it may still commit. Retrying is
safe because every operation is by ID.

### 6.3 Failover and fencing

1. Nodes send heartbeats every 500 ms. After 3 s of silence, the metadata leader marks a node down.
2. It commits epoch + 1 through Raft, with no primary yet.
3. It asks the replicas to accept the new epoch. Each one **stores the epoch on disk before replying**
   with its last (epoch, LSN), and from then on rejects the old epoch.
4. Once a **majority** has replied, the replica with the highest (epoch, LSN) becomes primary.
5. The new primary commits a no-op in its own epoch, which also commits any earlier entries, and then
   accepts writes. Entries from older epochs are never committed by counting copies alone.
6. Followers cut any log entries that differ and catch up.

**Why this is safe (R1, R3).** An acknowledged quorum write is on 2 of 3 replicas, and step 4 hears from
2 of 3, so at least one has the write. The same majority refuses the old epoch, so an isolated old
primary can no longer commit. This does not depend on clocks.

**The `primary` policy does need a clock,** because that primary acknowledges alone. It holds a 2 s
lease, renewed by a majority of its replicas, and stops writing when the lease ends. Promotion waits
until any old lease must have expired. Leases use monotonic time, and the wait includes a margin.

Budget: 3 s detection + up to 2 s for a new metadata leader if that node died too + about 1 s to promote
= **about 6 s** against a 10 s target. Searches recover sooner, because the coordinator tries another
replica as soon as a call fails.

### 6.4 Moving a shard

An administrator starts the move. The worker adds the new node as a learner that does not count towards
quorum, copies a snapshot at a limited rate, and lets it catch up on the log. Then it changes membership
**one step at a time**: add the new replica (3 → 4 members), commit an entry, remove the old one
(4 → 3). Swapping both at once is unsafe: majorities of {A,B,C} and {A,B,D} need not overlap.

A lost node is not replaced automatically. The cluster keeps serving with two copies, raises an alert,
and the operator uses the same procedure.

### 6.5 Reads

| Consistency | Behaviour |
|---|---|
| `bounded` (default) | Any replica that heard from the primary within 1 s |
| `session` | Client sends its write tokens; the replica must have reached those LSNs |
| `primary` | Primary with a valid lease only |

During a failover, no follower has heard from a primary for more than 1 s. `bounded` then uses the most
up-to-date replica that answers and marks the response `stale: true`, instead of failing. Such a reply
can miss the last writes acknowledged before the crash, including deletes, until the new primary is
ready. Callers that cannot accept this use `session` or `primary`, which fail instead.

Each shard gets one retry on another replica, sent on error or when the first call is slower than a set
delay. If no replica answers in time, `partial: allow` (the default) returns what exists with
`complete: false` and the missing shards. `partial: deny` returns `503`.

## 7. Data model

### 7.1 PostgreSQL

Row-level security applies to every tenant table. The application role does not own the tables and sets
`app.tenant_id` inside each transaction. IDs are UUIDv7. Times are UTC.

| Table | Key columns | Indexes | Retention |
|---|---|---|---|
| `tenants` | `id`, `name`, `status`, `auth_org_id`, quotas (vectors, collections, requests/s, concurrency) | PK; unique `auth_org_id` | Kept |
| `api_keys` | `id`, `tenant_id`, `prefix`, `key_hash`, `scopes`, `expires_at`, `revoked_at` | PK; unique `prefix`; (`tenant_id`, `id`) | Deleted 90 days after revocation |
| `collections` | `id`, `tenant_id`, `name`, dimensions, metric, model name and version, shards, replicas, ack policy, HNSW settings, `status` | PK; unique (`tenant_id`, `name`) | Deleted 7 days after removal |
| `collection_fields` | `collection_id`, `tenant_id`, `name`, `type`, `indexed` | PK (`collection_id`, `name`) | With the collection |
| `operations` | `id`, `tenant_id`, `kind`, `target`, `state`, `step`, `error` | PK; (`tenant_id`, `id`); partial on unfinished | 30 days after finishing |
| `outbox` | `id`, `tenant_id`, `topic`, `payload`, `created_at`, `sent_at` | PK; partial on `sent_at IS NULL` | 7 days after sending |
| `audit_log` | `id`, `tenant_id`, `actor`, `action`, `target`, `at` | PK (`at`, `id`); (`tenant_id`, `id`) | 90 days |

Only `audit_log` is partitioned (monthly), so old data is dropped as a whole partition. The others stay
small: they grow with tenants and administrative actions, not with searches or writes.

### 7.2 Redis

Rate-limit counters, concurrency slots and Asynq queues. All of it can be lost: the outbox is resent
from PostgreSQL if a job disappears.

### 7.3 Dish collection

| Field | Type | Notes |
|---|---|---|
| `city`, `diet` | keyword | |
| `price_paise` | int | ₹200 is 20000 |
| `rating` | float | 0 to 5 |
| `accepting_orders` | bool | Exceptions only; patched |
| `opens_min`, `closes_min` | int | Local minutes since midnight; `closes_min` passes 1,440 when open past midnight |
| `location` | geo | Used by `geo_radius` |
| name, restaurant | payload | Returned, not filtered |

## 8. Contracts

### 8.1 Public API

| Method and path | Purpose | Scope |
|---|---|---|
| `POST /api/v1/collections` | Create; returns `202` and an operation | admin |
| `GET /api/v1/collections`, `GET /api/v1/collections/{name}` | List (keyset), read | read |
| `DELETE /api/v1/collections/{name}` | Delete; returns `202` | admin |
| `POST /api/v1/collections/{name}/points` | Upsert up to 500 | write |
| `PATCH /api/v1/collections/{name}/points` | Patch attributes, up to 500 | write |
| `POST /api/v1/collections/{name}/points/delete` | Delete by ID, up to 500 | write |
| `GET /api/v1/collections/{name}/points/{id}` | Read one | read |
| `POST /api/v1/collections/{name}/search` | Vector search | read |
| `POST /api/v1/dishes/search` | Text search: embeds the text and builds the "open now" and "nearby" filters | read |
| `GET /api/v1/operations/{id}` | Follow a long operation | read |
| `GET /api/v1/admin/cluster` | Nodes, shard map, lag | operator |
| `POST /api/v1/admin/shard-moves` | Move a replica | operator |
| `POST /api/v1/admin/collections/{id}/snapshots`, `GET /api/v1/admin/operations/{id}` | Take a snapshot; follow it. Names are only unique within a tenant, so operators use IDs | operator |
| `GET /livez`, `GET /readyz` | Liveness, readiness | none |
| `GET /docs`, `GET /openapi.json` | API reference | none |

Metrics are served on a separate internal port. Batches report a result per item, because items go to
different shards and there is no transaction across them. Limits: 8 MB per request, `k` up to 100,
`efSearch` up to 1,000.

```json
{
  "results": [{"id": "dish_42", "distance": 0.18, "attributes": {"price_paise": 17900}}],
  "complete": false,
  "stale": false,
  "shards": {"total": 4, "answered": 3, "missing": [{"shard": 2, "reason": "deadline"}]},
  "plans": {"exact": 3, "filtered": 0, "post_filter": 0},
  "took_ms": 48
}
```

Writes and searches name their embedding model. A model or version different from the collection's is
rejected with `400`, so vectors from different models are never compared.

### 8.2 Internal gRPC

| Service | Methods |
|---|---|
| `ShardService` | `Write`, `Search`, `Get` |
| `ReplicationService` | `Append` (stream), `AcceptEpoch`, `FetchSnapshot` (stream) |
| `ClusterService` | `Join`, `Heartbeat`, `WatchShardMap` (stream), `ApplyChange` |

Every call has a deadline and a size limit, and carries tenant, epoch and map version where relevant.

### 8.3 Events

The outbox carries `collection.create.v1`, `collection.delete.v1`, `shard.move.v1` and
`snapshot.create.v1`. Each has an event ID, tenant ID, target ID and time. Delivery is at least once, so
handlers record their completed step in `operations` and skip finished steps.

### 8.4 Interfaces for parts that do not exist yet

| Interface | Local version | Later |
|---|---|---|
| `Embedder` | Deterministic fake; Ollama `all-minilm`, 384 dimensions (confirmed at start-up) | Embedding service |
| `CatalogueSource` | Synthetic dish generator | Restaurant catalogue events |
| `Authenticator` | Local token issuer, which refuses to start in production | Clerk; API keys for services |

Anthropic's documentation still says it offers no embedding model (checked 28 December 2026). No LLM is
used.

## 9. Rules: mechanism and proof

| Rule | Mechanism | Main test |
|---|---|---|
| R1 | Quorum on disk; election hears from a majority | `TestR1_*`: kill each node in turn during writes, compare with the acknowledged list |
| R2 | Checksums; torn tail cut | `TestR2_*`: cut the log at every byte of a record |
| R3 | Epoch stored by a majority before promotion | `TestR3_*`: isolate a primary that clients can still reach |
| R4 | Location map, final re-check, compaction re-applies deletes | `TestR4_*`: delete during compaction, then recover |
| R5 | One distance kernel; ties broken by ID | `TestR5_*`: random data, 1 shard against N |
| R6 | Final re-check against current attributes | `TestR6_*`: random filters with concurrent patches, every strategy |
| R7 | Tenant from identity; checked again by the node | `TestR7_*`: forged tenant in body, filter and headers |
| R8 | `complete` computed from the shard map, not from replies | `TestR8_*`: slow, dead and erroring shards |
| R9 | Validated at the API and again at the node | `TestR9_*`: wrong dimensions, NaN, ±Inf |

## 10. Failures

| What breaks | Detected by | System does | User sees |
|---|---|---|---|
| Primary's node dies | Missed heartbeats, 3 s | Elects a new primary | Writes fail for about 6 s; searches use other replicas and are marked `stale: true` |
| Follower dies | Append errors | Continues with 2 of 3; alert | Nothing |
| Two of three replicas die | No quorum | Refuses writes | Writes `503`; `bounded` reads continue, marked `stale: true` |
| Primary isolated | Lease ends; epoch refused | Old primary stops, new one elected | Brief write errors; no lost acknowledged write |
| Metadata group loses majority | No Raft leader | Current primaries keep working, because replicas renew leases; no failover | Nothing, until another failure |
| Slow shard | Deadline | Tries another replica, then returns partial | `complete: false`, or `503` if partial is denied |
| Follower lags | LSN and time since contact | Leaves `bounded` reads; log or snapshot catch-up | Nothing |
| Torn log tail | Checksum at start | Cuts and counts it | Nothing |
| Corrupt log or segment | Checksum | Replica refuses to serve; rebuilt from a peer | Nothing while others are healthy |
| Corrupt graph or filter file | Checksum | Rebuilds from vectors | Slower searches |
| Disk full or `fsync` error | Write error | Replica stops; a primary fails over | Brief write errors |
| Compaction falls behind | Segment count, queue length | Slows writes | `429` with `Retry-After` |
| Process killed or out of memory | Heartbeats | Restart and recover | As for a dead node |
| PostgreSQL down | Readiness, errors | Uses cached keys and collections, up to 6 minutes | Search and writes work; admin calls `503` |
| Redis down | Command errors | Each API process enforces its share of the limit in memory | Limits less exact; jobs delayed |
| Embedder down | Timeout | Text search fails; vector search works | `503` on dish search |

## 11. Security

```mermaid
flowchart LR
  subgraph untrusted[Untrusted]
    c[Client]
  end
  subgraph edge[API process]
    auth[Verify identity] --> authz[Scope and collection owner] --> filter[Add tenant filter]
  end
  subgraph internal[Cluster network: mutual TLS]
    node[Node checks tenant against the shard's owner]
  end
  c -->|trust boundary 1| auth
  filter -->|trust boundary 2| node
```

**Isolation.** Each collection belongs to one tenant and has its own shards and files. In addition,
every row stores its tenant and every node adds the tenant condition itself. A client filter is always
combined with AND. A `tenant_id` in a client filter that differs from the identity returns `403`.

| Threat | Protection |
|---|---|
| Forged tenant or wider filter | Tenant only from identity; node checks again (R7) |
| Missing `WHERE tenant_id` in SQL | Row-level security |
| Rogue node or direct node access | Mutual TLS; node ports are not published |
| Stolen API key | Stored as a hash; scopes, expiry, revocation |
| Local token issuer in production | Refuses to start |
| Oversized or malicious input | Size, `k`, filter and batch limits; fuzzed decoders |
| Noisy tenant | Per-tenant rate and concurrency limits, then `429` |
| Data leaking into logs | No vectors, query text, tokens or personal data are logged |

Vector-count quotas use totals reported by nodes every few seconds, so a tenant can briefly pass its
quota. This is a deliberate trade against a global counter on every write.

**Telemetry.** OpenTelemetry traces and Prometheus metrics. Main alerts: no primary, replica missing or
lagging, partial-result rate, p99, `fsync` latency, compaction backlog, corruption and disk space.

## 12. Main decisions

| # | Decision | Rejected alternative | Why |
|---|---|---|---|
| D1 | Primary-replica log, with epochs from a Raft metadata group | One `hashicorp/raft` group per shard | The brief asks for acknowledgement policies, which Raft does not offer. The cost is that our replication protocol must be proven correct |
| D2 | Patches never touch the graph | Every update is an upsert | 43 million updates a day would rebuild the corpus about 3 times |
| D3 | Opening hours evaluated at query time | An `open` flag | Avoids a 4,167/s write peak |
| D4 | Apply only after commit | Apply at once, undo after failover | No undo code; uncommitted writes are never visible |
| D5 | One graph per immutable segment | One mutable graph per shard | Simple recovery and lock-free search; costs more CPU per query |
| D6 | Each replica builds its own graph | Primary ships finished graphs | Only the log needs replicating; costs three builds |
| D7 | Hash sharding by ID | Sharding by city | Required, and avoids hot shards. City sharding would reduce fan-out, but city sizes are very uneven |
| D8 | One collection belongs to one tenant | Shared collections with a filter only | Stronger isolation; the filter remains as a second barrier |
| D9 | Echo **v5** | Echo v4, as in the boilerplate | v4 bug fixes end on 31 December 2026. Costs handler signature changes |
| D10 | SIMD, if profiling justifies it, as generated Go assembly with a pure Go fallback | `simd/archsimd` | Still behind `GOEXPERIMENT` in Go 1.27, with breaking changes |
| D11 | Redis failure falls back to per-process limits | Allow all, or block all | Protects nodes without turning a cache outage into a full one |
| D12 | Load generator in Go | k6 | Compares recall with exact results, and needs no installation |
| D13 | New Relic removed | Kept as an option | OpenTelemetry can export to it if wanted |

Main dependencies, latest stable on 28 December 2026: Echo v5.5.0, pgx v5.14.1, tern v2.4.3,
hashicorp/raft v1.8.0, raft-boltdb v2.4.2, grpc v1.86.0, protobuf v1.36.12, roaring v2.37.0,
asynq v0.26.0, go-redis v9.24.1, OpenTelemetry v1.48.0, client_golang v1.25.0, koanf v2.4.1,
zerolog v1.35.1, testify v1.12.1, testcontainers-go v0.45.0, Clerk SDK v2.12.0. Go 1.27.5 is installed.

## 13. When another index would be better

| Index | Better when |
|---|---|
| Exact (flat) | Small collections or very selective filters. Built, and used by the planner |
| IVF | Memory is tight, builds must be fast, and slightly lower recall is acceptable |
| Product quantisation | Vectors do not fit in RAM; candidates are re-ranked with full vectors |
| DiskANN | Hundreds of millions of vectors per node on fast SSDs, with a few ms of extra latency |
| GPU | Very large batches or constant rebuilding |

At 27.7 GB per copy, HNSW in RAM is affordable. At about ten times this size, quantisation comes first.

**Production topology (described, not built).** Six data nodes over three availability zones, with each
shard's replicas in different zones and one metadata voter per zone. Two or more API processes behind a
load balancer, managed PostgreSQL with a standby, and snapshots copied to object storage.

## 14. Boilerplate review

Reviewed at `ff3656a`; all twelve reported problems are present.

| # | Problem | Fix | Test |
|---|---|---|---|
| 1 | One shared request object per route | A factory creates one per request | Parallel requests under the race detector |
| 2 | Pool settings ignored | Applied to `pgxpool`. It has no "max idle" setting, so that becomes `MinConns` | Pool config test |
| 3 | Only `os.Interrupt` handled | SIGTERM too | Signal test on Linux |
| 4 | Database closed before workers stop | Stop intake, drain, close stores | Order test |
| 5 | Worker always starts with the API | Separate modes | Mode test |
| 6 | In-memory limit by IP | Redis, by tenant and user; fallback D11 | Two API instances share one limit |
| 7 | Redis sample address is a URL | `host:port`, checked at start | Config test |
| 8 | Migrations run at start | `vectordb migrate` | API refuses an old schema |
| 9 | Liveness mixed with readiness | `/livez` and `/readyz` | Stop PostgreSQL: live, not ready |
| 10 | Bind error text is split and indexed | Typed errors | Malformed bodies, fuzzed |
| 11 | 30 s write timeout cuts streams | No public endpoint streams; gRPC streams use their own deadlines | Snapshot longer than 30 s |
| 12 | Only New Relic | OpenTelemetry and Prometheus | Metrics test |

Other problems found while reading, also to be fixed:

- `extractValidationErrors` panics on any other error type, because of an unchecked type assertion.
- The user name in the database URL is not escaped, and the password uses query escaping, which turns a
  space into `+`. Both change the credentials.
- The user is added to the log context before authentication runs, so `user_id` is always empty there.
- A client's `X-Request-ID` is accepted without limits, which allows log injection.
- Full URIs are logged, so secrets in query strings would be stored.
- A failed start leaks the database pool.
- Test helpers sleep 2 s per attempt instead of waiting for readiness.
- The API page loads an unpinned script from a CDN. It will be pinned and served locally.
- The lint configuration enables linters that v2 merged into others (`gosimple`, `stylecheck`,
  `typecheck`), so it must be updated.

## 15. Diagram coverage

**Build** = as drawn. **Simplify** = built in a reduced form. **Skip** = not built.

| Diagram, panel | Status | Reason |
|---|---|---|
| 1 A Clients and SDKs | Simplify | HTTP API with OpenAPI; no SDKs |
| 1 A Embedding model | Simplify | Outside the engine; the dish endpoint calls it through an interface |
| 1 A API layer | Build | REST in public, gRPC inside |
| 1 B Coordinator | Build | A library in the API process |
| 1 B Storage is not index | Build | Derived files can be rebuilt |
| 1 C Data layer: log, memtable, segments | Build | |
| 1 C Index type per collection | Simplify | HNSW and exact only |
| 1 C Object storage | Skip | Local disk; described for production |
| 1 D Metadata, membership, replicas | Build | |
| 1 E Write path, 1 F Read path | Build | |
| 2 Layers and greedy search | Build | |
| 2 D Search steps, why approximate | Build | Recall is measured |
| 3 A Collection, shards, nodes | Build | Range and ring placement skipped: hash is required |
| 3 A Placement | Build | 3 nodes locally instead of 4 |
| 3 B Log stream and acks | Simplify | Followers acknowledge when durable, not when applied; see below |
| 3 B Ack policies, failover, fencing | Build | |
| 3 B Read routing | Build | Three consistency levels; quorum reads skipped, `primary` covers the need |
| 3 B Health and catch-up | Build | |
| 4 A Query input | Build | |
| 4 A `access_level` added by server | Skip | Dishes have no access levels; the tenant condition is built |
| 4 B Pre-, post- and filter-aware | Build | Pre-filtering is the exact scan of matching rows |
| 4 B Filter-specific extra links | Skip | Not needed if the exact path covers rare filters |
| 4 C Example, metric note | Build | Becomes a test case |
| 5 A Write path in a shard | Build | |
| 5 B Segment anatomy | Build | Plus the patch overlay |
| 5 C Search in a shard | Build | |
| 5 D Deletes and updates | Simplify | Graph repaired only by compaction |
| 5 E Snapshots, 5 F Durable or rebuildable | Build | |
| 6 A Data to vectors | Simplify | Text only, no images |
| 6 B Metrics and normalisation | Build | |
| 6 C Exact, approximate, recall | Build | |
| 7 A Insertion and memory | Build | |
| 7 B Three settings, recall curve | Build | Curve comes from our measurements |
| 7 C Flat and HNSW | Build | |
| 7 C IVF, DiskANN, quantisation | Skip | Out of scope; section 13 |
| 8 A Scatter and gather, partial results | Build | |
| 8 A Adaptive over-fetch | Simplify | One retry, then exact |
| 8 B Node and replica failure, lag, partition, recovery | Build | |
| 8 B Re-replication, rebalancing | Simplify | Manual, using shard moves |
| 8 B Relocation, index rebuild | Build | |
| 8 C Adding nodes, hot shards | Simplify | Manual moves; no splitting |
| 8 C Slowest-shard latency | Build | Measured |
| 9 A Selectivity planner, retry | Build | |
| 9 A `efSearch`, oversampling, merge | Build | |
| 9 A Timeouts, concurrency, field indexes | Build | |
| 9 B Authenticate, authorise, tenant filter | Build | |
| 9 B Isolation models | Simplify | Collection per tenant; no dedicated clusters |
| 9 B Document permissions | Skip | The dish catalogue has no per-user visibility |

**Where the design differs from the diagrams**

- 768 dimensions in the diagrams, 384 here, as the prompt requires.
- In 3 B, replicas acknowledge the LSN they *applied*. Here they acknowledge what is *durable*, and
  apply only after commit. Otherwise an uncommitted write could be visible and then disappear.
- In 8 A, the shard timeout is 200 ms. The 50 ms p99 target needs a shorter default.

## 16. Milestones

| # | Delivers | Finished when |
|---|---|---|
| 1 Index | Distances, exact search, HNSW, benchmarks | Recall@10 ≥ 0.95 on clustered test data; section 2.3 updated with real costs |
| 2 Storage | Log, segments, patches, recovery, compaction, snapshots | R2, R4, R9 pass; decoders fuzzed |
| 3 Service | Corrected boilerplate, API, filters, planner, tenants | R6, R7 pass; all fixes in section 14 tested |
| 4 Cluster | Metadata, shards, coordinator, partial results | R5, R8 pass on three nodes |
| 5 Replication | Policies, catch-up, failover, moves | R1, R3 pass under kills and partitions |
| 6 Proof | Failure and load tests, runbook, README, demo | The "Done means" list is complete |

**Test data.** Uniform random vectors in 384 dimensions have almost no structure and give misleading
recall. Load tests use clustered synthetic vectors, and SIFT1M is the public comparison against hnswlib.

**Replication tests** run many random schedules of crashes, delays and partitions on a simulated network
and clock, with a printed seed so any failure can be replayed. Real-process tests come on top.

## 17. Open questions

1. **Copies in the load test.** "2 replicas" could mean two copies or a primary plus two. This design
   assumes a primary plus two (three copies). With two copies, a quorum is both of them, so losing a
   node would stop writes and the failover demo could not work.
2. **Load-test size.** 500,000 vectors with three copies is planned, because of memory (section 2.5).
