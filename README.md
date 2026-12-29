# Distributed Vector Search

A distributed vector database written in Go, built from the storage up: its own write-ahead log, segment files, HNSW index,
filter planner, replication and failover. No vector database or HNSW library is used. It stores every vector on three nodes,
survives the loss of any one of them, and says so when an answer is stale or incomplete.

**Contents:** [Problem](#-the-problem) · [Architecture](#-system-architecture--design) · [Metrics](#-performance-benchmarks--results) ·
[Trade-offs](#-engineering-trade-offs) · [Guarantees](#-what-it-guarantees) · [Quick start](#-prerequisites--quick-start) ·
[API](#-api) · [Testing](#-testing--load-testing) · [Limits](#-known-limits)

## 🎯 The Problem

Someone types **"something light and spicy under ₹200"**. It sounds like one database query. It is four problems at once:

| The user expects | What that needs |
|---|---|
| Dishes that *mean* the same, not only the same words | Nearest-neighbour search over 384-dimensional vectors |
| Under ₹200, nearby, open now | Exact filters combined with approximate search |
| Today's price, not yesterday's | Hundreds of updates per second without rebuilding the index |
| An answer when a machine has just died | Copies of the data, and a safe way to choose a new leader |

### Working out the size first

The design started with arithmetic for a target of 250,000 restaurants × 60 dishes = **15 million vectors**. These are estimates, not measurements:

| Question | Calculation | What it decided |
|---|---|---|
| Does it fit into memory? | 1,847 B per dish × 15 M = 27.7 GB, or **83 GB** with three copies | Yes, on six 32 GB nodes. No compression in version 1 |
| Can 500 updates/s be full re-inserts? | 43 M a day = **2.9 × the whole corpus, every day** | No. Price changes must not touch the index ([#2](#trade-off-2-patches-never-touch-the-index)) |
| Can "open now" be a stored flag? | All restaurants opening within one hour = **4,167 writes/s** | No. Compute it when searching ([#3](#trade-off-3-open-now-is-computed-not-stored)) |
| Is plain Go fast enough? | 51 busy cores at 3,000 searches/s, against 24 with SIMD | Probably not. Measure it, then write assembly |

### Alternatives considered

| Index | Better when | Why not here |
|---|---|---|
| Brute force | Little data, or filters that match very little | **Used too**: the planner chooses it whenever it is cheaper |
| **HNSW** | The vectors fit into memory and recall matters | **Chosen** |
| IVF | Memory is tight and lower recall is fine | 28 GB per copy is affordable |
| Product quantisation | Vectors do not fit into memory | First choice at about 10 × this size |
| DiskANN | Hundreds of millions of vectors per node | Adds disk latency that this size does not need |

## 🏗 System Architecture & Design

### High-Level Overview

```mermaid
flowchart LR
  client[Client] --> api
  subgraph control[Stateless]
    api[API and coordinator]
    worker[Worker]
  end
  api --> pg[(PostgreSQL<br/>tenants, keys,<br/>collections, outbox)]
  worker --> pg
  api --> redis[(Redis<br/>rate limits, job queue)]
  worker --> redis
  subgraph cluster[Data nodes, mutual TLS]
    direction TB
    n1[Node 1<br/>shard 0 primary]
    n2[Node 2<br/>shard 0 follower]
    n3[Node 3<br/>shard 0 follower]
    n1 -->|log records| n2
    n1 -->|log records| n3
  end
  api -->|search: one replica of every shard| cluster
  api -->|write: the shard's primary| cluster
```

The nodes also form a Raft group that agrees on who holds and who leads each shard. Vectors never pass through it.

### ✍️ Write Path

A write is confirmed only when two of three nodes have it **on disk**.

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant A as API
  participant P as Shard primary
  participant F as Two followers
  C->>A: upsert (id, vector, attributes)
  A->>A: check identity, limits, dimensions, NaN
  A->>P: write
  P->>P: check that it still leads
  par at the same time
    P->>P: append to log, fsync
  and
    P->>F: append
    F->>F: append to log, fsync
    F-->>P: stored
  end
  P->>P: 2 of 3 have it, so commit and make it searchable
  P-->>A: done
  A-->>C: 200 and a consistency token
```

### 🔍 Search Path

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant A as API
  participant S as One replica of each shard
  C->>A: search (text or vector, filter, k)
  A->>A: add the tenant filter from the verified identity
  par every shard, with a deadline
    A->>S: search
    S->>S: choose a strategy for each segment
    S->>S: check deletes and filter again
    S-->>A: best k of this shard
  end
  Note over A,S: slow or failed? Ask another replica once
  A->>A: merge by distance
  A-->>C: results, and whether they are complete and fresh
```

### 🧱 Storage Engine Deep Dive

```mermaid
flowchart LR
  w[Write] --> log[(Log<br/>checksums, group commit)]
  log --> mem[Memtable<br/>up to 4,096 rows,<br/>searched exactly]
  mem -->|full| s1[Segment<br/>vectors + HNSW graph]
  s1 -->|merge| s2[Larger segment]
  patch[Price change] --> over[Overlay<br/>beside the segment]
  over -.->|graph untouched| s1
```

### 💥 Failover Deep Dive

```mermaid
sequenceDiagram
  autonumber
  participant O as Old primary
  participant M as Metadata leader (Raft)
  participant R as Remaining replicas
  O--xM: heartbeats stop
  M->>M: 3 s of silence, so raise the epoch
  M->>R: accept the new epoch
  R->>R: store the epoch on disk
  R-->>M: my last log position
  M->>R: the longest log becomes primary
  Note over O,R: If the old primary returns, a majority refuses its old epoch
```

An acknowledged write is on two of three nodes, and an election hears from two of three. At least one node is in both groups, so
the new primary always has the write.

### 🗄️ Data Design

| Store | Holds | If it is lost |
|---|---|---|
| **Data nodes** | Vectors, attributes, logs, indexes | Survives any one node |
| **PostgreSQL** | `tenants`, `api_keys`, `collections`, `collection_fields`, `operations`, `outbox`, `audit_log`, with row-level security | Searches continue from a cache for up to 6 minutes |
| **Redis** | Rate limits, job queue | Nothing important: jobs are sent again from the outbox |

## 📊 Performance Benchmarks & Results

> **How to read these numbers.** One laptop (Ryzen 7 6800H, 15.9 GB RAM) ran all three nodes, the databases *and* the load generator, next
> to other projects. They show how the system behaves, not what a real cluster can do. Every number comes from a saved run in
> [docs/RESULTS.md](docs/RESULTS.md), with its command and conditions.

### Before and After: What the Measurements Changed

| Component | Problem that was found | Before | After | Improvement |
|---|---|---|---|---|
| **Distance function** | 71% of CPU time was in plain Go code | 102–107 ns | **18–19 ns** (AVX2 assembly) | **5.6x faster** |
| **Same, vectors read from memory** | Memory speed limits it, not arithmetic | 148–168 ns | **64–73 ns** | **2.3x faster** |
| **Filter matching 2% of 250,000** | The planner used the graph where comparing is cheaper | 21.5 ms | **0.55 ms** | **39x faster** |
| **Filter matching 5% of 250,000** | Same | 7.0 ms | **1.8 ms** | **3.9x faster** |
| **Metadata leader lost during a load** | Raft's 500 ms lease is too short for a busy machine | 6 times | **0 times** | See the note |

*Note:* the laptop was also less busy in the second load, so the new timeout may not deserve all of the credit.

### Reliability: Killing the Primary While Clients Write

| Reliability metric | Run 1 | Run 2 (clean clone) |
|---|---|---|
| **Acknowledged writes** | 4,408 | 5,697 |
| **Acknowledged writes lost** | **0** | **0** |
| **New primary after the kill** | 3.8 s | 3.8 s |
| **Longest pause for writes** | 3.3 s | 3.2 s |
| **Searches during the failover** | 537, **0 failed** | 618, **0 failed** |
| **Searches honestly marked stale** | 114 | 135 |
| **Restarted node caught up after** | 2.8 s | 3.1 s |
| **recall@10 before → after** | 1.0000 → 1.0000 | 1.0000 → 1.0000 |

### Search Latency (100,000 vectors × 384 dimensions, 4 shards × 3 copies)

| Latency metric | 100 searches/s | + 500 updates/s |
|---|---|---|
| **p50** | 6.2 ms | 6.7 ms |
| **p95** | 9.2 ms | 12.9 ms |
| **p99** | **14.5 ms** | **33.6 ms** |
| **Errors** | 0 | 0 |

### Load Phases: Where It Reaches Its Limit

| Clients | Searches/s | p50 | p99 | p99 under 50 ms? |
|---|---|---|---|---|
| 1 | 137 | 6.6 ms | 20.0 ms | ✅ |
| 4 | 299 | 12.6 ms | 25.3 ms | ✅ |
| 16 | **370** | 41.4 ms | 86.7 ms | ❌ |
| 32 | 334 | 93.2 ms | 182.8 ms | ❌ |

Repeated runs peaked between 370 and 525 searches/s.

### Search Quality

![Recall and latency by ef_search](docs/results/recall.svg)

| SIFT1M: 1,000,000 public vectors, `ef` 100 | This project | hnswlib 0.9.0 (C++) |
|---|---|---|
| **recall@10** | **0.983** | 0.983 |
| **Searches/s, one thread** | 2,044 | 2,295 |
| **Index build, 8 threads** | 171 s | 180 s |

The index finds the same neighbours as an established library, with 11% fewer searches per second. These speeds are approximate: the laptop
was on battery.

### Filter Strategies

![Latency by strategy and share of matching items](docs/results/filters.svg)

No strategy is always best, so the planner decides for every segment. The switching point was **measured, not guessed**: comparing
every match is cheaper while `rows × share² < 2,000`. That held for segments of 30,000, 100,000 and 250,000 vectors.

### What Did Not Work

| Attempt | What happened | What it taught |
|---|---|---|
| **500,000 vectors, three copies, on this laptop** | Loaded at 1,034/s with recall of 0.994 or better, but at 100 searches/s **almost all searches failed** | Up to 200,000 major page faults a minute: the vectors did not fit into memory. A node needs RAM for all of its vectors. Latency at this size is **unknown** |
| **Limiting index builds to half of the CPUs** | The metadata leader was still lost 6 times | The first diagnosis was incomplete; the lease timeout was the next suspect |
| **Software prefetching in HNSW** | No measurable gain | Removed. Code that does not help only costs |

## 🔧 Engineering Trade-offs

### **Trade-Off #1: One Graph per Immutable Segment**

**Decision**: Many read-only graphs instead of one large graph that changes.

**Reasoning**:
- **Searches need no locks**, because a finished graph never changes
- **Recovery is simple**: a segment is either complete or ignored, and a damaged graph is built again from its vectors
- New rows are searchable at once from the memtable

**Trade-offs**:
- A search visits several graphs, which costs CPU
- Compaction rewrites data in the background

---

### **Trade-Off #2: Patches Never Touch the Index**

**Decision**: A price change is stored beside the segment. Only a new vector costs index work.

**Reasoning**:
- A price does not change what a dish *means*, so its vector stays the same
- By calculation, a patch writes about 120 B to the log, and a full upsert about 1,750 B

**Trade-offs**:
- Every filter must also look at the overlay
- A background job folds large overlays back into the columns

---

### **Trade-Off #3: "Open Now" Is Computed, Not Stored**

**Decision**: Store opening and closing minutes, and compare them with the clock when searching.

**Reasoning**:
- A stored flag would cause thousands of writes per second at every opening time, with no new information
- Only exceptions, such as a kitchen that closes early, need a write

**Trade-offs**:
- Filters are a little more complex, and hours after midnight need care

---

### **Trade-Off #4: Raft for Decisions, an Own Log for Data**

**Decision**: `hashicorp/raft` decides *who leads*. The leader then copies its own log.

**Reasoning**:
- **Consensus is easy to get wrong**, so it comes from a proven library
- Collections can choose `quorum`, `primary` or `all` acknowledgement, which Raft does not offer

**Trade-offs**:
- The replication protocol must be proven correct. A simulator runs it through random crashes, partitions, lost disks and delays, and all
  16 bugs that were planted on purpose in it are caught by the tests

---

### **Trade-Off #5: Epochs Stop an Old Primary**

**Decision**: Every primary has a number that only grows. A majority must store the new number before the new primary starts.

**Reasoning**:
- A primary that is cut off does not know that it was replaced. Its followers do, and refuse its writes
- With `quorum`, safety does **not** depend on clocks

**Trade-offs**:
- Writes to that shard pause for a few seconds during a failover (3.2 to 3.3 s measured)

---

### **Trade-Off #6: The Planner Chooses for Every Segment**

**Decision**: Compare all matches, walk the graph with the filter, or filter afterwards, depending on how many rows match.

```go
// Comparing costs rows × share. A graph walk costs 1 / share. They meet where rows × share² is constant.
case fraction*fraction*float64(rows) < t.ExactCost:
    return Exact
```

**Reasoning**:
- The cost of comparing grows with the number of matches, and the cost of the graph with their rarity
- The same filter can be rare in one segment and common in the next

**Trade-offs**:
- Depends on a good estimate, so a graph walk that takes too long falls back to comparing
- The constant was not tested above 250,000 vectors per segment

---

### **Trade-Off #7: Honest Answers Instead of Errors**

**Decision**: If a shard does not answer, return the rest with `complete: false` and name what is missing.

**Reasoning**:
- For a hungry user, dishes from three of four shards are better than an error page
- During both failover runs, **no search failed**

**Trade-offs**:
- Clients must look at the flags. Those that cannot accept gaps send `partial: deny` and get an error instead

---

### **Trade-Off #8: PostgreSQL and Redis Only for Control**

**Decision**: Vectors never enter PostgreSQL, and Redis holds only what can be lost.

**Reasoning**:
- Searches survive a PostgreSQL outage, because keys and collections are cached
- The outbox makes sure that a job is not lost between the database and the queue

**Trade-offs**:
- A revoked key can work for up to 60 s, and for up to 6 minutes during an outage

---

### **Trade-Off #9: The Tenant Is Checked Twice**

**Decision**: The API takes the tenant from the verified identity, never from the request. The data node checks it again.

**Reasoning**:
- One forgotten check must not expose another customer's data
- PostgreSQL adds a third barrier with row-level security

**Trade-offs**:
- Every row stores its tenant, and every search carries one more condition

## ✅ What It Guarantees

| | Rule |
|---|---|
| R1 | A quorum-acknowledged write survives the loss of any one node |
| R2 | After a crash at any byte of a log write, every acknowledged record is recovered |
| R3 | A shard has at most one primary that can commit |
| R4 | A deleted or replaced vector does not come back |
| R5 | Exact search over many shards equals exact search on one node |
| R6 | A filtered search never returns an item that does not match |
| R7 | The tenant comes from the verified identity, and the nodes check it again |
| R8 | Incomplete results are always marked |
| R9 | Vectors of the wrong length, NaN and infinity are rejected |

Each rule has tests with its number in their names, such as `TestR1_AcknowledgedWritesSurviveEveryNode`.
[docs/PROGRESS.md](docs/PROGRESS.md) lists them.

## 🚀 Features & Technology Stack

- **Search:** HNSW and exact, cosine, dot product and L2, filters on text, numbers, booleans and distance on the map
- **Storage:** checksummed log, group commit, segments, compaction, snapshots, crash recovery
- **Cluster:** three copies, automatic failover, shard moves without downtime, a second try on another replica
- **Service:** API keys and tokens, tenants, rate limits, background jobs, OpenAPI page

| Part | Technology |
|---|---|
| Language | Go 1.27, with Go assembly for AVX2 |
| API | Echo v5, PostgreSQL with pgx, Redis with Asynq |
| Cluster | gRPC with mutual TLS, `hashicorp/raft` |
| Operations | Docker Compose, Prometheus, OpenTelemetry with Jaeger |

## 📋 Prerequisites & Quick Start

You need Docker with about 7 GB of memory for its virtual machine. All ports are on `127.0.0.1`.

```sh
# 1. Start three nodes, the API, the worker and the databases
docker compose up -d --build --wait api worker

# 2. Create a demo tenant with 20,000 synthetic dishes. This prints an API key
docker compose run --rm seed

# 3. Search
curl -s localhost:19200/api/v1/dishes/search -H "Authorization: Bearer <key>" -H 'Content-Type: application/json' \
  -d '{"query":"spicy biryani","city":"chennai","max_price_paise":30000,"include_closed":true,"k":3}'
```

By default a deterministic fake turns text into vectors, so it matches words, not meanings. For real embeddings, run
[Ollama](https://ollama.com) and set `VECTORDB_EMBEDDING__PROVIDER=ollama` with its URL, model and dimensions for `api` and `seed`.

**Watch a failover.** This kills a primary while clients write, and then checks every acknowledged write. It needs Go 1.27:

```sh
cd apps/backend && go run ./cmd/demo -compose ../../docker-compose.yml     # or: task demo
```

## 🔌 API

The full reference is at <http://localhost:19200/docs> while the system runs. A test checks that it matches the routes.

| Method and path | Purpose |
|---|---|
| `POST /api/v1/dishes/search` | Search dishes by text, price, city, distance and opening hours |
| `POST /api/v1/collections` | Create a collection |
| `POST /api/v1/collections/{name}/points` | Insert or replace up to 500 vectors |
| `PATCH /api/v1/collections/{name}/points` | Change attributes without touching the index |
| `POST /api/v1/collections/{name}/points/delete` | Delete by ID |
| `POST /api/v1/collections/{name}/search` | Search by vector and filter |
| `GET /api/v1/admin/cluster` | Nodes, shards, primaries and lag |
| `POST /api/v1/admin/shard-moves` | Move a copy of a shard to another node |

Every search says how far it can be trusted:

```json
{
  "results": [{"id": "dish-42", "distance": 0.18, "attributes": {"price_paise": 17900}}],
  "complete": false,
  "stale": false,
  "shards": {"total": 4, "answered": 3, "missing": [{"shard": 2, "reason": "deadline"}]}
}
```

## 🧪 Testing & Load Testing

```sh
cd apps/backend
task check              # format, vet, lint, build, unit tests, vulnerabilities
task test:integration   # real PostgreSQL and Redis
task test:failure       # kills, partitions, broken disks, damaged files
task test:race          # data races
```

| Kind | What it proves |
|---|---|
| **Crash tests** | The log is cut at *every byte*, and no acknowledged record is missing |
| **Simulation** | 200 random runs for each acknowledgement policy, with crashes, partitions, lost disks and delays |
| **Real processes** | Nodes are killed while clients write |
| **Fuzzing** | Damaged files and requests never crash a decoder (8 targets) |
| **Planted bugs** | Safety code was broken on purpose. The tests catch all of these changes |

The load generator has the modes `load`, `recall`, `filters`, `updates` and `peak`. It needs an API key with the `admin` scope in a file:

```sh
go run ./cmd/loadtest load   -collection bench -count 100000 -key-file key.txt
go run ./cmd/loadtest recall -collection bench -count 100000 -key-file key.txt
```

## 📁 Project Structure

```
apps/backend/
├── cmd/
│   ├── vectordb/          # One binary: api, worker, node, migrate, seed, ...
│   ├── demo/              # The failover demo
│   ├── loadtest/          # Load generator
│   └── annbench/          # Benchmarks of the index alone
├── internal/
│   ├── engine/            # Distances, HNSW, log, segments, filters, planner. No network
│   ├── cluster/           # Raft metadata, replication, node, coordinator
│   └── handler, service, repository, ...   # API and control plane
└── proto/                 # gRPC definitions
docs/                      # Design, results, runbook, progress
```

## 📈 Monitoring & Security

- **Monitoring:** `docker compose --profile observability up -d` starts Prometheus on port 19201 and Jaeger on 19202. There are ten alerts,
  each with a section in [docs/RUNBOOK.md](docs/RUNBOOK.md)
- **Security:** mutual TLS between nodes, API keys stored only as hashes, scopes, rate limits, row-level security, and an audit log. Secrets, query text and
  vectors are never logged

## 🚧 Known Limits

- All vectors stay in memory, uncompressed. If they do not fit, searches become very slow or fail
- The number of shards is fixed when a collection is created
- A lost node is not replaced by itself; an operator [moves its shards](docs/RUNBOOK.md#move-a-shard)
- After a failover, primaries are not moved back to balance the load
- Restoring a snapshot into a running cluster is not automated
- It has run on one laptop, not on separate machines or for days

## 📚 Documents

| Document | Content |
|---|---|
| [DESIGN.md](docs/DESIGN.md) | Capacity arithmetic, all decisions with rejected alternatives, failure table |
| [RESULTS.md](docs/RESULTS.md) | Every measurement with its command and conditions |
| [RUNBOOK.md](docs/RUNBOOK.md) | What to do for each alert |
| [PROGRESS.md](docs/PROGRESS.md) | Tests for each rule, and what is still open |

## 🙏 Acknowledgments

- HNSW: Malkov and Yashunin, [arXiv:1603.09320](https://arxiv.org/abs/1603.09320)
- The list of topics to cover comes from a set of vector database diagrams by Akshay Shinde (@ConsciousRide). They are not included here; all
  diagrams in this repository are our own
- The API layer started from [go-boilerplate](https://github.com/sriniously/go-boilerplate) (MIT, see `apps/backend/LICENSE-boilerplate`)
