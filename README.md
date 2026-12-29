# Distributed Vector Search

A distributed vector database in Go, built from the storage up: its own write-ahead log, segment files, HNSW
index, filters, replication and failover. No vector database or HNSW library is used.

**The problem.** Someone types "something light and spicy under ₹200". The right answer is a dish whose meaning is
close, *and* that costs less than ₹200, *and* whose restaurant is nearby and open now. With millions of dishes, prices
that change all day and machines that fail, this needs approximate search, exact filters, fast updates and copies
of the data at the same time.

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

Each node also belongs to a Raft group (`hashicorp/raft`) that agrees on who holds and who leads each shard.
PostgreSQL never stores vectors.

## Quick start

You need Docker with about 7 GB of memory for its virtual machine. All ports are on `127.0.0.1`.

```sh
docker compose up -d --build --wait api worker
docker compose run --rm seed            # a demo tenant and 20,000 synthetic dishes; prints an API key
```

```sh
curl -s localhost:19200/api/v1/dishes/search -H "Authorization: Bearer <key>" -H 'Content-Type: application/json' \
  -d '{"query":"spicy biryani","city":"chennai","max_price_paise":30000,"include_closed":true,"k":3}'
```

The API is documented at <http://localhost:19200/docs>. By default a deterministic fake turns text into vectors, so it
matches words, not meanings. For real embeddings, run [Ollama](https://ollama.com) and set
`VECTORDB_EMBEDDING__PROVIDER=ollama` with its URL, model and dimensions for `api` and `seed`.

**The failover demo** kills a primary while clients write, and then checks every acknowledged write. It needs Go 1.27:

```sh
cd apps/backend && go run ./cmd/demo -compose ../../docker-compose.yml     # or: task demo
```

## What it guarantees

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

Each rule has tests with its number in their names; [docs/PROGRESS.md](docs/PROGRESS.md) lists them.

## Main decisions

- **One graph per immutable segment.** New rows go to a log and a small in-memory table that is searched exactly.
  Full tables become segments, each with its own graph, and compaction merges them. Searches need no locks and
  recovery is simple. The price is that a search visits several graphs.
- **Changing a price does not touch the graph.** Attributes are patched next to the segment. Only a new vector costs
  index work.
- **Raft decides who leads; the leader copies its own log.** Consensus comes from a proven library. The replication
  protocol is our own, because it offers `quorum`, `primary` and `all` acknowledgement. A simulator therefore runs
  it through thousands of random crashes and partitions.
- **The planner picks a strategy for each segment.** Few matches: compare them all. Many: search the graph and
  filter. In between: walk the graph and keep matches.
- **Reads say what they are.** `stale: true` if replicas may be behind, `complete: false` with the missing shards if
  some did not answer.

[docs/DESIGN.md](docs/DESIGN.md) has the arithmetic, all decisions with the rejected alternatives, and the failure table.

## Measured results

One laptop runs all nodes and the load generator, so this is **not** the throughput of a real cluster.

| | |
|---|---|
| Killing a primary during writes, twice | 10,105 acknowledged writes, 0 lost; new primary after 3.8 s |
| 100,000 vectors, three copies, `ef_search` 100 | recall@10 1.000 |
| Search p99 at 100 searches/s | 14 ms; 34 ms with 500 updates/s |
| Highest search rate | 370 to 525 searches/s |
| SIFT1M, `ef` 100, index alone | recall@10 0.983, the same as hnswlib; 11% fewer searches/s |
| Loading 500,000 vectors, three copies | 1,034 vectors/s |

With 500,000 vectors the recall is as high, but the copies do not fit into this laptop's memory, so the **latency at that size is
not known**.

[docs/RESULTS.md](docs/RESULTS.md) has the commands, the conditions, graphs, and what has not been measured.

## Known limits

- All vectors stay in memory, in full precision. There is no quantisation and no disk index.
  If they do not fit, searches become very slow.
- The number of shards is fixed when a collection is created.
- A lost node is not replaced by itself; an operator [moves its shards](docs/RUNBOOK.md#move-a-shard).
- After a failover, primaries are not moved back to balance the load.
- Snapshots stay on the node's disk, and restoring one into a running cluster is not automated.
- Text search depends on the embedding model. The default fake knows words only.
- It has run on one laptop, not on separate machines or for days.

## Development

```sh
cd apps/backend
task check              # format, vet, lint, build, unit tests, vulnerabilities
task test:integration   # real PostgreSQL and Redis
task test:failure       # kills, partitions, broken disks, damaged files
task test:race
```

| Path | Content |
|---|---|
| `apps/backend/internal/engine` | Distances, HNSW, log, segments, filters, planner. No network |
| `apps/backend/internal/cluster` | Metadata, replication, node, coordinator |
| `apps/backend/internal/{handler,service,repository,…}` | API and control plane |
| `apps/backend/cmd` | `vectordb` and the tools `demo`, `loadtest`, `annbench` |
| `docs` | Design, progress, results, runbook |

## Credits

- The list of topics to cover comes from a set of vector database diagrams by Akshay Shinde
  (@ConsciousRide). They are not included here; all diagrams in this repository are our own.
- The API layer started from [go-boilerplate](https://github.com/sriniously/go-boilerplate) (MIT, see
  `apps/backend/LICENSE-boilerplate`).
- HNSW: Malkov and Yashunin, [arXiv:1603.09320](https://arxiv.org/abs/1603.09320).
