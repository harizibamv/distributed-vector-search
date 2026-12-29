# Distributed Vector Search

A distributed vector database in Go, with its own storage engine and HNSW index. `PROMPT.md` is the
brief, `docs/DESIGN.md` is the design, and `docs/PROGRESS.md` (from milestone 1) is the current state.

**Status: the design is approved. Milestones and their state are in `docs/PROGRESS.md`.**

## Commands

Run them in `apps/backend`.

| Command | Does |
|---|---|
| `task check` | gofmt, vet, golangci-lint, build, unit tests, govulncheck |
| `task test:integration` | Tests against real PostgreSQL and Redis (needs Docker) |
| `task test:race` | Tests with the race detector |
| `task test:failure` | Kill, partition and corruption tests |
| `task proto` | Regenerate gRPC code |
| `task up` / `task down` | Start / stop the local cluster |
| `task seed` | Demo tenant with 20,000 dishes |
| `task demo` | Failover demo on the local cluster |
| `task graphs` | Draw the graphs of `docs/RESULTS.md` again |

## Layout (`apps/backend`)

- `cmd/vectordb`: one binary with modes `api`, `worker`, `node`, `migrate`, `certs`, `tenant`, `token`, `seed`, `healthcheck`
- `cmd/{demo,loadtest,annbench}`: tools; `bench/hnswlib` is only for comparison
- `internal/engine/`: distance, hnsw, topk, wal, schema, filter, planner, blockfile, shard (memtable, segments). No network or SQL
- `internal/cluster/`: metadata (Raft state machine), replication (`Core` is the pure protocol), rpc, node, coordinator, clustertest
- `internal/{config,database,errs,handler,middleware,model,repository,router,server,service,sqlerr,validation,lib,testing}`: API and control plane
- `proto/`: gRPC definitions

## Rules that must always hold

Each has tests named `TestR<n>_...`. Never weaken, skip or delete one.

- **R1** A quorum-acknowledged write survives the loss of any one node.
- **R2** After a crash at any byte of a log write, recovery keeps every acknowledged record and drops a torn one.
- **R3** At most one primary can commit for a shard; an old primary is fenced.
- **R4** A deleted or replaced vector is never returned once its delete is acknowledged and visible, including after compaction and recovery.
- **R5** Exact distributed search equals exact search on one node.
- **R6** A filtered search never returns a non-matching item.
- **R7** The tenant filter comes from the verified identity; a client cannot replace or widen it.
- **R8** Incomplete results are always marked incomplete.
- **R9** Vectors with wrong dimensions, NaN or infinite values are rejected.

## Conventions

- Handlers are thin, services hold business rules, repositories hold SQL.
- `tenant_id` and `user_id` come from the identity, never from the body. PostgreSQL also uses row-level security.
- PostgreSQL never stores vectors. Redis holds only data that can be lost.
- Use the outbox when a state change must trigger work. Job handlers are idempotent.
- Every network call has a timeout. Every queue, pool, retry and payload has a limit.
- Pass `context.Context`. Inject the clock, IDs and randomness; never sleep in a test to make it pass.
- Money is integer paise. Times are UTC. Lists use keyset pagination.
- Never log secrets, tokens, query text, vectors or personal data.
- No vector database or HNSW library in the product; benchmarks may use one for comparison.
- Do not write a consensus algorithm. Do not use any real company's name or branding.
- Look up current library documentation before using an API. Pin versions.

## Working here

- Commit locally after each milestone. Never push. Never stage files from outside this folder.
- Compose project name `distributed-vector-search`; host ports 19200 to 19299 only; stack under 8 GB.
- Stop only containers and processes you started. RAM is scarce: check free memory before load tests.
- Never present a design target or extrapolation as a measurement. Measurements go in `docs/RESULTS.md`
  with hardware, dataset, command and duration.
- `docs/architecture/*.jpg` is third-party work and git-ignored. Credit it in the README.
