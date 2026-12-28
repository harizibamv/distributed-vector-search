# Build prompt: Distributed Vector Search

You are the lead engineer for this project. Build a production-grade Go service in this folder, from design through to a tested, load-tested and documented system. I will use it as a portfolio project and later as one component of a larger food-delivery platform, so correctness and honest evidence matter more than the number of features.

## 1. What we are building

A distributed vector database built in Go: a write-ahead log, immutable segments, an HNSW index, filtered search, sharding, replication and failover. The purpose is to understand and prove how such a system works, so write the HNSW index and storage engine yourself.

**First use case: restaurant and dish search.** "Something light and spicy under ₹200" should find suitable dishes that are open and nearby. Use synthetic dish data with city, price, diet, rating and opening status as filters.

**Where it fits:** the larger platform is a food-delivery system of Swiggy's size (customers, restaurants, delivery partners, internal teams). This project must run and be useful on its own. Other parts of that platform do not exist yet: put each one behind a small Go interface with a local fake. Do not use Swiggy's name or branding in code, data or docs.

## 2. Read these first

1. **The architecture diagrams** in `docs/architecture/` (9 images). They are the main specification. Read every image. If small text is unclear, crop and enlarge that area in a temporary directory. Do not guess.
2. **The boilerplate:** https://github.com/sriniously/go-boilerplate (reviewed at commit `ff3656a`). Clone it to a temporary directory outside this project and read all of `apps/backend`.

What each diagram covers:
- `1.jpg`: overall architecture, write path and read path
- `2.jpg`: HNSW structure and search
- `3.jpg`: sharding and replication
- `4.jpg`: metadata filtering strategies
- `5.jpg`: inside a shard: log, segments and recovery
- `6.jpg`: distance metrics, and exact compared with approximate search
- `7.jpg`: HNSW construction and parameters
- `8.jpg`: distributed queries, fault tolerance and scaling
- `9.jpg`: query planning and multi-tenant security

The diagrams are vendor-neutral, and their numbers are illustrations. When a diagram conflicts with this prompt, follow this prompt and record the difference in the design document.

## 3. Scale targets

These are my planning assumptions, not published figures from any company. Design for them, and correct me if the arithmetic is wrong.

- 250,000 restaurants with 60 dishes each: 15 million vectors.
- At 384 dimensions and 4 bytes each: about 23 GB of raw vectors, before the index and three replicas. Complete this arithmetic in the design.
- 3,000 searches/s at the dinner peak: p99 under 50 ms and recall@10 of at least 0.95, measured against exact search.
- 500 updates/s, because prices and availability change constantly. An update is searchable within 1 second.
- Losing one node causes no loss of acknowledged writes, and searches recover within 10 seconds.

**Two kinds of numbers, never mixed:**
- **Design target:** what the architecture should reach on a real cluster, supported by capacity arithmetic in the design document.
- **Measured result:** what a load test on this laptop actually produced, with hardware, dataset, command and duration.

Never present a design target or an extrapolation as a measurement. "Handles millions of users" may only appear as a design goal with the arithmetic beside it.

## 4. Scope

**Build these:**
- A storage engine: write-ahead log with checksums and group commit, in-memory table, immutable segments, delete markers, compaction, snapshots and recovery.
- HNSW written from the paper by Malkov and Yashunin, with `M`, `efConstruction` and `efSearch`, plus exact search as the reference.
- Cosine, dot product and Euclidean distance, with a pure Go version first, and faster code only after profiling.
- Filtered search with a planner that chooses exact, filtered or post-filtered search from estimated selectivity.
- Hash sharding, replica placement and a coordinator that sends queries to shards and merges results.
- Primary-replica log replication with a configurable acknowledgement policy, follower catch-up and fenced failover.
- Cluster metadata and leader choice using a proven library (such as hashicorp/raft) or etcd. Do not write your own consensus algorithm.
- Clear partial results: a timed-out shard is reported, never hidden.
- gRPC between nodes, and the boilerplate's Echo API for the public and administrative endpoints.
- Tenant isolation enforced by the server, with quotas and per-tenant limits.

**Do not build these:**
- IVF, DiskANN, product quantisation and GPU search. Describe when each would be the better choice.
- Automatic resharding. Support a planned, manual shard move.
- Using an existing vector database or HNSW library inside the product. Use one in benchmarks for comparison only.
- A frontend. Use the API, the OpenAPI page and a scripted demo.
- Kubernetes clusters, Terraform or multi-region deployment. Describe the production topology in the design document.

## 5. Rules that must always hold

Each rule needs at least one automated test that fails if the rule is broken. Name the test after the rule ID.

- **R1.** A write acknowledged under the quorum policy survives the loss of any one node.
- **R2.** After a crash at any byte of a log write, recovery restores every acknowledged record and discards a torn one.
- **R3.** At most one primary can commit for a shard; an old primary is fenced.
- **R4.** A deleted or replaced vector is never returned after its delete is acknowledged and visible, including after compaction and recovery.
- **R5.** With the same data, exact distributed search gives the same results as exact search on one node.
- **R6.** A filtered search never returns an item that does not match the filter.
- **R7.** A tenant's filter comes from the verified identity, and a client cannot replace or widen it.
- **R8.** Incomplete results are always marked as incomplete.
- **R9.** Vectors with the wrong dimensions, NaN or infinite values are rejected.

## 6. Technical foundation

**Follow the boilerplate's structure and style:** `cmd/`, `internal/{config,database,errs,handler,middleware,model,repository,router,server,service,sqlerr,validation,lib,testing}`, Echo, pgx with hand-written SQL, tern migrations, koanf, zerolog, Asynq, testify and Testcontainers. Handlers stay thin, services hold the business rules, repositories hold the SQL. Bring over the backend only, in `apps/backend`. Rename the module, binary, service name and environment prefix (`VECTORDB_`). Leave out email code unless the project needs it, and keep the MIT licence notice.

**Fix these problems in the boilerplate first.** I found them by reading the code at the commit above. Check each one, fix it, and add a regression test where one makes sense:
1. `handler.Handle` receives one `req` pointer when the route is registered and binds every request into it. Concurrent requests race, and omitted fields can keep a previous user's values. Allocate a new request object for each request, and prove it with a parallel test.
2. `MaxOpenConns`, `MaxIdleConns`, `ConnMaxLifetime` and `ConnMaxIdleTime` are read from config but never applied to `pgxpool`.
3. `main.go` handles only `os.Interrupt`. Handle SIGTERM too, or containers will be killed without draining.
4. `Shutdown` closes the database before it stops the job workers. Stop taking work, drain it, then close the stores.
5. `server.New` always starts the Asynq worker, so API and workers cannot scale separately. Create separate commands or modes for the API, each worker type and migrations.
6. The rate limiter is in memory, per process, at 20 requests/s per IP. Replace it with a Redis limiter keyed by tenant and user, and decide what happens when Redis is down.
7. `.env.sample` sets the Redis address to `redis://localhost:6379`, but the code passes it to `redis.Options.Addr`, which expects `host:port`.
8. Migrations run on application start in every non-local environment. Make them a separate step.
9. `/status` mixes liveness with readiness. Split them, so a slow database does not restart healthy processes.
10. `BindAndValidate` splits the bind error text and indexes into it, which can panic. Use typed errors.
11. The 30-second `WriteTimeout` cuts off long streaming responses. Handle this wherever you stream.
12. New Relic is the only telemetry. Use OpenTelemetry traces and Prometheus metrics as the default, with no paid account required.

**Defaults, unless the design document gives a better reason:**
- PostgreSQL is the source of truth. Redis holds only data that can be lost and rebuilt.
- Asynq delivers at least once, and enqueueing is not part of a database transaction. Use a transactional outbox when a state change must trigger work, and make every handler idempotent.
- Authentication sits behind an interface: Clerk as in the boilerplate, plus a local issuer for development and tests. The local issuer must refuse to start in production.
- `tenant_id` and `user_id` come from the verified identity, never from the request body. Every query is scoped by tenant, with PostgreSQL row-level security as a second barrier.
- Every table that grows gets an index plan, a retention rule and, where justified, partitioning. Lists use keyset pagination.
- Every network call has a timeout, and every queue, pool, retry and payload has a limit.
- Pass `context.Context` everywhere. Inject the clock, ID generator and randomness so failures can be tested without sleeping.
- Money is stored as integer paise. Times are stored in UTC.
- Logs are structured and carry `trace_id`, `tenant_id` and the main entity ID. Never log secrets, tokens, raw prompts or personal data.

**LLM access:** this project does not need a real model. Where an agent appears, use a scripted, deterministic fake behind an interface.

**Embeddings** use a separate interface, because the Anthropic API does not provide an embedding model (check that this is still true). Provide a deterministic fake for tests and one real option that runs locally for free. Store the model name, version and dimensions with every vector, and never compare vectors from different models.

**Do not trust memory for library APIs.** Look up current documentation (Context7 if it is available, otherwise the official docs), use current stable versions and pin them. Upgrade boilerplate dependencies that have known vulnerabilities.

## 7. My environment

- Windows 11, 16 logical CPUs, about 16 GB RAM. Docker Desktop is installed but may not be running. WSL2 has Ubuntu 24.04.
- Go, Task, tern and k6 were not on my PATH when I last checked. Check again. If something is missing, give me the exact install command and wait for my approval before installing it.
- Keep the whole Docker Compose stack under about 8 GB of memory by setting container limits.
- I may work on several of these projects on the same machine. Use the Compose project name `distributed-vector-search`, and host ports from 19200 to 19299 only. Stop only the containers and processes that you started.
- Everything must run locally with no cloud account.
- This project has a different centre: the storage engine and index are the core, and the boilerplate serves the API and control plane. PostgreSQL may hold tenants, API keys and configuration, but never vectors.

## 8. How to work

**Phase 0: Check.** Verify the tools, read the diagrams and read the boilerplate. If `git rev-parse --show-toplevel` is not this folder, run `git init` here so that the project has its own repository. Never stage files from outside this folder. Add `docs/architecture/*.jpg` to `.gitignore`: those images are the work of Akshay Shinde (@ConsciousRide), so credit the source in the README and draw your own diagrams in Mermaid.

**Phase 1: Design, then stop.** Write `docs/DESIGN.md` containing:
- requirements, non-goals and the capacity arithmetic
- a component diagram and a sequence diagram for the main flow, in Mermaid
- the data model with keys, indexes and retention
- the API and event contracts
- a table of failures: what breaks, how it is detected, what the system does, what the user sees
- the trust boundaries and main threats
- a coverage table: every panel of every diagram marked **build**, **simplify** or **skip**, with a reason
- the main decisions, each with the alternative you rejected
- the milestone plan

Also write a short `CLAUDE.md` with the commands, the layout, the rules from section 5 and the conventions from section 6, so later sessions keep to them. Then give me a summary with your three riskiest decisions and any real questions, and **wait for my approval**. This prompt already settles the requirements, so do not run a long question-and-answer round first.

**Phase 2 onward: Build in the milestones below.** After I approve the design, continue through the milestones without stopping to ask whether to go on. For each one: write the tests for its rules, implement it, run the full checks, commit locally with a clear message, and update `docs/PROGRESS.md`. Ask me only when a decision is mine to make, costs money, or changes the approved scope. Do not push to a remote.

1. **Index:** distances, exact search, HNSW, recall tests and benchmarks, as a pure Go library.
2. **Storage:** log, segments, recovery, deletes, compaction and snapshots on one node.
3. **Service:** corrected boilerplate, collections, API, filters, query planner and tenants.
4. **Cluster:** metadata, sharding, coordinator, merging and partial results.
5. **Replication:** replicas, acknowledgement policies, catch-up, failover and shard moves.
6. **Proof:** failure tests, recall and load benchmarks, runbook, README and demo.

**Checks for every milestone:** `gofmt`, `go vet`, `golangci-lint`, `go build ./...`, unit tests, integration tests against real PostgreSQL and Redis through Testcontainers, the race detector (run it in a Linux container or WSL if cgo is a problem on Windows), and `govulncheck`. Run independent checks in parallel.

If a test fails, find the cause. Never delete, skip or weaken a test, or add a sleep, to make it pass. If you cannot finish something, say so in `docs/PROGRESS.md`; do not leave a stub that looks finished.

## 9. Proof that it works

**Failure tests** (automated, run with one command):
- Cut the log at every byte position of a record, and flip bits in logs and segments; recovery must succeed or report corruption clearly.
- Kill the primary during writes, and compare the final data with the client's list of acknowledged writes.
- Isolate a primary from the others while clients can still reach it.
- Slow one shard, and check deadlines and the partial-result marker.
- Fuzz the file and network decoders.
- Compact, snapshot, update and search at the same time under the race detector.

**Load tests** (k6 or a Go load generator, scripts committed):
- 500,000 to 1 million vectors at 384 dimensions, on 3 local nodes with 4 shards and 2 replicas. Check memory needs first. All nodes share one laptop, so do not present this as cluster throughput.
- Graphs of recall@10 against latency for several `efSearch` values, with exact search as the reference.
- Filter selectivity of 0.1%, 1%, 10% and 50% for each strategy, showing where the planner should switch.
- Search latency with and without 500 updates/s.
- A public benchmark dataset if it can be downloaded reasonably, compared with an established library.

Use the fake providers for load tests so they cost nothing. If a local target is missed, report the real number, profile the bottleneck, fix what is reasonable and explain the rest.

## 10. Done means

- [ ] `docker compose up` plus one documented command gives a working system from a clean clone.
- [ ] Every rule in section 5 has a passing test, listed by ID in `docs/PROGRESS.md`.
- [ ] The failure and load tests have been run, with real output saved in `docs/RESULTS.md`.
- [ ] The OpenAPI page matches the routes, and a test checks this.
- [ ] CI configuration runs the checks from section 8.
- [ ] `docs/RUNBOOK.md` covers the main alerts, how to diagnose them and how to recover.
- [ ] The README has the problem, a diagram, a quick start, the main design decisions, measured results and known limits.
- [ ] One script runs this demo: search dishes with filters on a three-node cluster, kill a primary during writes, watch failover, and show that every acknowledged write is still there and that recall is unchanged.

Finish with a short report: what works, the measured numbers, what is simplified compared with the diagrams, and what you would do next for real production use.

Start with Phase 0 now.
