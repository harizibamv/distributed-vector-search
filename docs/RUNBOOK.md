# Runbook

Commands are for the local Compose stack and run from the repository root. `KEY` is an API key with the
`operator` scope:

```sh
KEY=$(docker compose run --rm -T seed tenant -org org_operator -scopes operator)
```

## First look

```sh
curl -s -H "Authorization: Bearer $KEY" localhost:19200/api/v1/admin/cluster
```

| Field | Healthy | Meaning otherwise |
|---|---|---|
| `metadata_leader` | A node | Empty: see [NoMetadataLeader](#nometadataleader) |
| `nodes[].up` | `true` | See [NodeDown](#nodedown) |
| `shards[].primary` | A node | Empty: an election is running; see [ShardWithoutPrimary](#shardwithoutprimary) |
| `replicas[].state` | One `primary`, others `follower` | `behind`: has not heard from the primary for 1 s, or is catching up. `not_ready`: cannot open its data. `unreachable`: the node does not answer |
| `replicas[].lag` | Near 0 | Records missing compared with the longest log |

- Logs: `docker compose logs --since 10m node1`. They are JSON; `shard` is `<collection>/<number>`.
- Metrics and alerts: `docker compose --profile observability up -d`, then `localhost:19201`.
- Profiles: `/debug/pprof/` on the internal port 9090 of every process.

## Never do this

- **Do not delete a node's data directory while another replica of the same shard is down.** A replica
  that lost its data does not count until it has copied everything again.
- **Do not delete the `metadata` directory** of a node. It holds that node's votes. If all of them are
  lost, the nodes keep their shard data but do not serve it, and log `found data of an unknown collection`.
- Do not start two nodes with the same ID or data directory.

## Alerts

### NodeDown

**Effect:** Its shards run with one copy fewer. If it led shards, they had a new primary after a few seconds.

1. `docker compose ps -a node1`: did it stop, and with which code? 137 usually means out of memory.
2. Start it: `docker compose start node1`. It recovers from its log and catches up by itself.
3. Done when all of its replicas are `follower` or `primary` with a lag near 0.

If the machine is lost, [move its shards](#move-a-shard) to another node. The cluster does not do this by
itself, because a node that is only slow would start a large copy at the worst time.

### NoMetadataLeader

**Effect:** Searches and writes continue. Failover, new collections and shard moves do not work.

1. The first three nodes vote, and two of them must reach each other on port 7001. Start those that are down.
2. If they all run, look for `component":"raft"` in their logs. Certificate errors point to expired or mixed
   certificates; see [Certificates](#certificates).

### ShardWithoutPrimary

**Effect:** Writes to the shard fail with `503`. `bounded` searches continue and say `stale: true`.

An election needs a majority of the shard's members, not counting those that are still catching up.

1. Find the shard's replicas in the cluster status, and start the nodes that are down.
2. If a majority runs but there is no primary for more than 15 s, check NoMetadataLeader, then the logs of the
   metadata leader for `elected a primary`, and those of the replicas for `replica stopped`.
3. **If a majority is lost for good, acknowledged writes may be lost too.** There is no command that forces a
   primary. Restore from a [snapshot](#snapshots), or load the collection again from its source.

### ReplicaNotReady

Look for `replica stopped; will open it again` in the node's log; the error follows.

| Error | Action |
|---|---|
| `no space left` | Free space or enlarge the volume. The replica tries again every second |
| `input/output error`, `fsync failed` | The disk is failing. Move the shards away and replace it |
| `replica is damaged and will be rebuilt` | Nothing; it copies everything from the primary. See DamagedData |
| `metadata: no leader` | See NoMetadataLeader |

### FollowerLagging

1. If the lag falls, wait. After a long absence a follower first copies a snapshot, at up to 100 MB/s.
2. If it grows, compare `vectordb_log_sync_duration_seconds` and CPU with other nodes. One slow follower does
   not slow `quorum` writes, but the shard has no spare copy until it has caught up.
3. Collections with the policy `all` wait for the slowest replica.

### IncompleteSearches

Searches answered with `complete: false`. The response lists the shards under `shards.missing`.

- `unavailable`: no replica of the shard answers. See NodeDown.
- `deadline`: they answer too slowly. See SlowSearches, or raise `timeout_ms`.

### SlowSearches

1. `vectordb_rpc_duration_seconds{method="Search"}` shows the time inside a node. If it is small, the time is
   lost in the API process or the network.
2. Compare `vectordb_replica_segments` with normal values. Every segment is one more index to search. Many of them
   mean that compaction is behind.
3. `vectordb_search_segments_total` by `plan`: many `exact` plans mean broad filters on small segments, or
   filters that match very little.
4. Take a profile: `/debug/pprof/profile?seconds=10` on port 9090.
5. Quick relief: a lower `ef_search`, which costs recall.

### SlowDisk

Every acknowledged write waits for `fsync` on a majority. Check what else writes to the disk. Compactions can be
limited with `VECTORDB_NODE__COMPACTIONS`.

### CompactionBehind

**Effect:** Searches get slower, and in the end writes get `429` with `Retry-After`.

1. Slow the writers. `429` does this if clients respect it.
2. Give the node more CPU, or raise `VECTORDB_NODE__COMPACTIONS` if CPU and memory are free.
3. If it persists, add nodes and move shards.

### DamagedData

A checksum did not match. A damaged graph or filter file is built again from the vectors. Damaged vectors or
logs make the replica copy everything from the primary. Bits do not flip without a reason: check the disk
(`dmesg`, SMART) and the memory, and replace the machine if it happens again.

## Procedures

### Move a shard

```sh
docker compose --profile extra up -d node4   # an empty node joins by itself
curl -s -X POST -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' localhost:19200/api/v1/admin/shard-moves \
  -d '{"collection_id":"<id>","shard":0,"from":"node1","to":"node4"}'
curl -s -H "Authorization: Bearer $KEY" localhost:19200/api/v1/admin/operations/<operation_id>
```

The new node copies the data, becomes a member, and only then the old one leaves. An interrupted move goes on
when the worker runs again. `from` may be a node that is down.

### Snapshots

`POST /api/v1/admin/collections/<id>/snapshots` keeps a copy of every shard on the disk of its primary, in
`/data/snapshots/<operation_id>/<collection>/<shard>`. The files are hard links, so they cost little at first.
**They are on the same disk as the data.** Copy them to another place, and delete old ones yourself.

There is no restore command yet. A snapshot is a complete shard directory, and the engine's tests open such
copies directly, but putting one back into a running cluster is not automated.

### Certificates

They are valid for one year. `vectordb certs` creates new ones with the same CA. Replace them on one node at a
time and restart it. To add a node, run it again with the new node's name in `-nodes`.

### PostgreSQL or Redis is down

- **PostgreSQL:** Searches and writes continue for keys and collections used in the last 6 minutes. Everything
  else gets `503`. Jobs wait.
- **Redis:** Rate limits are counted in each API process. Jobs wait in PostgreSQL and are sent later. Nothing in
  Redis needs a backup.
