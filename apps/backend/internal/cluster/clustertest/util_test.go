package clustertest

import (
	"vectordb/internal/cluster/coordinator"
	"vectordb/internal/cluster/replication"
	"vectordb/internal/vector"
)

func shardOf(id string, shards int) int { return coordinator.ShardOf(id, shards) }

func keyOf(def *vector.Collection, s int) replication.Key {
	return replication.Key{Collection: def.ID, Shard: s}
}
