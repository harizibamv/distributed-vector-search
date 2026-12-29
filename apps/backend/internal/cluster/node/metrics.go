package node

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"vectordb/internal/engine/planner"
)

type metrics struct {
	calls     *prometheus.HistogramVec
	plans     map[int]prometheus.Counter
	snapshots prometheus.Counter
	syncs     prometheus.Histogram
}

func newMetrics(reg prometheus.Registerer, n *Node) metrics {
	f := promauto.With(reg)
	plans := f.NewCounterVec(prometheus.CounterOpts{
		Namespace: "vectordb", Name: "search_segments_total", Help: "Segments searched, by plan.",
	}, []string{"plan"})
	m := metrics{
		calls: f.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "vectordb", Name: "rpc_duration_seconds", Help: "Duration of calls between processes.",
			Buckets: prometheus.ExponentialBuckets(0.0002, 2, 16),
		}, []string{"method", "code"}),
		plans: map[int]prometheus.Counter{
			int(planner.Exact): plans.WithLabelValues("exact"), int(planner.Filtered): plans.WithLabelValues("filtered"),
			int(planner.PostFilter): plans.WithLabelValues("post_filter"),
		},
		snapshots: f.NewCounter(prometheus.CounterOpts{Namespace: "vectordb", Name: "snapshots_sent_total", Help: "Snapshots sent to other replicas."}),
	}
	m.syncs = f.NewHistogram(prometheus.HistogramOpts{
		Namespace: "vectordb", Name: "log_sync_duration_seconds", Help: "Duration of fsync on the write-ahead logs.",
		Buckets: prometheus.ExponentialBuckets(0.0002, 2, 14),
	})
	if reg != nil {
		reg.MustRegister(&collector{n})
	}
	return m
}

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("vectordb_"+name, help, labels, nil)
}

var (
	replicaLabels = []string{"collection", "shard"}
	descReady     = desc("replica_ready", "1 if the replica can answer requests.", replicaLabels...)
	descPrimary   = desc("replica_primary", "1 if the replica leads its shard.", replicaLabels...)
	descFresh     = desc("replica_fresh", "1 if the replica may answer bounded reads.", replicaLabels...)
	descEpoch     = desc("replica_epoch", "Epoch of the shard as the replica knows it.", replicaLabels...)
	descUnapplied = desc("replica_unapplied_records", "Records in the log that searches cannot see yet.", replicaLabels...)
	descLag       = desc("follower_lag_records", "Records that a follower still has to confirm, as the primary sees it.", "collection", "shard", "follower")
	descItems     = desc("replica_items", "Items in the replica.", replicaLabels...)
	descSegments  = desc("replica_segments", "Segments on disk.", replicaLabels...)
	descSealed    = desc("replica_sealed_memtables", "Memtables that wait for a segment.", replicaLabels...)
	descDeleted   = desc("replica_deleted_rows", "Deleted or replaced rows that compaction has not removed yet.", replicaLabels...)
	descLog       = desc("replica_log_bytes", "Size of the write-ahead log.", replicaLabels...)
	descCompact   = desc("replica_compactions_total", "Finished compactions since the replica was opened.", replicaLabels...)
	descTorn      = desc("replica_torn_bytes", "Bytes cut from the end of the log when the replica was opened.", replicaLabels...)
	descRebuilt   = desc("replica_graphs_rebuilt_total", "Damaged graphs that were built again.", replicaLabels...)
	descLeader    = desc("metadata_leader", "1 if this node leads the metadata group.")
	descVersion   = desc("shard_map_version", "Version of the shard map on this node.")
	descDown      = desc("nodes_down", "Members of the cluster that do not answer.")
	all           = []*prometheus.Desc{
		descReady, descPrimary, descFresh, descEpoch, descUnapplied, descLag, descItems, descSegments, descSealed, descDeleted, descLog,
		descCompact, descTorn, descRebuilt, descLeader, descVersion, descDown,
	}
)

// collector reads the replicas when Prometheus asks.
type collector struct{ n *Node }

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range all {
		ch <- d
	}
}

func number(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	st, down := c.n.group.State(), 0
	for _, m := range st.Nodes {
		if !m.Up {
			down++
		}
	}
	gauge(descLeader, number(c.n.group.IsLeader()))
	gauge(descVersion, float64(st.Version))
	gauge(descDown, float64(down))
	for k, s := range c.n.states() {
		l := []string{k.Collection, strconv.Itoa(k.Shard)}
		gauge(descReady, number(s.Err == nil), l...)
		if s.Err != nil {
			continue
		}
		gauge(descPrimary, number(s.Leading), l...)
		gauge(descFresh, number(s.Fresh), l...)
		gauge(descEpoch, float64(s.Epoch), l...)
		gauge(descUnapplied, float64(s.Last.LSN-min(s.Applied, s.Last.LSN)), l...)
		gauge(descItems, float64(s.Shard.Items), l...)
		gauge(descSegments, float64(s.Shard.Segments), l...)
		gauge(descSealed, float64(s.Shard.Sealed), l...)
		gauge(descDeleted, float64(s.Shard.DeletedRows), l...)
		gauge(descLog, float64(s.Shard.LogBytes), l...)
		gauge(descTorn, float64(s.Shard.TornBytes), l...)
		ch <- prometheus.MustNewConstMetric(descCompact, prometheus.CounterValue, float64(s.Shard.Compactions), l...)
		ch <- prometheus.MustNewConstMetric(descRebuilt, prometheus.CounterValue, float64(s.Shard.GraphsRebuilt), l...)
		for f, match := range s.Peers {
			gauge(descLag, float64(s.Last.LSN-min(match, s.Last.LSN)), l[0], l[1], f)
		}
	}
}
