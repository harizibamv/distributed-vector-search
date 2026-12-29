package replication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/engine/wal"
	"vectordb/internal/vector"
)

// These tests cover orders of events that the random simulation hits too rarely to be relied on.

func records(epoch, first uint64, n int) []wal.Record {
	out := make([]wal.Record, n)
	for i := range out {
		out[i] = wal.Record{Pos: wal.Pos{Epoch: epoch, LSN: first + uint64(i)}, Type: 3, Payload: []byte("x")}
	}
	return out
}

func newTestCore(t *testing.T, ack string, l *simLog, h Hard) *Core {
	t.Helper()
	return NewCore(CoreOptions{
		Self: "a", Instance: "ia", Ack: ack, Log: l, Hard: h, Now: time.Unix(100, 0),
		Persist: func(Hard) error { return nil }, Notify: func() {},
	})
}

func config(epoch uint64, primary string) metadata.Shard {
	return metadata.Shard{
		Epoch: epoch, Active: 1, Primary: primary, Members: []string{"a", "b", "c"},
		Instances: map[string]string{"a": "ia", "b": "ib", "c": "ic"},
	}
}

func TestR1_OldRecordsAreNotCommittedByCountingCopies(t *testing.T) {
	for _, policy := range []string{vector.AckQuorum, vector.AckAll} {
		l := &simLog{}
		require.NoError(t, l.Append(records(1, 1, 3), func(error) {}))
		l.sync()
		c := newTestCore(t, policy, l, Hard{Promised: 2})
		require.NoError(t, c.SetConfig(1, config(2, "a"))) // appends record 4 in epoch 2
		l.sync()
		now := time.Unix(101, 0)
		for _, peer := range []string{"b", "c"} {
			c.HandleResponse(peer, 2, now, &AppendResponse{Instance: "i" + peer, Promised: 2, OK: true, Match: 3})
		}
		// All three replicas have record 3, but another replica with a newer epoch could still win and replace it.
		require.Zero(t, c.Advance(now), policy)
		for _, peer := range []string{"b", "c"} {
			c.HandleResponse(peer, 2, now, &AppendResponse{Instance: "i" + peer, Promised: 2, OK: true, Match: 4})
		}
		require.Equal(t, uint64(4), c.Advance(now), policy)
	}
}

func TestR1_AVoteWaitsUntilItsLogIsDurable(t *testing.T) {
	l := &simLog{}
	c := newTestCore(t, vector.AckQuorum, l, Hard{})
	appended, voted := make(chan error, 1), make(chan error, 1)
	r, err := c.HandleAppend(&AppendRequest{Epoch: 1, Recs: records(1, 1, 2), Last: 2}, time.Unix(100, 0), appended)
	require.NoError(t, err)
	require.True(t, r.OK)
	v, err := c.HandleAcceptEpoch(2, time.Unix(100, 0), voted)
	require.NoError(t, err)
	require.Equal(t, uint64(2), v.Last.LSN)
	require.Empty(t, appended)
	require.Empty(t, voted, "the vote names records that a crash could still remove")
	l.sync()
	require.Len(t, appended, 1)
	require.Len(t, voted, 1)
}

func TestR1_ASnapshotNeverRemovesRecordsThatMayBeCommitted(t *testing.T) {
	l := &simLog{base: wal.Pos{Epoch: 1, LSN: 5}}
	require.NoError(t, l.Append(records(2, 6, 5), func(error) {})) // 6 to 10
	require.True(t, SafeToInstall(l, wal.Pos{Epoch: 3, LSN: 11}), "our log ends earlier")
	require.False(t, SafeToInstall(l, wal.Pos{Epoch: 2, LSN: 10}), "same record")
	require.False(t, SafeToInstall(l, wal.Pos{Epoch: 2, LSN: 8}), "9 and 10 were acknowledged and may be committed")
	require.True(t, SafeToInstall(l, wal.Pos{Epoch: 3, LSN: 8}), "our record 8 was never committed, so 9 and 10 neither")
	require.False(t, SafeToInstall(l, wal.Pos{Epoch: 1, LSN: 3}), "we already have more")
}

func TestR3_ALeaseEndsBeforeAnotherPrimaryStarts(t *testing.T) {
	now := time.Unix(200, 0)
	l := &simLog{}
	c := newTestCore(t, vector.AckPrimary, l, Hard{Promised: 1})
	require.NoError(t, c.SetConfig(1, config(1, "a")))
	l.sync()
	require.Zero(t, c.Advance(now), "no majority has granted a lease yet")
	c.HandleResponse("b", 1, now, &AppendResponse{Instance: "ib", Promised: 1, OK: true, Match: 1})
	require.Equal(t, uint64(1), c.Advance(now.Add(Lease-time.Millisecond)))
	require.NoError(t, c.Propose(func(e, last uint64) []wal.Record { return records(e, last+1, 1) }, func(uint64, uint64, uint64) {}))
	l.sync()
	require.Equal(t, uint64(1), c.Advance(now.Add(Lease)), "the lease has ended")

	f := newTestCore(t, vector.AckPrimary, &simLog{}, Hard{})
	_, err := f.HandleAppend(&AppendRequest{Epoch: 1}, now, make(chan error, 1))
	require.NoError(t, err)
	v, err := f.HandleAcceptEpoch(2, now.Add(time.Second), make(chan error, 1))
	require.NoError(t, err)
	require.Equal(t, Lease+LeaseMargin-time.Second, v.LeaseLeft)
}
