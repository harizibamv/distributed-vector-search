package metadata

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"vectordb/internal/vector"
)

func newTestState(t *testing.T, nodes ...string) *State {
	t.Helper()
	s := NewState()
	for _, n := range nodes {
		require.NoError(t, s.Apply(&Command{Type: CmdRegisterNode, Node: &Node{ID: n, Kernel: "avx2"}}))
	}
	return s
}

func create(t *testing.T, s *State, id string, shards, replicas int) {
	t.Helper()
	p, err := s.Place(shards, replicas)
	require.NoError(t, err)
	require.NoError(t, s.Apply(&Command{Type: CmdCreateCollection, Def: &vector.Collection{ID: id, Shards: shards, Replicas: replicas}, Placement: p}))
}

func TestR3_MembershipChangesOneStepAtATime(t *testing.T) {
	s := newTestState(t, "a", "b", "c", "d", "e")
	require.NoError(t, s.Apply(&Command{Type: CmdCreateCollection, Def: &vector.Collection{ID: "c", Shards: 1, Replicas: 3}, Placement: [][]string{{"a", "b", "c"}}}))
	do := func(typ, node, instance string) error {
		return s.Apply(&Command{Type: typ, Collection: "c", NodeID: node, Instance: instance, Epoch: s.Collections["c"].Shards[0].Epoch})
	}
	sh := func() *Shard { return &s.Collections["c"].Shards[0] }
	for _, n := range []string{"a", "b", "c"} {
		require.NoError(t, do(CmdOpenReplica, n, "i"+n))
	}
	require.NoError(t, do(CmdElect, "a", ""))
	require.ErrorIs(t, do(CmdElect, "b", ""), ErrRefused, "one primary for each epoch")
	require.NoError(t, do(CmdAddLearner, "d", ""))
	require.NoError(t, do(CmdOpenReplica, "d", "id"))
	require.ErrorIs(t, do(CmdReplicaReady, "d", "id"), ErrRefused, "epoch 1 is not active")
	require.NoError(t, do(CmdActivated, "a", ""))
	require.ErrorIs(t, do(CmdReplicaReady, "d", "other"), ErrRefused)
	require.NoError(t, do(CmdReplicaReady, "d", "id"))
	require.Equal(t, uint64(2), sh().Epoch)
	require.Equal(t, uint64(1), sh().Continues)
	require.Len(t, sh().Members, 4)
	require.ErrorIs(t, do(CmdRemoveMember, "b", ""), ErrRefused, "majorities of {a,b,c} and {a,c,d} need not overlap with an unfinished step between them")
	require.NoError(t, do(CmdActivated, "a", ""))
	require.NoError(t, do(CmdRemoveMember, "a", ""))
	require.Empty(t, sh().Primary, "removing the primary needs an election")
	require.Error(t, s.Apply(&Command{Type: CmdElect, Collection: "c", NodeID: "b", Epoch: 2}), "an old epoch")
}

func TestR1_AReplicaThatLostItsDataDoesNotCount(t *testing.T) {
	s := newTestState(t, "a", "b", "c")
	create(t, s, "c", 1, 3)
	sh := func() *Shard { return &s.Collections["c"].Shards[0] }
	do := func(typ, node, instance string) error {
		return s.Apply(&Command{Type: typ, Collection: "c", NodeID: node, Instance: instance, Epoch: sh().Epoch})
	}
	for _, n := range []string{"a", "b", "c"} {
		require.NoError(t, do(CmdOpenReplica, n, "1"))
	}
	require.NoError(t, do(CmdElect, "a", ""))
	require.NoError(t, do(CmdActivated, "a", ""))
	require.NoError(t, do(CmdOpenReplica, "b", "2"))
	require.False(t, sh().Counts("b"))
	require.NoError(t, do(CmdReplicaReady, "b", "2"))
	require.True(t, sh().Counts("b"))
	require.NoError(t, do(CmdOpenReplica, "a", "2"))
	require.Empty(t, sh().Primary, "a primary without data cannot go on")
	require.ErrorIs(t, do(CmdElect, "a", ""), ErrRefused)
}

func TestPlacementIsBalanced(t *testing.T) {
	s := newTestState(t, "a", "b", "c", "d")
	create(t, s, "x", 8, 3)
	create(t, s, "y", 4, 3)
	load, first := map[string]int{}, map[string]int{}
	for _, c := range s.Collections {
		for _, sh := range c.Shards {
			m := slices.Clone(sh.Members)
			slices.Sort(m)
			require.Len(t, slices.Compact(m), 3)
			for _, n := range sh.Members {
				load[n]++
			}
		}
	}
	for _, sh := range s.Collections["x"].Shards {
		first[sh.Members[0]]++
	}
	for n := range s.Nodes {
		require.Equal(t, 9, load[n])
		require.Equal(t, 2, first[n])
	}
	_, err := s.Place(1, 5)
	require.ErrorIs(t, err, vector.ErrInvalid)
}

func TestRefusals(t *testing.T) {
	s := newTestState(t, "a")
	require.ErrorIs(t, s.Apply(&Command{Type: CmdRegisterNode, Node: &Node{ID: "b", Kernel: "generic"}}), ErrRefused, "R5 needs one kernel")
	create(t, s, "c", 1, 1)
	require.NoError(t, s.Apply(&Command{Type: CmdDropCollection, Collection: "c"}))
	v := s.Version
	require.ErrorIs(t, s.Apply(&Command{Type: CmdCreateCollection, Def: &vector.Collection{ID: "c", Shards: 1, Replicas: 1}, Placement: [][]string{{"a"}}}), ErrRefused, "a late job must not bring it back")
	require.ErrorIs(t, s.Apply(&Command{Type: "nonsense", Collection: "c"}), ErrRefused)
	require.Equal(t, v, s.Version)
}

func TestCloneIsIndependent(t *testing.T) {
	s := newTestState(t, "a", "b", "c")
	create(t, s, "c", 2, 3)
	c := s.Clone()
	require.Equal(t, s, c)
	require.NoError(t, s.Apply(&Command{Type: CmdOpenReplica, Collection: "c", NodeID: "a", Instance: "i"}))
	require.Empty(t, c.Collections["c"].Shards[0].Instances)
}
