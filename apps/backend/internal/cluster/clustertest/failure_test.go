//go:build failure

package clustertest

import (
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"vectordb/internal/vector"
)

// TestR1_R3_KilledPrimariesLoseNothing kills real processes during writes: the primary each time, and then all nodes
// at once.
func TestR1_R3_KilledPrimariesLoseNothing(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "vectordb.exe")
	out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "vectordb/cmd/vectordb").CombinedOutput()
	require.NoError(t, err, string(out))
	c := StartProcesses(t, 3, bin)
	def := c.Create(2, 3, vector.AckQuorum, nil)
	w := startWorkload(c, def, 4)
	w.progress(c, "healthy")
	for range 3 {
		victim := c.Shard(def, 0).Primary
		c.KillNode(victim)
		w.progress(c, victim+" was killed")
		c.StartNode(victim)
		c.Eventually(victim+" catches up", func() bool { return caughtUp(c, def, victim) })
	}
	for _, id := range c.IDs {
		c.KillNode(id)
	}
	for _, id := range c.IDs {
		c.StartNode(id)
	}
	w.progress(c, "all nodes were killed")
	w.check(t, c, def)
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
}
