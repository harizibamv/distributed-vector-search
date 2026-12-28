package shard

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"vectordb/internal/engine/blockfile"
	"vectordb/internal/engine/fsutil"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/wal"
)

const manifestFile = "MANIFEST"

// manifest names the files that make up a shard. Replacing it atomically is what commits a flush, a fold
// or a compaction.
//
// Rows from operations up to Checkpoint are in the listed segments. Delete marks and patches are as of
// Applied, which can be later. Recovery replays the log from Checkpoint to at least Applied; repeating
// those operations in order ends in the same state.
type manifest struct {
	NextID     uint64            `json:"next_id"`
	Checkpoint wal.Pos           `json:"checkpoint"`
	Applied    uint64            `json:"applied"`
	Segments   []manifestSegment `json:"segments"`
}

type manifestSegment struct {
	ID      uint64            `json:"id"`
	Columns uint64            `json:"columns"`
	Deleted []uint64          `json:"deleted,omitempty"`
	Overlay []manifestOverlay `json:"overlay,omitempty"`
}

type manifestOverlay struct {
	Row   uint32 `json:"row"`
	Attrs []byte `json:"attrs"`
}

func readManifest(dir string) (*manifest, error) {
	data, err := blockfile.Read(filepath.Join(dir, manifestFile), kindManifest)
	if errors.Is(err, os.ErrNotExist) {
		return &manifest{NextID: 1}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	m := &manifest{}
	if err := json.Unmarshal(data, m); err != nil {
		return nil, fmt.Errorf("%w: manifest: %w", blockfile.ErrCorrupt, err)
	}
	return m, nil
}

func writeManifest(dir string, m *manifest) error {
	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("shard: encode manifest: %w", err)
	}
	path := filepath.Join(dir, manifestFile)
	if err := blockfile.WriteBytes(path+".tmp", kindManifest, data); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return fmt.Errorf("shard: replace manifest: %w", err)
	}
	return fsutil.SyncDir(dir)
}

// currentManifest describes the state now. The caller holds maint, so the segment list is stable.
func (s *Shard) currentManifest() *manifest {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := &manifest{NextID: s.nextID, Checkpoint: s.checkpoint, Applied: s.applied}
	for _, g := range s.segments {
		ms := manifestSegment{ID: g.segID, Columns: g.state.gen}
		if g.deleted.Count() > 0 {
			ms.Deleted = g.deleted.Words()
		}
		for row, a := range g.state.overlay {
			if !g.deleted.Has(row) {
				ms.Overlay = append(ms.Overlay, manifestOverlay{row, schema.AppendAttrs(nil, a)})
			}
		}
		m.Segments = append(m.Segments, ms)
	}
	return m
}
