// Package blockfile stores immutable data with checksums:
//
//	header (64 bytes) | data | CRC32C of each 1 MiB block of data
//
// The data starts at a multiple of 64 bytes, so a mapped file can be viewed as float32 values.
package blockfile

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/edsrzf/mmap-go"
)

// ErrCorrupt reports a file that does not match its checksums.
var ErrCorrupt = errors.New("blockfile: corrupt file")

const (
	magic      = "VDBBLK\x00\x01"
	headerSize = 64
	blockSize  = 1 << 20
	crcAt      = headerSize - 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Kind says what a file holds, so that files cannot be mixed up.
type Kind uint32

type writer struct {
	w    *bufio.Writer
	n    uint64
	crc  uint32
	fill int
	sums []byte
}

func (w *writer) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		part := p[:min(len(p), blockSize-w.fill)]
		if _, err := w.w.Write(part); err != nil {
			return 0, err
		}
		w.crc = crc32.Update(w.crc, castagnoli, part)
		w.n += uint64(len(part))
		if w.fill += len(part); w.fill == blockSize {
			w.endBlock()
		}
		p = p[len(part):]
	}
	return total, nil
}

func (w *writer) endBlock() {
	w.sums = binary.LittleEndian.AppendUint32(w.sums, w.crc)
	w.crc, w.fill = 0, 0
}

func header(kind Kind, n uint64) []byte {
	h := make([]byte, headerSize)
	copy(h, magic)
	binary.LittleEndian.PutUint32(h[8:], uint32(kind))
	binary.LittleEndian.PutUint64(h[16:], n)
	binary.LittleEndian.PutUint32(h[crcAt:], crc32.Checksum(h[:crcAt], castagnoli))
	return h
}

// Write creates a file and syncs it.
func Write(path string, kind Kind, body func(io.Writer) error) (err error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("blockfile: create: %w", err)
	}
	defer func() {
		if cerr := f.Close(); err == nil && cerr != nil {
			err = fmt.Errorf("blockfile: close: %w", cerr)
		}
	}()
	w := &writer{w: bufio.NewWriterSize(f, 256<<10)}
	if _, err = w.w.Write(make([]byte, headerSize)); err == nil {
		err = body(w)
	}
	if err == nil {
		if w.fill > 0 {
			w.endBlock()
		}
		_, err = w.w.Write(w.sums)
	}
	if err == nil {
		err = w.w.Flush()
	}
	// The header is written last: a file without a valid header was never finished.
	if err == nil {
		_, err = f.WriteAt(header(kind, w.n), 0)
	}
	if err == nil {
		err = f.Sync()
	}
	if err != nil {
		return fmt.Errorf("blockfile: write: %w", err)
	}
	return nil
}

// WriteBytes creates a file from a byte slice.
func WriteBytes(path string, kind Kind, data []byte) error {
	return Write(path, kind, func(w io.Writer) error { _, err := w.Write(data); return err })
}

func check(b []byte, kind Kind) ([]byte, error) {
	if len(b) < headerSize || string(b[:8]) != magic ||
		crc32.Checksum(b[:crcAt], castagnoli) != binary.LittleEndian.Uint32(b[crcAt:]) {
		return nil, fmt.Errorf("%w: header", ErrCorrupt)
	}
	if got := Kind(binary.LittleEndian.Uint32(b[8:])); got != kind {
		return nil, fmt.Errorf("%w: kind %d, want %d", ErrCorrupt, got, kind)
	}
	n := binary.LittleEndian.Uint64(b[16:])
	blocks := (n + blockSize - 1) / blockSize
	if n > uint64(len(b)) || uint64(len(b)) != headerSize+n+4*blocks {
		return nil, fmt.Errorf("%w: length", ErrCorrupt)
	}
	data, sums := b[headerSize:headerSize+n:headerSize+n], b[headerSize+n:]
	for i := range blocks {
		block := data[i*blockSize : min((i+1)*blockSize, n)]
		if crc32.Checksum(block, castagnoli) != binary.LittleEndian.Uint32(sums[4*i:]) {
			return nil, fmt.Errorf("%w: block %d", ErrCorrupt, i)
		}
	}
	return data, nil
}

// Read loads and checks a file.
func Read(path string, kind Kind) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("blockfile: read: %w", err)
	}
	return check(b, kind)
}

// Mapped is a file mapped into memory.
type Mapped struct {
	Data []byte
	m    mmap.MMap
}

// Map maps and checks a file.
func Map(path string, kind Kind) (*Mapped, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("blockfile: open: %w", err)
	}
	defer f.Close() // the mapping stays valid without the descriptor
	if st, err := f.Stat(); err != nil || st.Size() < headerSize {
		return nil, fmt.Errorf("%w: too short", ErrCorrupt)
	}
	m, err := mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("blockfile: map: %w", err)
	}
	data, err := check(m, kind)
	if err != nil {
		_ = m.Unmap()
		return nil, err
	}
	return &Mapped{Data: data, m: m}, nil
}

// Close unmaps the file. Data must not be used afterwards.
func (m *Mapped) Close() error {
	m.Data = nil
	return m.m.Unmap()
}
