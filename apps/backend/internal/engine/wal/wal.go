// Package wal implements the write-ahead log.
//
// A log is a series of files. Each file starts with a header that names the position before its first
// record, followed by records:
//
//	length (4) | CRC32C (4) | epoch (8) | LSN (8) | type (1) | payload
//
// The length counts the bytes after the checksum. The checksum covers everything except itself.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"vectordb/internal/engine/fsutil"
)

// Pos identifies a record. LSNs are contiguous; epochs never decrease.
type Pos struct {
	Epoch uint64
	LSN   uint64
}

// Less orders positions as elections do: by epoch first, then by LSN.
func (p Pos) Less(o Pos) bool {
	return p.Epoch < o.Epoch || (p.Epoch == o.Epoch && p.LSN < o.LSN)
}

// Record is one log entry. Payload must not be changed after it is appended or read.
type Record struct {
	Pos
	Type    uint8
	Payload []byte
}

// Errors.
var (
	ErrCorrupt   = errors.New("wal: corrupt log")
	ErrFailed    = errors.New("wal: a write or fsync failed; the log must be reopened")
	ErrClosed    = errors.New("wal: closed")
	ErrCompacted = errors.New("wal: record no longer available")
	ErrOrder     = errors.New("wal: record out of order")
	ErrTooLarge  = errors.New("wal: record too large")
)

const (
	magic      = "VDBWAL\x00\x01"
	headerSize = 8 + 8 + 8 + 4
	frameSize  = 8
	fixedSize  = 8 + 8 + 1

	// MaxPayload limits one record.
	MaxPayload = 1 << 20

	defaultFileSize  = 64 << 20
	defaultCacheSize = 8 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Options configures a log.
type Options struct {
	// FileSize is the size after which a new file starts.
	FileSize int64
	// CacheSize is how many payload bytes of the newest records stay in memory for followers.
	CacheSize int
	// Sync replaces (*os.File).Sync in tests.
	Sync func(*os.File) error
}

type file struct {
	name    string
	f       *os.File
	prev    Pos // position before the first record
	offsets []int64
	size    int64
}

func (f *file) last() uint64 { return f.prev.LSN + uint64(len(f.offsets)) }

// epochStart says that records from LSN on belong to Epoch.
type epochStart struct {
	epoch, lsn uint64
}

type chunk struct {
	file *file
	data []byte
}

// Log is safe for concurrent use.
type Log struct {
	dir  string
	opts Options

	mu      sync.Mutex
	work    sync.Cond // signals the writer
	idle    sync.Cond // signals that the writer finished a batch
	files   []*file
	epochs  []epochStart
	last    Pos
	durable uint64
	torn    int64

	cache      []Record // the newest records; always includes every record that is not durable
	cacheBytes int

	queue   []chunk
	done    []func(error)
	target  uint64 // LSN that will be durable after the queue is written
	busy    bool
	err     error
	closing bool
	stopped chan struct{}
}

// Open recovers the log in dir, or creates an empty one.
//
// A damaged record at the end of the newest file is treated as a torn write and cut off. Damage anywhere
// else returns ErrCorrupt; records are never skipped silently.
func Open(dir string, opts Options) (*Log, error) {
	if opts.FileSize <= 0 {
		opts.FileSize = defaultFileSize
	}
	if opts.CacheSize <= 0 {
		opts.CacheSize = defaultCacheSize
	}
	if opts.Sync == nil {
		opts.Sync = (*os.File).Sync
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("wal: create directory: %w", err)
	}
	l := &Log{dir: dir, opts: opts, stopped: make(chan struct{})}
	l.work.L, l.idle.L = &l.mu, &l.mu
	if err := l.recover(); err != nil {
		l.closeFiles()
		return nil, err
	}
	l.durable = l.last.LSN
	go l.writer()
	return l, nil
}

func fileName(first uint64) string { return fmt.Sprintf("%020d.log", first) }

func (l *Log) recover() error {
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return fmt.Errorf("wal: list files: %w", err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	for i, name := range names {
		if err := l.recoverFile(name, i == len(names)-1); err != nil {
			return err
		}
	}
	if len(l.files) == 0 {
		return l.addFile(l.last)
	}
	return nil
}

func (l *Log) recoverFile(name string, newest bool) error {
	path := filepath.Join(l.dir, name)
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("wal: read %s: %w", name, err)
	}
	if len(data) < headerSize {
		if !newest {
			return fmt.Errorf("%w: %s: short header", ErrCorrupt, name)
		}
		// The header is synced before any record is accepted, so nothing acknowledged was in here.
		l.torn += int64(len(data))
		return os.Remove(path)
	}
	prev, err := decodeHeader(data)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrCorrupt, name, err)
	}
	if len(l.files) > 0 && prev != l.last {
		return fmt.Errorf("%w: %s follows %v, but the previous file ends at %v", ErrCorrupt, name, prev, l.last)
	}
	if name != fileName(prev.LSN+1) {
		return fmt.Errorf("%w: %s: name does not match header", ErrCorrupt, name)
	}
	f := &file{name: name, prev: prev, size: headerSize}
	if len(l.files) == 0 {
		l.epochs = []epochStart{{prev.Epoch, prev.LSN}}
	}
	l.last = prev
	l.files = append(l.files, f)
	for int(f.size) < len(data) {
		r, n, ok := decode(data[f.size:])
		if !ok || r.LSN != l.last.LSN+1 || r.Epoch < l.last.Epoch {
			if !newest || validRecordAfter(data[f.size:], l.last.LSN) {
				return fmt.Errorf("%w: %s at byte %d", ErrCorrupt, name, f.size)
			}
			l.torn += int64(len(data)) - f.size
			break
		}
		l.note(f, r, int64(n))
	}
	f.f, err = os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("wal: open %s: %w", name, err)
	}
	if f.size < int64(len(data)) {
		if err := f.f.Truncate(f.size); err != nil {
			return fmt.Errorf("wal: cut torn record: %w", err)
		}
		if err := l.opts.Sync(f.f); err != nil {
			return fmt.Errorf("wal: sync after cut: %w", err)
		}
	}
	return nil
}

// validRecordAfter tells a torn tail from damage in the middle: after a torn write there is nothing
// readable, while damage in the middle is followed by intact records.
func validRecordAfter(b []byte, last uint64) bool {
	for i := 1; i+frameSize+fixedSize <= len(b); i++ {
		if r, _, ok := decode(b[i:]); ok && r.LSN > last {
			return true
		}
	}
	return false
}

// note updates the in-memory index for a record placed at the end of f.
func (l *Log) note(f *file, r Record, size int64) {
	f.offsets = append(f.offsets, f.size)
	f.size += size
	if len(l.epochs) == 0 || l.epochs[len(l.epochs)-1].epoch != r.Epoch {
		l.epochs = append(l.epochs, epochStart{r.Epoch, r.LSN})
	}
	l.last = r.Pos
}

func encodeHeader(prev Pos) []byte {
	b := append(make([]byte, 0, headerSize), magic...)
	b = binary.LittleEndian.AppendUint64(b, prev.Epoch)
	b = binary.LittleEndian.AppendUint64(b, prev.LSN)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

func decodeHeader(b []byte) (Pos, error) {
	if string(b[:8]) != magic {
		return Pos{}, errors.New("not a log file, or an unknown version")
	}
	if crc32.Checksum(b[:headerSize-4], castagnoli) != binary.LittleEndian.Uint32(b[headerSize-4:]) {
		return Pos{}, errors.New("header checksum")
	}
	return Pos{binary.LittleEndian.Uint64(b[8:]), binary.LittleEndian.Uint64(b[16:])}, nil
}

func appendRecord(b []byte, r Record) []byte {
	start := len(b)
	b = binary.LittleEndian.AppendUint32(b, uint32(fixedSize+len(r.Payload)))
	b = append(b, 0, 0, 0, 0)
	b = binary.LittleEndian.AppendUint64(b, r.Epoch)
	b = binary.LittleEndian.AppendUint64(b, r.LSN)
	b = append(b, r.Type)
	b = append(b, r.Payload...)
	binary.LittleEndian.PutUint32(b[start+4:], checksum(b[start:]))
	return b
}

func checksum(frame []byte) uint32 {
	return crc32.Update(crc32.Checksum(frame[:4], castagnoli), castagnoli, frame[frameSize:])
}

// decode reads one record. The payload is a view into b.
func decode(b []byte) (Record, int, bool) {
	if len(b) < frameSize+fixedSize {
		return Record{}, 0, false
	}
	n := int(binary.LittleEndian.Uint32(b))
	if n < fixedSize || n > fixedSize+MaxPayload || frameSize+n > len(b) {
		return Record{}, 0, false
	}
	b = b[:frameSize+n]
	if binary.LittleEndian.Uint32(b[4:]) != checksum(b) {
		return Record{}, 0, false
	}
	return Record{
		Pos:     Pos{binary.LittleEndian.Uint64(b[8:]), binary.LittleEndian.Uint64(b[16:])},
		Type:    b[24],
		Payload: b[25:len(b):len(b)],
	}, len(b), true
}

// addFile starts a new file whose records follow prev.
func (l *Log) addFile(prev Pos) error {
	f := &file{name: fileName(prev.LSN + 1), prev: prev, size: headerSize}
	h, err := os.OpenFile(filepath.Join(l.dir, f.name), os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("wal: create file: %w", err)
	}
	f.f = h
	if _, err := h.Write(encodeHeader(prev)); err != nil {
		h.Close()
		return fmt.Errorf("wal: write header: %w", err)
	}
	if err := l.opts.Sync(h); err != nil {
		h.Close()
		return fmt.Errorf("wal: sync header: %w", err)
	}
	if err := fsutil.SyncDir(l.dir); err != nil {
		h.Close()
		return err
	}
	l.files = append(l.files, f)
	if len(l.epochs) == 0 {
		l.epochs = []epochStart{{prev.Epoch, prev.LSN}}
	}
	return nil
}

// Append adds records in order and returns at once. done is called when they are durable, or with an
// error. Records from several calls share one fsync.
func (l *Log) Append(recs []Record, done func(error)) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.usable(); err != nil {
		return err
	}
	prev := l.last
	for _, r := range recs {
		if len(r.Payload) > MaxPayload {
			return ErrTooLarge
		}
		if r.LSN != prev.LSN+1 || r.Epoch < prev.Epoch {
			return fmt.Errorf("%w: %v after %v", ErrOrder, r.Pos, prev)
		}
		prev = r.Pos
	}
	for _, r := range recs {
		f := l.files[len(l.files)-1]
		if f.size >= l.opts.FileSize {
			if err := l.addFile(l.last); err != nil {
				l.err = fmt.Errorf("%w: %w", ErrFailed, err)
				return l.err
			}
			f = l.files[len(l.files)-1]
		}
		if n := len(l.queue); n == 0 || l.queue[n-1].file != f {
			l.queue = append(l.queue, chunk{file: f})
		}
		c := &l.queue[len(l.queue)-1]
		before := len(c.data)
		c.data = appendRecord(c.data, r)
		l.note(f, r, int64(len(c.data)-before))
		l.cache = append(l.cache, r)
		l.cacheBytes += len(r.Payload)
	}
	l.target = l.last.LSN
	if done != nil {
		l.done = append(l.done, done)
	}
	l.work.Signal()
	return nil
}

// AppendSync adds records and waits until they are durable.
func (l *Log) AppendSync(recs []Record) error {
	ch := make(chan error, 1)
	if err := l.Append(recs, func(err error) { ch <- err }); err != nil {
		return err
	}
	return <-ch
}

func (l *Log) usable() error {
	if l.closing {
		return ErrClosed
	}
	return l.err
}

// writer performs group commit: it takes everything that is waiting, writes it and syncs once. It never
// waits for more records to arrive, so an idle log adds no delay.
func (l *Log) writer() {
	defer close(l.stopped)
	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		for len(l.queue) == 0 && len(l.done) == 0 && !l.closing {
			l.work.Wait()
		}
		if len(l.queue) == 0 && len(l.done) == 0 {
			return
		}
		queue, done, target, err := l.queue, l.done, l.target, l.err
		l.queue, l.done, l.busy = nil, nil, true
		l.mu.Unlock()
		if err == nil {
			err = l.write(queue)
		}
		l.mu.Lock()
		if err == nil {
			l.durable = target
			l.trimCache()
		} else if l.err == nil {
			// Retrying fsync is unsafe: the system may already have dropped the dirty pages.
			l.err = fmt.Errorf("%w: %w", ErrFailed, err)
		}
		err = l.err
		l.mu.Unlock()
		for _, f := range done {
			f(err)
		}
		l.mu.Lock()
		l.busy = false
		l.idle.Broadcast()
	}
}

func (l *Log) write(queue []chunk) error {
	for _, c := range queue {
		if _, err := c.file.f.Seek(0, 2); err != nil {
			return err
		}
		if _, err := c.file.f.Write(c.data); err != nil {
			return err
		}
		if err := l.opts.Sync(c.file.f); err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) trimCache() {
	drop := 0
	for l.cacheBytes > l.opts.CacheSize && drop < len(l.cache) && l.cache[drop].LSN <= l.durable {
		l.cacheBytes -= len(l.cache[drop].Payload)
		drop++
	}
	if drop > 0 {
		clear(l.cache[:drop])
		l.cache = l.cache[drop:]
	}
}

// waitIdle waits until every queued record is written. The caller holds mu.
func (l *Log) waitIdle() {
	for l.busy || len(l.queue) > 0 || len(l.done) > 0 {
		l.idle.Wait()
	}
}

// Last returns the position of the newest record, durable or not.
func (l *Log) Last() Pos { l.mu.Lock(); defer l.mu.Unlock(); return l.last }

// Durable returns the LSN up to which records are on disk.
func (l *Log) Durable() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.durable }

// First returns the LSN of the oldest available record. It is Last().LSN+1 for an empty log.
func (l *Log) First() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.files[0].prev.LSN + 1 }

// TornBytes returns how many bytes recovery cut off.
func (l *Log) TornBytes() int64 { return l.torn }

// SizeBytes returns the size of all files.
func (l *Log) SizeBytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var n int64
	for _, f := range l.files {
		n += f.size
	}
	return n
}

// EpochAt returns the epoch of a record. It also knows the position just before the first record.
func (l *Log) EpochAt(lsn uint64) (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epochAt(lsn)
}

func (l *Log) epochAt(lsn uint64) (uint64, bool) {
	if lsn < l.files[0].prev.LSN || lsn > l.last.LSN {
		return 0, false
	}
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].lsn > lsn })
	return l.epochs[i-1].epoch, true
}

// Read returns records from LSN from on. It returns at least one record if there is one, and otherwise
// stops before exceeding maxBytes of payload.
func (l *Log) Read(from uint64, maxBytes int) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if from <= l.files[0].prev.LSN {
		return nil, ErrCompacted
	}
	if from > l.last.LSN {
		return nil, nil
	}
	if len(l.cache) > 0 && from >= l.cache[0].LSN {
		var out []Record
		for _, r := range l.cache[from-l.cache[0].LSN:] {
			if maxBytes -= len(r.Payload); maxBytes < 0 && len(out) > 0 {
				break
			}
			out = append(out, r)
		}
		return out, nil
	}
	i := sort.Search(len(l.files), func(i int) bool { return l.files[i].last() >= from })
	f := l.files[i]
	at := int(from - f.prev.LSN - 1)
	end, stop := f.size, len(f.offsets)
	for j := at + 1; j < len(f.offsets); j++ {
		if f.offsets[j]-f.offsets[at] > int64(maxBytes) {
			end, stop = f.offsets[j], j
			break
		}
	}
	// Records that are not durable yet may not be in the file. They are always in the cache.
	if len(l.cache) > 0 && f.prev.LSN+uint64(stop) >= l.cache[0].LSN {
		stop = int(l.cache[0].LSN - f.prev.LSN - 1)
		end = f.offsets[stop]
	}
	buf := make([]byte, end-f.offsets[at])
	if _, err := f.f.ReadAt(buf, f.offsets[at]); err != nil {
		return nil, fmt.Errorf("wal: read %s: %w", f.name, err)
	}
	out := make([]Record, 0, stop-at)
	for len(buf) > 0 {
		r, n, ok := decode(buf)
		if !ok || r.LSN != from+uint64(len(out)) {
			return nil, fmt.Errorf("%w: %s changed after it was opened", ErrCorrupt, f.name)
		}
		out = append(out, r)
		buf = buf[n:]
	}
	return out, nil
}

// TruncateAfter removes every record after lsn.
func (l *Log) TruncateAfter(lsn uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.waitIdle()
	if err := l.usable(); err != nil {
		return err
	}
	if lsn >= l.last.LSN {
		return nil
	}
	epoch, ok := l.epochAt(lsn)
	if !ok {
		return ErrCompacted
	}
	// Newest first: if this is interrupted, what remains is still a valid log.
	for len(l.files) > 1 && l.files[len(l.files)-1].prev.LSN >= lsn {
		f := l.files[len(l.files)-1]
		l.files = l.files[:len(l.files)-1]
		f.f.Close()
		if err := os.Remove(filepath.Join(l.dir, f.name)); err != nil {
			return l.fail(err)
		}
	}
	f := l.files[len(l.files)-1]
	if keep := int(lsn - f.prev.LSN); keep < len(f.offsets) {
		f.size = f.offsets[keep]
		f.offsets = f.offsets[:keep]
		if err := f.f.Truncate(f.size); err != nil {
			return l.fail(err)
		}
		if err := l.opts.Sync(f.f); err != nil {
			return l.fail(err)
		}
	}
	if err := fsutil.SyncDir(l.dir); err != nil {
		return l.fail(err)
	}
	l.last = Pos{epoch, lsn}
	l.durable = lsn
	l.target = lsn
	for len(l.epochs) > 1 && l.epochs[len(l.epochs)-1].lsn > lsn {
		l.epochs = l.epochs[:len(l.epochs)-1]
	}
	for len(l.cache) > 0 && l.cache[len(l.cache)-1].LSN > lsn {
		l.cacheBytes -= len(l.cache[len(l.cache)-1].Payload)
		l.cache = l.cache[:len(l.cache)-1]
	}
	return nil
}

// Err returns the error after which the log accepts nothing more, or nil.
func (l *Log) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (l *Log) fail(err error) error {
	l.err = fmt.Errorf("%w: %w", ErrFailed, err)
	return l.err
}

// TruncateBefore removes whole files that hold only records up to and including lsn.
func (l *Log) TruncateBefore(lsn uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for len(l.files) > 1 && l.files[0].last() <= min(lsn, l.durable) {
		f := l.files[0]
		f.f.Close()
		if err := os.Remove(filepath.Join(l.dir, f.name)); err != nil {
			return l.fail(err)
		}
		l.files = l.files[1:]
	}
	base := l.files[0].prev
	for len(l.epochs) > 1 && l.epochs[1].lsn <= base.LSN {
		l.epochs = l.epochs[1:]
	}
	return nil
}

// Reset removes everything and continues after pos. It is used when a snapshot replaces the data.
func (l *Log) Reset(pos Pos) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.waitIdle()
	if err := l.usable(); err != nil {
		return err
	}
	for len(l.files) > 0 {
		f := l.files[len(l.files)-1]
		f.f.Close()
		if err := os.Remove(filepath.Join(l.dir, f.name)); err != nil {
			return l.fail(err)
		}
		l.files = l.files[:len(l.files)-1]
	}
	l.epochs, l.cache, l.cacheBytes = nil, nil, 0
	l.last, l.durable, l.target = pos, pos.LSN, pos.LSN
	if err := l.addFile(pos); err != nil {
		return l.fail(err)
	}
	return nil
}

// Close writes what is queued and closes the files.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		return nil
	}
	l.closing = true
	l.work.Signal()
	l.mu.Unlock()
	<-l.stopped
	l.closeFiles()
	return nil
}

func (l *Log) closeFiles() {
	for _, f := range l.files {
		if f.f != nil {
			f.f.Close()
		}
	}
}
