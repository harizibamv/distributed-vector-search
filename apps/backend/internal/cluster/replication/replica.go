package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/engine/blockfile"
	"vectordb/internal/engine/fsutil"
	"vectordb/internal/engine/shard"
	"vectordb/internal/engine/wal"
	"vectordb/internal/vector"
)

// Timing.
const (
	heartbeatEvery = 150 * time.Millisecond
	appendTimeout  = time.Second
	reportEvery    = 100 * time.Millisecond
	reportTimeout  = 2 * time.Second
	retryAfter     = time.Second // before a failed replica is opened again
)

// Key names a shard.
type Key struct {
	Collection string
	Shard      int
}

func (k Key) String() string { return fmt.Sprintf("%s/%d", k.Collection, k.Shard) }

// Transport sends messages to other nodes.
type Transport interface {
	Append(ctx context.Context, node string, k Key, r *AppendRequest) (*AppendResponse, error)
	// FetchSnapshot downloads a snapshot into dst and returns the record it ends with.
	FetchSnapshot(ctx context.Context, node string, k Key, dst string) (wal.Pos, error)
}

// Metadata applies changes through the metadata group. It returns the shard's epoch after the change.
type Metadata interface {
	Apply(ctx context.Context, c *metadata.Command) (epoch uint64, err error)
}

// Options configures a replica.
type Options struct {
	Key       Key
	Self      string
	Dir       string
	Ack       string
	Shard     shard.Options
	Transport Transport
	Metadata  Metadata
	Log       zerolog.Logger
}

// ErrNotReady means that the replica is starting, copying a snapshot or has failed.
var ErrNotReady = errors.New("replication: replica not ready")

// Replica is one copy of a shard with everything that keeps it up to date.
//
// Its directory holds "replica.json" (identity and promises), "data" (the shard), and while a snapshot is
// installed "incoming" (being downloaded) or "ready" (complete, about to replace "data").
type Replica struct {
	o   Options
	log zerolog.Logger

	ctx    context.Context //nolint:containedctx // ends background work
	cancel context.CancelFunc
	wg     sync.WaitGroup
	wake   chan struct{} // something may have become durable or committed

	// open is held for reading while the shard is in use, and for writing while it is replaced.
	open    sync.RWMutex
	shard   *shard.Shard
	core    *Core
	failure error
	// current is core for the shard's own goroutines. They must not take open, because closing waits for them.
	current atomic.Pointer[Core]

	mu       sync.Mutex
	applied  *sync.Cond // on mu: the applied LSN changed, or the primary stepped down
	version  uint64
	cfg      metadata.Shard
	config   bool
	waiters  map[uint64]*waiter // by first LSN
	senders  map[string]*sender
	fetching bool
}

type identity struct {
	Instance   string `json:"instance"`
	Registered bool   `json:"registered"`
	Hard       Hard   `json:"hard"`
}

type waiter struct {
	epoch, first, last uint64
	results            []shard.Result
	done               chan error
}

type sender struct {
	wake   chan struct{}
	cancel context.CancelFunc
}

// Start opens or creates a replica in the background.
func Start(o Options) *Replica {
	ctx, cancel := context.WithCancel(context.Background())
	r := &Replica{
		o: o, log: o.Log.With().Stringer("shard", o.Key).Logger(), ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1),
		waiters: map[uint64]*waiter{}, senders: map[string]*sender{},
	}
	r.applied = sync.NewCond(&r.mu)
	r.wg.Go(r.run)
	return r
}

// Close stops the replica. Its data stays.
func (r *Replica) Close() {
	r.cancel()
	r.ping()
	r.wg.Wait()
	r.closeShard(context.Canceled)
}

// Remove closes the replica and deletes its data.
func (r *Replica) Remove() error {
	r.Close()
	return os.RemoveAll(r.o.Dir)
}

func (r *Replica) ping() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Replica) path(name string) string { return filepath.Join(r.o.Dir, name) }

func (r *Replica) saveIdentity(id identity) error {
	b, err := json.Marshal(id)
	if err != nil {
		return fmt.Errorf("replication: encode identity: %w", err)
	}
	if err := fsutil.WriteFileAtomic(r.path("replica.json"), b); err != nil {
		return fmt.Errorf("replication: store identity: %w", err)
	}
	return nil
}

func (r *Replica) loadIdentity() (identity, error) {
	var id identity
	b, err := os.ReadFile(r.path("replica.json"))
	if errors.Is(err, os.ErrNotExist) {
		return id, nil
	}
	if err == nil {
		err = json.Unmarshal(b, &id)
	}
	if err != nil {
		return id, fmt.Errorf("replication: read identity: %w", err)
	}
	return id, nil
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// openShard prepares the directory and opens the shard. It runs without the lock, because recovery can take
// long, and nobody else uses the files while core is nil.
func (r *Replica) openShard() error {
	if err := os.MkdirAll(r.o.Dir, 0o750); err != nil {
		return fmt.Errorf("replication: create directory: %w", err)
	}
	if err := os.RemoveAll(r.path("incoming")); err != nil {
		return fmt.Errorf("replication: remove partial snapshot: %w", err)
	}
	if exists(r.path("ready")) { // finish an interrupted installation
		if err := r.swap(); err != nil {
			return err
		}
	}
	id, err := r.loadIdentity()
	if err != nil {
		return err
	}
	if id.Registered && !exists(r.path("data")) {
		id = identity{} // the data is gone, so this is a new replica
	}
	if !id.Registered {
		if id, err = r.register(id); err != nil {
			return err
		}
	}
	o := r.o.Shard
	o.Logger = r.log
	o.RetainLSN = r.retain
	s, err := shard.Open(r.path("data"), o)
	if errors.Is(err, wal.ErrCorrupt) || errors.Is(err, blockfile.ErrCorrupt) {
		// Never serve damaged data. Start over as an empty replica; the primary sends everything again.
		r.log.Error().Err(err).Msg("replica is damaged and will be rebuilt from the primary")
		if err := os.RemoveAll(r.path("data")); err != nil {
			return fmt.Errorf("replication: remove damaged data: %w", err)
		}
		return errReopen
	}
	if err != nil {
		return err
	}
	core := NewCore(CoreOptions{
		Self: r.o.Self, Instance: id.Instance, Ack: r.o.Ack, Log: s.Log(), Hard: id.Hard, Applied: s.Applied(), Now: time.Now(),
		Notify: r.ping,
		Persist: func(h Hard) error {
			next := id
			next.Hard = h
			if err := r.saveIdentity(next); err != nil {
				return err
			}
			id = next // Core serialises these calls
			return nil
		},
	})
	r.open.Lock()
	r.shard, r.core, r.failure = s, core, nil
	r.current.Store(core)
	r.open.Unlock()
	return nil
}

// errReopen means that the replica can be opened again at once.
var errReopen = errors.New("replication: data was replaced")

// register gives a new, empty replica its identity. The metadata group must know it before it takes part, because
// a replica that lost its data may not vote or be counted.
func (r *Replica) register(id identity) (identity, error) {
	if id.Instance == "" {
		id = identity{Instance: uuid.NewString()}
		if err := r.saveIdentity(id); err != nil {
			return id, err
		}
	}
	ctx, cancel := context.WithTimeout(r.ctx, reportTimeout)
	defer cancel()
	epoch, err := r.o.Metadata.Apply(ctx, &metadata.Command{
		Type: metadata.CmdOpenReplica, Collection: r.o.Key.Collection, Shard: r.o.Key.Shard, NodeID: r.o.Self, Instance: id.Instance,
	})
	if err != nil {
		return id, fmt.Errorf("replication: register: %w", err)
	}
	if err := os.MkdirAll(r.path("data"), 0o750); err != nil {
		return id, fmt.Errorf("replication: create data: %w", err)
	}
	// The old instance may have promised anything up to the current epoch.
	id.Registered, id.Hard = true, Hard{Promised: epoch}
	return id, r.saveIdentity(id)
}

func (r *Replica) swap() error {
	if err := os.RemoveAll(r.path("data")); err != nil {
		return fmt.Errorf("replication: remove old data: %w", err)
	}
	if err := os.Rename(r.path("ready"), r.path("data")); err != nil {
		return fmt.Errorf("replication: install snapshot: %w", err)
	}
	return fsutil.SyncDir(r.o.Dir)
}

func (r *Replica) closeShard(cause error) {
	r.open.Lock()
	s := r.shard
	r.shard, r.core, r.failure = nil, nil, cause
	r.current.Store(nil)
	r.open.Unlock()
	r.stopSenders()
	r.failWaiters(func(*waiter) bool { return true })
	if s != nil {
		if err := s.Close(); err != nil {
			r.log.Warn().Err(err).Msg("cannot close the shard cleanly")
		}
	}
	r.mu.Lock()
	r.applied.Broadcast()
	r.mu.Unlock()
}

// run keeps the replica open, applies what is committed and reports to the metadata group.
func (r *Replica) run() {
	report := time.NewTicker(reportEvery)
	defer report.Stop()
	for r.ctx.Err() == nil {
		err := r.openShard()
		if err == nil {
			r.configure()
			err = r.serve(report.C)
		}
		if r.ctx.Err() != nil {
			return
		}
		r.closeShard(err)
		r.stepDown(err)
		if !errors.Is(err, errReopen) {
			r.log.Error().Err(err).Msg("replica stopped; will open it again")
			select {
			case <-r.ctx.Done():
			case <-time.After(retryAfter):
			}
		}
	}
}

func (r *Replica) serve(tick <-chan time.Time) error {
	reporting := make(chan struct{}, 1)
	for {
		select {
		case <-r.ctx.Done():
			return nil
		case <-r.wake:
			if err := r.apply(); err != nil {
				return err
			}
		case <-tick:
			if err := r.apply(); err != nil {
				return err
			}
			select {
			case reporting <- struct{}{}:
				r.wg.Go(func() { r.report(); <-reporting })
			default: // the last report is still on its way
			}
		}
	}
}

// stepDown asks for another primary if this replica led and cannot go on, for example because its disk is full.
func (r *Replica) stepDown(cause error) {
	r.mu.Lock()
	cfg := r.cfg
	r.mu.Unlock()
	if cfg.Primary == r.o.Self && !errors.Is(cause, errReopen) {
		r.change(&metadata.Command{Type: metadata.CmdBeginElection, Epoch: cfg.Epoch}, "give up leading")
	}
}

// view returns the parts of an open replica. The caller must call release.
func (r *Replica) view() (s *shard.Shard, c *Core, release func(), err error) {
	r.open.RLock()
	if r.core == nil {
		err := r.failure
		r.open.RUnlock()
		return nil, nil, nil, errors.Join(ErrNotReady, err)
	}
	return r.shard, r.core, r.open.RUnlock, nil
}

// apply makes committed records visible and wakes everyone who waits for them.
func (r *Replica) apply() error {
	s, c, release, err := r.view()
	if err != nil {
		return err
	}
	defer release()
	if err := s.Err(); err != nil {
		return err
	}
	before := c.Status(time.Now())
	commit := c.Advance(time.Now())
	err = s.CommitTo(commit, func(lsn uint64, res shard.Result) {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, w := range r.waiters { // few: one for each write in progress
			if lsn >= w.first && lsn <= w.last {
				w.results[lsn-w.first] = res
			}
		}
	})
	if err != nil {
		return err
	}
	applied := s.Applied()
	c.SetApplied(applied)
	r.mu.Lock()
	for first, w := range r.waiters {
		if w.last > applied {
			continue
		}
		var err error
		if e, ok := s.Log().EpochAt(w.last); !ok || e != w.epoch {
			err = vector.ErrUnknownOutcome // another primary's record took this place
		}
		w.done <- err
		delete(r.waiters, first)
	}
	r.applied.Broadcast()
	r.mu.Unlock()
	if commit > before.Commit {
		r.wakeSenders() // followers learn quickly what they may show
	}
	return nil
}

func (r *Replica) failWaiters(which func(*waiter) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for first, w := range r.waiters {
		if which(w) {
			w.done <- vector.ErrUnknownOutcome
			delete(r.waiters, first)
		}
	}
}

// Configure takes over a newer shard map.
func (r *Replica) Configure(version uint64, cfg metadata.Shard) {
	r.mu.Lock()
	if r.config && version < r.version {
		r.mu.Unlock()
		return
	}
	r.version, r.cfg, r.config = version, cfg, true
	r.mu.Unlock()
	r.configure()
}

func (r *Replica) configure() {
	r.mu.Lock()
	version, cfg, ok := r.version, r.cfg, r.config
	r.mu.Unlock()
	if !ok {
		return
	}
	_, c, release, err := r.view()
	if err != nil {
		return
	}
	defer release()
	switch err := c.SetConfig(version, cfg); {
	case errors.Is(err, ErrNeedElection):
		r.wg.Go(func() {
			r.change(&metadata.Command{Type: metadata.CmdBeginElection, Epoch: cfg.Epoch}, "ask for an election")
		})
	case err != nil:
		r.log.Error().Err(err).Msg("cannot take over the shard map")
	}
	r.updateSenders(c)
	r.ping()
}

func (r *Replica) change(c *metadata.Command, what string) {
	ctx, cancel := context.WithTimeout(r.ctx, reportTimeout)
	defer cancel()
	c.Collection, c.Shard = r.o.Key.Collection, r.o.Key.Shard
	if _, err := r.o.Metadata.Apply(ctx, c); err != nil && !errors.Is(err, metadata.ErrRefused) && r.ctx.Err() == nil {
		r.log.Warn().Err(err).Msg("cannot " + what + "; will try again")
	}
}

// report tells the metadata group what only this replica knows.
func (r *Replica) report() {
	_, c, release, err := r.view()
	if err != nil {
		return
	}
	st := c.Status(time.Now())
	release()
	r.mu.Lock()
	cfg := r.cfg
	r.mu.Unlock()
	if cfg.Holds(r.o.Self) && cfg.Instances[r.o.Self] != st.Instance {
		r.change(&metadata.Command{Type: metadata.CmdOpenReplica, NodeID: r.o.Self, Instance: st.Instance}, "register again")
	}
	if !st.Leading {
		return
	}
	if st.Active && !st.Known {
		r.change(&metadata.Command{Type: metadata.CmdActivated, NodeID: r.o.Self, Epoch: st.Epoch}, "report the new epoch")
	}
	for _, p := range st.Ready {
		r.change(&metadata.Command{Type: metadata.CmdReplicaReady, NodeID: p.Node, Instance: p.Instance, Epoch: st.Epoch}, "report a complete replica")
	}
}

// Senders: one goroutine for each follower.

func (r *Replica) updateSenders(c *Core) {
	st := c.Status(time.Now())
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, s := range r.senders {
		if _, ok := st.Peers[id]; !ok {
			s.cancel()
			delete(r.senders, id)
		}
	}
	for id := range st.Peers {
		if r.senders[id] == nil && r.ctx.Err() == nil {
			ctx, cancel := context.WithCancel(r.ctx)
			s := &sender{wake: make(chan struct{}, 1), cancel: cancel}
			r.senders[id] = s
			r.wg.Go(func() { r.send(ctx, id, s) })
		}
	}
}

func (r *Replica) stopSenders() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, s := range r.senders {
		s.cancel()
		delete(r.senders, id)
	}
}

func (r *Replica) wakeSenders() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.senders {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

func (r *Replica) send(ctx context.Context, to string, s *sender) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	down := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
			if down {
				continue // wait for the timer
			}
		case <-timer.C:
		}
		more := true
		for more && ctx.Err() == nil {
			var err error
			more, err = r.sendOnce(ctx, to)
			if (err != nil) != down && ctx.Err() == nil {
				down = err != nil
				r.log.Info().Err(err).Str("follower", to).Bool("reachable", !down).Msg("follower changed state")
			}
		}
		timer.Reset(heartbeatEvery)
	}
}

func (r *Replica) sendOnce(ctx context.Context, to string) (more bool, err error) {
	_, c, release, err := r.view()
	if err != nil {
		return false, nil
	}
	req, err := c.PrepareAppend(to)
	release()
	if errors.Is(err, wal.ErrCompacted) {
		return true, nil
	}
	if err != nil || req == nil {
		return false, err
	}
	sent := time.Now()
	ctx, cancel := context.WithTimeout(ctx, appendTimeout)
	defer cancel()
	res, err := r.o.Transport.Append(ctx, to, r.o.Key, req)
	if err != nil {
		return false, err
	}
	c.HandleResponse(to, req.Epoch, sent, res)
	r.ping()
	// Continue at once if the follower needs an earlier position, or if there is more to send.
	return res.Promised <= req.Epoch && (!res.OK || res.Match < c.Status(sent).Last.LSN), nil
}

// HandleAppend answers the primary's request from.
func (r *Replica) HandleAppend(ctx context.Context, from string, req *AppendRequest) (*AppendResponse, error) {
	_, c, release, err := r.view()
	if err != nil {
		return nil, err
	}
	defer release()
	done := make(chan error, 1)
	res, err := c.HandleAppend(req, time.Now(), done)
	if errors.Is(err, ErrNeedSnapshot) || errors.Is(err, ErrDiverged) {
		r.fetch(from)
		return nil, err
	}
	if err != nil {
		r.log.Error().Err(err).Msg("cannot store records")
		return nil, err
	}
	r.ping()
	return res, wait(ctx, done, res.OK)
}

func wait(ctx context.Context, done <-chan error, needed bool) error {
	if !needed {
		return nil
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HandleAcceptEpoch answers the metadata leader.
func (r *Replica) HandleAcceptEpoch(ctx context.Context, epoch uint64) (*Vote, error) {
	_, c, release, err := r.view()
	if err != nil {
		return nil, err
	}
	defer release()
	done := make(chan error, 1)
	v, err := c.HandleAcceptEpoch(epoch, time.Now(), done)
	if err != nil {
		return nil, err
	}
	if v.WasPrimary {
		r.failWaiters(func(w *waiter) bool { return w.epoch < epoch })
	}
	return v, wait(ctx, done, v.OK)
}

// fetch downloads a snapshot from a node and installs it, once at a time.
func (r *Replica) fetch(from string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fetching || r.ctx.Err() != nil {
		return
	}
	r.fetching = true
	r.wg.Go(func() {
		defer func() {
			r.mu.Lock()
			r.fetching = false
			r.mu.Unlock()
		}()
		start := time.Now()
		installed, err := r.install(from)
		if r.ctx.Err() == nil && (err != nil || installed) {
			r.log.Info().Err(err).Str("from", from).Dur("took", time.Since(start)).Msg("snapshot")
		}
	})
}

func (r *Replica) install(from string) (bool, error) {
	incoming := r.path("incoming")
	if err := os.RemoveAll(incoming); err != nil {
		return false, fmt.Errorf("replication: remove partial snapshot: %w", err)
	}
	end, err := r.o.Transport.FetchSnapshot(r.ctx, from, r.o.Key, incoming)
	if err != nil {
		return false, err
	}
	// From here on nothing may be added to the log, so take the replica out of use first.
	r.open.Lock()
	defer r.open.Unlock()
	if r.core == nil {
		return false, ErrNotReady
	}
	if err := r.shard.Log().AppendSync(nil); err != nil {
		return false, err
	}
	if !SafeToInstall(r.shard.Log(), end) {
		return false, os.RemoveAll(incoming)
	}
	if err := os.Rename(incoming, r.path("ready")); err != nil {
		return false, fmt.Errorf("replication: keep snapshot: %w", err)
	}
	if err := fsutil.SyncDir(r.o.Dir); err != nil {
		return false, err
	}
	// The main loop sees the closed shard, and opening it again finishes the installation.
	if err := r.shard.Close(); err != nil {
		return false, err
	}
	r.core, r.failure = nil, errReopen
	r.ping()
	return true, nil
}

func (r *Replica) retain() uint64 {
	if c := r.current.Load(); c != nil {
		return c.Retain()
	}
	return 0
}

// Write commits operations as the primary and returns their results and the last LSN.
func (r *Replica) Write(ctx context.Context, ops []shard.Op) ([]shard.Result, uint64, error) {
	s, c, release, err := r.view()
	if err != nil {
		return nil, 0, err
	}
	w := &waiter{results: make([]shard.Result, len(ops)), done: make(chan error, 1)}
	if err = s.Overloaded(); err == nil && !c.Status(time.Now()).Lease {
		// Without contact to a majority this write could only wait. Refuse it, so that the client finds the
		// new primary, or learns at once that there is none.
		err = ErrNotPrimary
	}
	if err == nil {
		err = c.Propose(func(epoch, last uint64) []wal.Record { return shard.Records(epoch, last, ops) },
			func(epoch, first, last uint64) {
				r.mu.Lock()
				defer r.mu.Unlock()
				w.epoch, w.first, w.last = epoch, first, last
				r.waiters[first] = w
			})
	}
	release()
	if err != nil {
		r.failWaiters(func(x *waiter) bool { return x == w })
		return nil, 0, err
	}
	r.wakeSenders()
	select {
	case err := <-w.done:
		return w.results, w.last, err
	case <-ctx.Done():
		r.failWaiters(func(x *waiter) bool { return x == w })
		return nil, 0, vector.ErrUnknownOutcome
	}
}

// Freshness describes how current a read was.
type Freshness struct {
	Fresh   bool
	Applied uint64
}

// ErrBehind means that the replica has not reached the state that the reader needs.
var ErrBehind = errors.New("replication: replica is behind")

// Read calls f with the shard if the replica meets the consistency level. For bounded reads it only reports whether
// the replica was fresh.
func (r *Replica) Read(ctx context.Context, consistency string, minLSN uint64, f func(*shard.Shard) error) (Freshness, error) {
	if consistency == vector.Session {
		if err := r.waitFor(ctx, minLSN); err != nil {
			return Freshness{}, err
		}
	}
	s, c, release, err := r.view()
	if err != nil {
		return Freshness{}, err
	}
	defer release()
	st := c.Status(time.Now())
	if consistency == vector.Primary && !st.Lease {
		return Freshness{}, ErrNotPrimary
	}
	// Status first, then the search: the search sees at least what the status promises. A primary's lease is
	// valid at this moment, so everything acknowledged before the read began is included.
	return Freshness{Fresh: st.Fresh, Applied: st.Applied}, f(s)
}

func (r *Replica) waitFor(ctx context.Context, lsn uint64) error {
	stop := context.AfterFunc(ctx, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.applied.Broadcast()
	})
	defer stop()
	for {
		s, _, release, err := r.view()
		if err != nil {
			return err
		}
		r.mu.Lock()
		ok := s.Applied() >= lsn
		release()
		if ok || ctx.Err() != nil {
			r.mu.Unlock()
			if ok {
				return nil
			}
			return ErrBehind
		}
		r.applied.Wait()
		r.mu.Unlock()
	}
}

// Snapshot copies the shard into dst and returns the record it ends with.
func (r *Replica) Snapshot(dst string) (wal.Pos, error) {
	s, _, release, err := r.view()
	if err != nil {
		return wal.Pos{}, err
	}
	defer release()
	lsn, err := s.Snapshot(dst)
	if err != nil {
		return wal.Pos{}, err
	}
	epoch, ok := s.Log().EpochAt(lsn)
	if !ok {
		return wal.Pos{}, errors.Join(wal.ErrCompacted, os.RemoveAll(dst))
	}
	return wal.Pos{Epoch: epoch, LSN: lsn}, nil
}

// State describes the replica for operators.
type State struct {
	Status
	Shard shard.Stats
	Err   error
}

// State returns the current state.
func (r *Replica) State() State {
	s, c, release, err := r.view()
	if err != nil {
		return State{Err: err}
	}
	defer release()
	return State{Status: c.Status(time.Now()), Shard: s.Stats()}
}
