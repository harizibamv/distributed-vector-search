// Package replication copies a shard's log from its primary to its followers.
//
// Core holds the protocol. It has no goroutines, clocks or network of its own, so a simulation can drive it
// through any order of messages, crashes and delays. Replica connects it to the real world.
//
// The protocol in short: the metadata group gives each epoch at most one primary. Before it names one, a
// majority of replicas stores a promise to refuse older epochs. The replica with the newest log of that majority
// leads, so every acknowledged record is in its log. A record counts as committed only through a record of the
// current epoch.
package replication

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/engine/shard"
	"vectordb/internal/engine/wal"
	"vectordb/internal/vector"
)

// Timing of leases. A follower that answers its primary refuses to help elect another one until Lease plus
// LeaseMargin have passed. The margin covers clocks that run at slightly different speeds.
const (
	Lease       = 2 * time.Second
	LeaseMargin = 200 * time.Millisecond
	// FreshFor is how recently a follower must have been up to date to answer bounded reads.
	FreshFor = time.Second
)

// Limits.
const (
	maxAppendBytes = 1 << 20
	// maxUncommitted bounds the records that wait for followers.
	maxUncommitted = 20_000
)

// Errors.
var (
	ErrNotPrimary = errors.New("replication: not the primary")
	ErrBusy       = errors.New("replication: too many writes wait for followers")
	// ErrDiverged means that applied records contradict the primary's log. It can happen only after a
	// primary acknowledged writes alone. The replica needs a snapshot.
	ErrDiverged = errors.New("replication: this replica has diverged")
	// ErrNeedSnapshot means that the primary no longer has the records that this replica needs.
	ErrNeedSnapshot = errors.New("replication: a snapshot is needed")
	// ErrNeedElection means that this process may not lead the epoch it was chosen for.
	ErrNeedElection = errors.New("replication: a new election is needed")
)

// Log is what the protocol needs from the write-ahead log.
type Log interface {
	Last() wal.Pos
	Durable() uint64
	First() uint64
	EpochAt(lsn uint64) (uint64, bool)
	Read(from uint64, maxBytes int) ([]wal.Record, error)
	Append(recs []wal.Record, done func(error)) error
	TruncateAfter(lsn uint64) error
}

// Hard is the state that must be on disk before a promise is given.
type Hard struct {
	Promised uint64 `json:"promised"` // older epochs are refused
	Led      uint64 `json:"led"`      // the newest epoch this replica has led
}

// AppendRequest carries records. Without records it is a heartbeat.
type AppendRequest struct {
	Epoch  uint64
	Prev   wal.Pos
	Recs   []wal.Record
	Commit uint64
	// Last is the end of the primary's log.
	Last uint64
	// Settled means that Commit includes a record of the primary's own epoch. Before that, Commit can lag
	// behind what an earlier primary acknowledged.
	Settled bool
	// Compacted means that the primary no longer has the records that it believes the follower needs. Prev is
	// then the newest one that it removed, which is always committed.
	Compacted bool
}

// AppendResponse answers it.
type AppendResponse struct {
	Instance string
	Promised uint64
	// OK means that the log is durable and equal to the primary's up to Match.
	OK    bool
	Match uint64
	// Hint is where the primary should continue if OK is false.
	Hint uint64
}

// Vote answers a request to accept an epoch.
type Vote struct {
	Node       string
	Instance   string
	OK         bool
	Promised   uint64
	Last       wal.Pos
	WasPrimary bool // it led until now, so its lease is over
	LeaseLeft  time.Duration
}

type peer struct {
	instance string
	next     uint64
	match    uint64
	// target is the end of our log when this instance first answered. An older instance cannot have
	// acknowledged more, so from target on, nothing is missing.
	target   uint64
	answered time.Time // when the newest answered request was sent
}

// Core is one replica of one shard.
type Core struct {
	self     string
	instance string
	ack      string
	log      Log
	persist  func(Hard) error
	// notify is called when records become durable. It must not block or call Core.
	notify func()

	mu      sync.Mutex
	hard    Hard
	version uint64 // of the shard map that cfg comes from
	cfg     metadata.Shard
	leading bool
	start   uint64 // the first record of the epoch we lead
	commit  uint64
	applied uint64
	peers   map[string]*peer

	leaseUntil time.Time // as a follower: when the primary's lease has surely ended
	freshAt    time.Time
	pending    struct {
		commit uint64
		at     time.Time
	}
}

// CoreOptions configures NewCore.
type CoreOptions struct {
	Self, Instance, Ack string
	Log                 Log
	Hard                Hard
	Applied             uint64
	Persist             func(Hard) error
	Notify              func()
	Now                 time.Time
}

// NewCore returns a follower.
func NewCore(o CoreOptions) *Core {
	return &Core{
		self: o.Self, instance: o.Instance, ack: o.Ack, log: o.Log, persist: o.Persist, notify: o.Notify, hard: o.Hard,
		commit: o.Applied, applied: o.Applied,
		// Before a restart we may have extended a lease that we no longer remember.
		leaseUntil: o.Now.Add(Lease + LeaseMargin),
	}
}

func (c *Core) save(h Hard) error {
	if h == c.hard {
		return nil
	}
	if err := c.persist(h); err != nil {
		return fmt.Errorf("replication: store promise: %w", err)
	}
	c.hard = h
	return nil
}

func (c *Core) durable(done chan<- error) func(error) {
	return func(err error) {
		if done != nil {
			done <- err
		}
		c.notify()
	}
}

// SetConfig takes over what the metadata group decided. version is the version of the shard map it comes from; older
// maps are ignored. ErrNeedElection asks the caller to start an election for the configuration's epoch.
func (c *Core) SetConfig(version uint64, cfg metadata.Shard) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if version < c.version {
		return nil
	}
	c.version = version
	wasLeading, before := c.leading, c.cfg.Epoch
	c.cfg = cfg
	if cfg.Primary != c.self || cfg.Epoch < c.hard.Promised {
		c.leading = false
		return nil
	}
	if wasLeading && before == cfg.Epoch {
		c.syncPeers()
		return nil
	}
	c.leading = false
	switch {
	case c.hard.Led >= cfg.Epoch:
		// We led this epoch before a restart. Followers may hold records that we lost, under numbers that we
		// would use again.
		return ErrNeedElection
	case cfg.Continues != 0 && (!wasLeading || before != cfg.Continues):
		// Skipping the election is safe only for a primary that has led without a break.
		return ErrNeedElection
	}
	if err := c.save(Hard{Promised: cfg.Epoch, Led: cfg.Epoch}); err != nil {
		return err
	}
	last := c.log.Last()
	c.start = last.LSN + 1
	noop := wal.Record{Pos: wal.Pos{Epoch: cfg.Epoch, LSN: c.start}, Type: shard.OpNoop}
	if err := c.log.Append([]wal.Record{noop}, c.durable(nil)); err != nil {
		return err
	}
	c.leading, c.peers = true, map[string]*peer{}
	c.syncPeers()
	return nil
}

func (c *Core) syncPeers() {
	for _, id := range append(slices.Clone(c.cfg.Members), c.cfg.Learner) {
		if id != "" && id != c.self && c.peers[id] == nil {
			c.peers[id] = &peer{next: c.log.Last().LSN + 1}
		}
	}
	for id := range c.peers {
		if !c.cfg.Holds(id) {
			delete(c.peers, id)
		}
	}
}

// Propose appends new records as the primary. registered runs before anyone can see the records as committed.
func (c *Core) Propose(build func(epoch, last uint64) []wal.Record, registered func(epoch, first, last uint64)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.leading {
		return ErrNotPrimary
	}
	// The first acknowledged write must not happen before the metadata group knows that this shard holds
	// data. Otherwise a replica that lost its disk could count as an empty new one.
	if c.cfg.Active == 0 {
		return ErrNotPrimary
	}
	last := c.log.Last().LSN
	if last-c.commit > maxUncommitted {
		return ErrBusy
	}
	recs := build(c.cfg.Epoch, last)
	registered(c.cfg.Epoch, last+1, last+uint64(len(recs)))
	return c.log.Append(recs, c.durable(nil))
}

// quorumMatch returns the newest record that a majority has on disk.
func (c *Core) quorumMatch() uint64 {
	var have []uint64
	for _, m := range c.cfg.Members {
		switch {
		case !c.cfg.Counts(m):
		case m == c.self:
			have = append(have, c.log.Durable())
		default:
			have = append(have, c.peers[m].match)
		}
	}
	if len(have) < c.cfg.Quorum() {
		return 0
	}
	slices.Sort(have)
	return have[len(have)-c.cfg.Quorum()]
}

func (c *Core) allMatch() uint64 {
	n := c.log.Durable()
	for _, m := range c.cfg.Members {
		if !c.cfg.Counts(m) {
			return 0
		}
		if m != c.self {
			n = min(n, c.peers[m].match)
		}
	}
	return n
}

// leaseEnd returns the time until which no other primary can exist.
func (c *Core) leaseEnd() time.Time {
	var sent []time.Time
	for _, m := range c.cfg.Members {
		if m != c.self && c.cfg.Counts(m) {
			sent = append(sent, c.peers[m].answered)
		}
	}
	need := c.cfg.Quorum() - 1 // we count ourselves
	if need == 0 {
		return time.Unix(1<<40, 0)
	}
	if len(sent) < need {
		return time.Time{}
	}
	slices.SortFunc(sent, func(a, b time.Time) int { return b.Compare(a) })
	if t := sent[need-1]; !t.IsZero() {
		return t.Add(Lease)
	}
	return time.Time{}
}

// Advance recomputes what is committed and returns it.
func (c *Core) Advance(now time.Time) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.advance(now)
}

func (c *Core) advance(now time.Time) uint64 {
	if !c.leading {
		return c.commit
	}
	var n uint64
	switch c.ack {
	case vector.AckPrimary:
		if now.Before(c.leaseEnd()) {
			n = c.log.Durable()
		}
	case vector.AckAll:
		n = c.allMatch()
	default:
		n = c.quorumMatch()
	}
	// Records of older epochs count only through a newer record of ours.
	if n >= c.start && n > c.commit {
		c.commit = n
	}
	return c.commit
}

// Commit returns the newest committed record known here.
func (c *Core) Commit() uint64 { c.mu.Lock(); defer c.mu.Unlock(); return c.commit }

// SetApplied tells how far searches can see.
func (c *Core) SetApplied(lsn uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.applied = max(c.applied, lsn)
	if !c.pending.at.IsZero() && c.applied >= c.pending.commit {
		c.freshAt, c.pending.at = c.pending.at, time.Time{}
	}
}

// PrepareAppend returns the next request for a peer. It returns nil if this replica does not lead or the peer is
// unknown.
func (c *Core) PrepareAppend(id string) (*AppendRequest, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.peers[id]
	if !c.leading || p == nil {
		return nil, nil //nolint:nilnil // nil means that there is nothing to send
	}
	req := &AppendRequest{Epoch: c.cfg.Epoch, Commit: c.commit, Last: c.log.Last().LSN, Settled: c.commit >= c.start}
	at := p.next - 1
	recs, err := c.log.Read(p.next, maxAppendBytes)
	if errors.Is(err, wal.ErrCompacted) {
		at, recs, err, req.Compacted = c.log.First()-1, nil, nil, true
	}
	epoch, ok := c.log.EpochAt(at)
	if err == nil && !ok {
		err = wal.ErrCompacted // the log was shortened just now; the next attempt will see it
	}
	if err != nil {
		return nil, err
	}
	req.Prev, req.Recs = wal.Pos{Epoch: epoch, LSN: at}, recs
	return req, nil
}

// HandleResponse processes a peer's answer to a request of the given epoch, sent at sent.
func (c *Core) HandleResponse(id string, epoch uint64, sent time.Time, r *AppendResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.leading || epoch != c.cfg.Epoch {
		return
	}
	if r.Promised > epoch {
		c.leading = false
		return
	}
	p := c.peers[id]
	if p == nil {
		return
	}
	if p.instance != r.Instance {
		// The replica was replaced. What the old one had is gone.
		*p = peer{instance: r.Instance, next: p.next, target: c.log.Last().LSN}
	}
	if sent.After(p.answered) {
		p.answered = sent
	}
	if r.OK {
		p.match = max(p.match, r.Match)
		p.next = p.match + 1
		return
	}
	p.next = max(min(r.Hint, c.log.Last().LSN)+1, p.match+1)
}

// HandleAppend stores records from the primary. The answer may be sent only after done has reported that they are
// durable; done is not used if the answer is negative.
func (c *Core) HandleAppend(req *AppendRequest, now time.Time, done chan<- error) (*AppendResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	no := func(hint uint64) *AppendResponse {
		return &AppendResponse{Instance: c.instance, Promised: c.hard.Promised, Hint: hint}
	}
	if req.Epoch < c.hard.Promised {
		return no(0), nil
	}
	if c.leading {
		if req.Epoch == c.cfg.Epoch {
			return nil, fmt.Errorf("replication: two primaries in epoch %d", req.Epoch) // cannot happen
		}
		c.leading = false
	}
	if err := c.save(Hard{Promised: req.Epoch, Led: c.hard.Led}); err != nil {
		return nil, err
	}
	c.leaseUntil = now.Add(Lease + LeaseMargin)

	// The log of a newer primary holds everything that is committed. A request that was only delayed is from an
	// epoch whose records we already have.
	if e, _ := c.log.EpochAt(c.commit); req.Last < c.commit && req.Epoch > e {
		return nil, ErrDiverged
	}
	if req.Compacted {
		if e, ok := c.log.EpochAt(req.Prev.LSN); (ok && e == req.Prev.Epoch) || c.commit >= req.Prev.LSN {
			return no(max(c.commit, req.Prev.LSN)), nil // we have more than the primary thinks
		}
		return nil, ErrNeedSnapshot
	}
	last := c.log.Last()
	if req.Prev.LSN > last.LSN {
		return no(last.LSN), nil
	}
	epoch, ok := c.log.EpochAt(req.Prev.LSN)
	if !ok {
		return no(c.commit), nil // older than our log, so it is committed and applied here
	}
	if epoch != req.Prev.Epoch {
		if req.Prev.LSN <= c.commit {
			return nil, ErrDiverged
		}
		return no(c.commit), nil // what is committed never differs
	}
	recs := req.Recs
	for len(recs) > 0 && recs[0].LSN <= last.LSN {
		if e, _ := c.log.EpochAt(recs[0].LSN); e != recs[0].Epoch {
			if recs[0].LSN <= c.commit {
				return nil, ErrDiverged
			}
			if err := c.log.TruncateAfter(recs[0].LSN - 1); err != nil {
				return nil, err
			}
			break
		}
		recs = recs[1:]
	}
	if err := c.log.Append(recs, c.durable(done)); err != nil {
		return nil, err
	}
	match := req.Prev.LSN + uint64(len(req.Recs))
	c.commit = max(c.commit, min(req.Commit, match))
	switch {
	case !req.Settled:
	case c.applied >= req.Commit:
		c.freshAt, c.pending.at = now, time.Time{}
	case c.pending.at.IsZero():
		c.pending.commit, c.pending.at = req.Commit, now
	}
	return &AppendResponse{Instance: c.instance, Promised: c.hard.Promised, OK: true, Match: match}, nil
}

// HandleAcceptEpoch promises to refuse older epochs. The vote may be sent only after done has reported that
// the log it describes is durable; done is not used if the vote is negative.
func (c *Core) HandleAcceptEpoch(epoch uint64, now time.Time, done chan<- error) (*Vote, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch < c.hard.Promised || (c.leading && epoch == c.cfg.Epoch) {
		return &Vote{Node: c.self, Instance: c.instance, Promised: c.hard.Promised}, nil
	}
	if err := c.save(Hard{Promised: epoch, Led: c.hard.Led}); err != nil {
		return nil, err
	}
	v := &Vote{Node: c.self, Instance: c.instance, OK: true, Promised: epoch, Last: c.log.Last(), WasPrimary: c.leading}
	if left := c.leaseUntil.Sub(now); left > 0 && !c.leading {
		v.LeaseLeft = left
	}
	c.leading = false
	return v, c.log.Append(nil, c.durable(done))
}

// Choose picks the next primary from the votes. ok is false if they are not enough. wait is how long an old
// primary may still act on its lease.
func Choose(s *metadata.Shard, votes []*Vote, preferred string) (winner string, wait time.Duration, ok bool) {
	voters, stopped := map[string]bool{}, false // nodes, not messages: a vote can arrive twice
	var best *Vote
	for _, v := range votes {
		if !v.OK || v.Promised != s.Epoch || !s.Counts(v.Node) || s.Instances[v.Node] != v.Instance {
			continue
		}
		voters[v.Node] = true
		stopped = stopped || v.WasPrimary
		wait = max(wait, v.LeaseLeft)
		if best == nil || best.Last.Less(v.Last) || (best.Last == v.Last && (v.Node == preferred || (best.Node != preferred && v.Node < best.Node))) {
			best = v
		}
	}
	if len(voters) < s.Quorum() {
		return "", 0, false
	}
	if stopped {
		wait = 0
	}
	return best.Node, wait, true
}

// Ready is a replica that has caught up and may count from now on.
type Ready struct{ Node, Instance string }

// SafeToInstall reports whether a snapshot that ends at the committed record end may replace a replica's data
// without losing a record that the replica acknowledged and that was committed. That is so if the replica's log ends
// before it, or if it holds another record there: then all that follows was never committed. If the replica has the
// same record, it needs no snapshot.
func SafeToInstall(l Log, end wal.Pos) bool {
	if l.Last().LSN < end.LSN {
		return true
	}
	epoch, ok := l.EpochAt(end.LSN)
	return ok && epoch != end.Epoch
}

// Status describes the replica.
type Status struct {
	Epoch    uint64
	Leading  bool
	Active   bool // a majority has stored a record of this epoch
	Known    bool // the metadata group knows that
	Commit   uint64
	Applied  uint64
	Last     wal.Pos
	Lease    bool
	Fresh    bool
	Ready    []Ready
	Peers    map[string]uint64
	Instance string
}

// Status returns the state for reads, reports and metrics.
func (c *Core) Status(now time.Time) Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := Status{Epoch: c.cfg.Epoch, Leading: c.leading, Commit: c.commit, Applied: c.applied, Last: c.log.Last(), Instance: c.instance}
	if !c.leading {
		s.Fresh = !c.freshAt.IsZero() && now.Sub(c.freshAt) < FreshFor
		return s
	}
	s.Active = c.quorumMatch() >= c.start
	s.Known = c.cfg.Active == c.cfg.Epoch
	// Before the first record of our epoch is applied, we may not have applied all that others acknowledged.
	s.Lease = now.Before(c.leaseEnd()) && c.applied >= c.start
	s.Fresh = s.Lease
	s.Peers = map[string]uint64{}
	for _, id := range append(slices.Clone(c.cfg.Members), c.cfg.Learner) {
		p := c.peers[id]
		if p == nil {
			continue
		}
		s.Peers[id] = p.match
		if s.Active && p.match >= max(p.target, c.start) && !c.cfg.Counts(id) {
			s.Ready = append(s.Ready, Ready{id, p.instance})
		}
	}
	return s
}

// Retain returns the newest record that no peer needs any more.
func (c *Core) Retain() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.commit
	if c.leading {
		for _, p := range c.peers {
			n = min(n, p.match)
		}
	}
	return n
}
