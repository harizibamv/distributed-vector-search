package replication

import (
	"container/heap"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/engine/shard"
	"vectordb/internal/engine/wal"
	"vectordb/internal/vector"
)

var (
	simSeed = flag.Uint64("sim.seed", 0, "replay one simulation")
	simRuns = flag.Int("sim.runs", 200, "simulations per policy")
)

// simLog is a log whose records become durable only when the simulation says so.
type simLog struct {
	base    wal.Pos // what a snapshot or truncation replaced
	recs    []wal.Record
	durable uint64
	waiting []func(error)
}

func (l *simLog) Last() wal.Pos {
	if n := len(l.recs); n > 0 {
		return l.recs[n-1].Pos
	}
	return l.base
}
func (l *simLog) Durable() uint64 { return l.durable }
func (l *simLog) First() uint64   { return l.base.LSN + 1 }
func (l *simLog) EpochAt(lsn uint64) (uint64, bool) {
	switch {
	case lsn == l.base.LSN:
		return l.base.Epoch, true
	case lsn < l.base.LSN || lsn > l.Last().LSN:
		return 0, false
	}
	return l.recs[lsn-l.base.LSN-1].Epoch, true
}
func (l *simLog) Read(from uint64, _ int) ([]wal.Record, error) {
	if from <= l.base.LSN {
		return nil, wal.ErrCompacted
	}
	if from > l.Last().LSN {
		return nil, nil
	}
	r := l.recs[from-l.base.LSN-1:]
	return slices.Clone(r[:min(len(r), 5)]), nil
}
func (l *simLog) Append(recs []wal.Record, done func(error)) error {
	for _, r := range recs {
		if r.LSN != l.Last().LSN+1 || r.Epoch < l.Last().Epoch {
			return fmt.Errorf("%w: %v after %v", wal.ErrOrder, r.Pos, l.Last())
		}
		l.recs = append(l.recs, r)
	}
	l.waiting = append(l.waiting, done)
	return nil
}
func (l *simLog) sync() {
	l.durable = l.Last().LSN
	w := l.waiting
	l.waiting = nil
	for _, f := range w {
		f(nil)
	}
}
func (l *simLog) TruncateAfter(lsn uint64) error {
	l.sync() // the real log waits for its queue first
	if lsn < l.base.LSN {
		return wal.ErrCompacted
	}
	l.recs = l.recs[:lsn-l.base.LSN]
	l.durable = l.Last().LSN
	return nil
}
func (l *simLog) compact(lsn uint64) {
	if lsn <= l.base.LSN {
		return
	}
	e, _ := l.EpochAt(lsn)
	l.recs = slices.Clone(l.recs[lsn-l.base.LSN:])
	l.base = wal.Pos{Epoch: e, LSN: lsn}
}

type simNode struct {
	id   string
	rate float64 // how fast its clock runs
	up   bool
	// On disk.
	hard     Hard
	instance string
	log      *simLog
	saved    uint64 // applied LSN at the last checkpoint
	// In memory.
	core    *Core
	applied []string // payloads by LSN-1
	replies []*simReply
	life    int
}

type simReply struct {
	done chan error
	send func()
}

type event struct {
	at  time.Duration
	seq int
	f   func()
}
type events []event

func (e events) Len() int { return len(e) }
func (e events) Less(i, j int) bool {
	return e[i].at < e[j].at || (e[i].at == e[j].at && e[i].seq < e[j].seq)
}
func (e events) Swap(i, j int) { e[i], e[j] = e[j], e[i] }
func (e *events) Push(x any)   { *e = append(*e, x.(event)) }
func (e *events) Pop() any {
	o := *e
	x := o[len(o)-1]
	*e = o[:len(o)-1]
	return x
}

type ack struct {
	at      time.Duration
	lsn     uint64
	epoch   uint64
	payload string
}

type sim struct {
	r         *rand.Rand
	policy    string
	now       time.Duration
	queue     events
	seq       int
	meta      *metadata.State
	nodes     map[string]*simNode
	ids       []string
	cut       map[string]bool // "a>b" is unreachable
	faults    bool
	trace     []string
	committed map[uint64]wal.Record // what any replica has considered committed
	acked     []ack
	proposed  int
	started   uint64 // newest epoch that has a primary
	stats     struct{ elections, wipes, moves, snapshots, truncations, restarts int }
}

const (
	simDelay = 400 * time.Millisecond
	simColl  = "c"
)

type simFailure struct{ msg string }

func (s *sim) failf(format string, a ...any) {
	panic(simFailure{fmt.Sprintf("at %v: ", s.now) + fmt.Sprintf(format, a...)})
}
func (s *sim) logf(format string, a ...any) {
	s.trace = append(s.trace, fmt.Sprintf("%8v ", s.now.Round(time.Millisecond))+fmt.Sprintf(format, a...))
}
func (s *sim) after(d time.Duration, f func()) {
	s.seq++
	heap.Push(&s.queue, event{s.now + d, s.seq, f})
}
func (s *sim) rnd(d time.Duration) time.Duration { return time.Duration(s.r.Int64N(int64(d))) }
func (s *sim) shard() *metadata.Shard            { return &s.meta.Collections[simColl].Shards[0] }
func (n *simNode) clock(s *sim) time.Time {
	return time.Unix(1000, 0).Add(time.Duration(float64(s.now) * n.rate))
}

// message delivers f to a node unless it is lost. It may arrive late, twice or out of order.
func (s *sim) message(from, to string, f func(*simNode)) {
	copies := 1
	if s.faults && s.r.IntN(20) == 0 {
		copies = s.r.IntN(3)
	}
	for range copies {
		d := time.Millisecond + s.rnd(5*time.Millisecond)
		if s.faults && s.r.IntN(10) == 0 {
			d = s.rnd(simDelay)
		}
		s.after(d, func() {
			if n := s.nodes[to]; n.up && !s.cut[from+">"+to] {
				f(n)
				s.check(n)
			}
		})
	}
}

func (s *sim) command(c metadata.Command) error {
	c.Collection = simColl
	before := s.shard().Epoch
	err := s.meta.Apply(&c)
	if err == nil {
		s.logf("meta %s node=%s epoch=%d -> epoch=%d primary=%s members=%v catching=%v learner=%s", c.Type, c.NodeID, before, s.shard().Epoch, s.shard().Primary, s.shard().Members, s.shard().CatchingUp, s.shard().Learner)
		// The most dangerous moment for a primary to restart is right after a change of membership.
		if p := s.nodes[s.shard().Primary]; s.shard().Continues == before && before > 0 && s.faults && p != nil && p.up && s.r.IntN(3) == 0 {
			s.after(0, func() { s.bounce(p) })
		}
		for _, id := range s.ids {
			s.publish(id)
		}
	}
	return err
}

// publish sends the current shard map to a node.
func (s *sim) publish(id string) {
	cfg := s.meta.Clone()
	d := s.rnd(10 * time.Millisecond)
	if s.faults && s.r.IntN(5) == 0 {
		d = s.rnd(simDelay)
	}
	s.after(d, func() {
		if n := s.nodes[id]; n.up && !s.cut["meta>"+id] {
			s.configure(n, cfg)
			s.check(n)
		}
	})
}

func (s *sim) configure(n *simNode, m *metadata.State) {
	cfg := m.Collections[simColl].Shards[0]
	if !cfg.Holds(n.id) {
		if n.core != nil && s.shard().Epoch >= cfg.Epoch && !s.shard().Holds(n.id) {
			s.wipe(n) // it was removed; real nodes delete the files
		}
		return
	}
	if n.core == nil {
		s.open(n)
		if n.core == nil {
			return
		}
	}
	if cfg.Instances[n.id] != n.instance {
		// The group does not know this replica, for example after it was removed and added again. Asking twice
		// does no harm.
		_ = s.command(metadata.Command{Type: metadata.CmdOpenReplica, NodeID: n.id, Instance: n.instance})
	}
	led := n.core.Status(n.clock(s)).Leading
	err := n.core.SetConfig(m.Version, cfg)
	if errors.Is(err, ErrNeedElection) {
		_ = s.command(metadata.Command{Type: metadata.CmdBeginElection, Epoch: cfg.Epoch})
	} else if err != nil {
		s.failf("%s: %v", n.id, err)
	}
	if st := n.core.Status(n.clock(s)); st.Leading && (!led || st.Epoch == cfg.Epoch) {
		s.started = max(s.started, cfg.Epoch)
	}
}

func (s *sim) wipe(n *simNode) {
	n.log, n.hard, n.saved, n.instance, n.core, n.applied, n.replies = nil, Hard{}, 0, "", nil, nil, nil
}

// open starts a replica from its disk, or creates an empty one and registers it.
func (s *sim) open(n *simNode) {
	if n.instance == "" {
		n.instance = fmt.Sprintf("%s-%d", n.id, s.r.Uint32())
		if err := s.command(metadata.Command{Type: metadata.CmdOpenReplica, NodeID: n.id, Instance: n.instance}); err != nil {
			n.instance = ""
			return
		}
		n.log = &simLog{}
		n.hard = Hard{Promised: s.shard().Epoch}
	}
	n.core = NewCore(CoreOptions{
		Self: n.id, Instance: n.instance, Ack: s.policy, Log: n.log, Hard: n.hard, Applied: n.saved, Now: n.clock(s),
		Persist: func(h Hard) error { n.hard = h; return nil }, Notify: func() {},
	})
	n.applied = n.applied[:n.saved]
}

func (s *sim) crash(n *simNode) {
	s.logf("crash %s", n.id)
	n.up, n.core, n.replies = false, nil, nil
	n.life++
	if n.log != nil {
		// Some of what was not synced may have reached the disk anyway.
		if extra := n.log.Last().LSN - n.log.durable; extra > 0 {
			keep := n.log.durable + s.r.Uint64N(extra+1)
			n.log.recs = n.log.recs[:keep-n.log.base.LSN]
		}
		n.log.waiting, n.log.durable = nil, n.log.Last().LSN
	}
}

// bounce restarts a process at once, as a supervisor would.
func (s *sim) bounce(n *simNode) {
	if n.up {
		s.crash(n)
		s.after(s.rnd(50*time.Millisecond), func() {
			if !n.up {
				s.restart(n)
			}
		})
	}
}

func (s *sim) restart(n *simNode) {
	s.logf("start %s", n.id)
	s.stats.restarts++
	n.up = true
	if s.shard().Holds(n.id) || n.instance != "" {
		s.configure(n, s.meta.Clone())
	}
	s.check(n)
}

// check applies what is committed and compares it with everything known so far.
func (s *sim) check(n *simNode) {
	if n.core == nil {
		return
	}
	now := n.clock(s)
	commit := n.core.Advance(now)
	st := n.core.Status(now)
	if s.policy == vector.AckPrimary && st.Leading && commit > uint64(len(n.applied)) && s.started > st.Epoch {
		s.failf("R3: %s commits in epoch %d although epoch %d has a primary", n.id, st.Epoch, s.started)
	}
	for lsn := uint64(len(n.applied)) + 1; lsn <= min(commit, n.log.durable); lsn++ {
		recs, err := n.log.Read(lsn, 1)
		if err != nil || len(recs) == 0 {
			s.failf("%s cannot read committed record %d: %v", n.id, lsn, err)
		}
		r := recs[0]
		if old, ok := s.committed[lsn]; ok && s.policy != vector.AckPrimary && (old.Epoch != r.Epoch || string(old.Payload) != string(r.Payload)) {
			s.failf("R1/R3: record %d is %v on %s, but %v was committed before", lsn, r.Pos, n.id, old.Pos)
		}
		s.committed[lsn] = r
		n.applied = append(n.applied, string(r.Payload))
		if st.Leading && r.Epoch == st.Epoch && r.Type != shard.OpNoop {
			s.acked = append(s.acked, ack{s.now, lsn, r.Epoch, string(r.Payload)})
		}
	}
	n.core.SetApplied(uint64(len(n.applied)))
	s.checkReads(n)
	n.replies = slices.DeleteFunc(n.replies, func(r *simReply) bool {
		select {
		case <-r.done:
			r.send()
			return true
		default:
			return false
		}
	})
}

// checkReads verifies what a replica would promise to a reader right now.
func (s *sim) checkReads(n *simNode) {
	st := n.core.Status(n.clock(s))
	if s.policy == vector.AckPrimary && !st.Lease {
		return
	}
	limit := s.now
	switch {
	case st.Lease:
	case st.Fresh:
		limit -= time.Duration(1.03*float64(FreshFor)) + simDelay + 10*time.Millisecond
	default:
		return
	}
	for i := len(s.acked) - 1; i >= max(0, len(s.acked)-200); i-- {
		a := s.acked[i]
		if s.policy == vector.AckPrimary && a.epoch != st.Epoch {
			continue // this policy may lose what an earlier primary acknowledged
		}
		if a.at < limit && (uint64(len(n.applied)) < a.lsn || n.applied[a.lsn-1] != a.payload) {
			s.failf("%s claims lease=%v fresh=%v but misses record %d, acknowledged at %v", n.id, st.Lease, st.Fresh, a.lsn, a.at)
		}
	}
}

func (s *sim) syncLoop(n *simNode) {
	d := s.rnd(8 * time.Millisecond)
	if s.faults && s.r.IntN(30) == 0 {
		d = s.rnd(simDelay) // a slow disk
	}
	s.after(d, func() {
		if n.up && n.core != nil {
			n.log.sync()
			s.check(n)
		}
		s.syncLoop(n)
	})
}

func (s *sim) reply(n *simNode, done chan error, send func()) {
	n.replies = append(n.replies, &simReply{done, send})
}

func (s *sim) heartbeat(n *simNode) {
	s.after(20*time.Millisecond+s.rnd(40*time.Millisecond), func() {
		s.heartbeat(n)
		if !n.up || n.core == nil {
			return
		}
		s.check(n)
		st := n.core.Status(n.clock(s))
		if !st.Leading {
			return
		}
		if st.Active && !st.Known {
			_ = s.command(metadata.Command{Type: metadata.CmdActivated, NodeID: n.id, Epoch: st.Epoch})
		}
		for _, r := range st.Ready {
			if err := s.command(metadata.Command{Type: metadata.CmdReplicaReady, NodeID: r.Node, Instance: r.Instance, Epoch: st.Epoch}); err != nil && !s.faults {
				s.logf("ready refused: %v", err)
			}
		}
		for _, id := range s.ids { // not in map order, or a seed could not be replayed
			if _, ok := st.Peers[id]; ok {
				s.sendAppend(n, id)
			}
		}
	})
}

func (s *sim) sendAppend(n *simNode, to string) {
	req, err := n.core.PrepareAppend(to)
	if err != nil {
		s.failf("%s: prepare: %v", n.id, err)
	}
	if req == nil {
		return
	}
	sent, life := n.clock(s), n.life
	s.message(n.id, to, func(p *simNode) {
		if p.core == nil {
			return
		}
		done := make(chan error, 1)
		size := len(p.log.recs)
		resp, err := p.core.HandleAppend(req, p.clock(s), done)
		if errors.Is(err, ErrNeedSnapshot) || (errors.Is(err, ErrDiverged) && s.policy == vector.AckPrimary) {
			s.logf("%s: %v", p.id, err)
			s.snapshot(p, n)
			return
		}
		if err != nil {
			s.failf("%s: append: %v", p.id, err)
		}
		if len(p.log.recs) < size {
			s.stats.truncations++
		}
		send := func() {
			s.message(p.id, n.id, func(n *simNode) {
				if n.core != nil && n.life == life {
					n.core.HandleResponse(p.id, req.Epoch, sent, resp)
				}
			})
		}
		if resp.OK {
			s.reply(p, done, send)
		} else {
			send()
		}
	})
}

// snapshot replaces p's data with a copy of the primary's.
func (s *sim) snapshot(p, from *simNode) {
	if !from.up || from.core == nil {
		return
	}
	lsn := uint64(len(from.applied))
	e, ok := from.log.EpochAt(lsn)
	if !ok || !SafeToInstall(p.log, wal.Pos{Epoch: e, LSN: lsn}) {
		return
	}
	s.stats.snapshots++
	s.logf("%s installs a snapshot of %s up to %d", p.id, from.id, lsn)
	p.log = &simLog{base: wal.Pos{Epoch: e, LSN: lsn}, durable: lsn}
	p.applied, p.saved, p.replies = slices.Clone(from.applied), lsn, nil
	s.open(p)
	s.configure(p, s.meta.Clone())
}

func (s *sim) controller() {
	s.after(100*time.Millisecond+s.rnd(100*time.Millisecond), func() {
		s.controller()
		for _, id := range s.ids {
			if s.r.IntN(4) == 0 {
				s.publish(id) // the stream reconnects and sends the whole map again
			}
		}
		sh := s.shard()
		if sh.Primary != "" {
			if !s.nodes[sh.Primary].up && s.r.IntN(5) == 0 {
				_ = s.command(metadata.Command{Type: metadata.CmdBeginElection, Epoch: sh.Epoch})
			}
			return
		}
		epoch := sh.Epoch
		var votes []*Vote
		for _, id := range sh.Members {
			s.message("meta", id, func(n *simNode) {
				if n.core == nil {
					return
				}
				done := make(chan error, 1)
				v, err := n.core.HandleAcceptEpoch(epoch, n.clock(s), done)
				if err != nil {
					s.failf("%s: vote: %v", n.id, err)
				}
				if v.OK {
					s.reply(n, done, func() {
						votes = append(votes, v)
						if s.faults && s.r.IntN(5) == 0 {
							s.bounce(n)
						}
					})
				}
			})
		}
		s.after(50*time.Millisecond+s.rnd(100*time.Millisecond), func() {
			if s.shard().Epoch != epoch || s.shard().Primary != "" {
				return
			}
			winner, wait, ok := Choose(s.shard(), votes, "")
			if !ok {
				return
			}
			s.after(time.Duration(float64(wait)*1.02), func() {
				if s.command(metadata.Command{Type: metadata.CmdElect, NodeID: winner, Epoch: epoch}) == nil {
					s.stats.elections++
				}
			})
		})
	})
}

func (s *sim) client() {
	s.after(s.rnd(60*time.Millisecond), func() {
		s.client()
		// Clients may reach any node that believes it leads, also an isolated one.
		for _, id := range s.ids {
			n := s.nodes[id]
			if !n.up || n.core == nil || s.r.IntN(2) == 0 {
				continue
			}
			k := 1 + s.r.IntN(3)
			err := n.core.Propose(func(epoch, last uint64) []wal.Record {
				recs := make([]wal.Record, k)
				for i := range recs {
					s.proposed++
					recs[i] = wal.Record{Pos: wal.Pos{Epoch: epoch, LSN: last + uint64(i) + 1}, Type: shard.OpDelete, Payload: fmt.Appendf(nil, "%s#%d", id, s.proposed)}
				}
				return recs
			}, func(uint64, uint64, uint64) {})
			if err != nil && !errors.Is(err, ErrNotPrimary) && !errors.Is(err, ErrBusy) {
				s.failf("%s: propose: %v", id, err)
			}
			s.check(n)
		}
	})
}

// complete reports whether every member still has all its data.
func (s *sim) complete() bool {
	sh := s.shard()
	return len(sh.CatchingUp) == 0 && !slices.ContainsFunc(sh.Members, func(id string) bool {
		return s.nodes[id].instance != sh.Instances[id]
	})
}

func (s *sim) pickNode() *simNode { return s.nodes[s.ids[s.r.IntN(len(s.ids))]] }

func (s *sim) chaos() {
	s.after(s.rnd(600*time.Millisecond), func() {
		if !s.faults {
			return
		}
		s.chaos()
		n := s.pickNode()
		switch s.r.IntN(12) {
		case 0, 1:
			if n.up {
				s.crash(n)
				s.after(s.rnd(5*time.Second), func() {
					if !n.up {
						s.restart(n)
					}
				})
			}
		case 2: // lose a disk, but only while all other copies are complete
			if n.up && n.core != nil && s.complete() && s.shard().Active > 0 && len(s.shard().Members) >= 3 && s.policy != vector.AckPrimary {
				s.crash(n)
				s.logf("wipe %s", n.id)
				s.wipe(n)
				s.stats.wipes++
				s.after(s.rnd(2*time.Second), func() {
					if !n.up {
						s.restart(n)
					}
				})
			}
		case 3, 4: // cut one node off, in one or both directions
			s.logf("isolate %s", n.id)
			both := s.r.IntN(2) == 0
			for _, o := range append(slices.Clone(s.ids), "meta") {
				s.cut[o+">"+n.id] = true
				if both {
					s.cut[n.id+">"+o] = true
				}
			}
		case 5, 6, 7:
			s.logf("heal")
			clear(s.cut)
		case 8:
			_ = s.command(metadata.Command{Type: metadata.CmdBeginElection, Epoch: s.shard().Epoch})
		case 9:
			if s.command(metadata.Command{Type: metadata.CmdAddLearner, NodeID: n.id, Epoch: s.shard().Epoch}) == nil {
				s.stats.moves++
			}
		case 10:
			if len(s.shard().Members) > 3 {
				_ = s.command(metadata.Command{Type: metadata.CmdRemoveMember, NodeID: n.id, Epoch: s.shard().Epoch})
			}
		case 11: // checkpoint and shorten the log, as a flush does
			if n.up && n.core != nil {
				n.saved = uint64(len(n.applied))
				if s.r.IntN(2) == 0 {
					n.log.compact(min(n.saved, n.core.Retain()))
				} else {
					n.log.compact(n.saved) // the log was too large to wait for slow followers
				}
			}
		}
	})
}

func runSim(seed uint64, policy string) (s *sim, failure string) {
	s = &sim{
		r: rand.New(rand.NewPCG(seed, 99)), policy: policy, meta: metadata.NewState(), nodes: map[string]*simNode{},
		cut: map[string]bool{}, faults: true, committed: map[uint64]wal.Record{},
	}
	defer func() {
		if v := recover(); v != nil {
			f, ok := v.(simFailure)
			if !ok {
				panic(v)
			}
			failure = f.msg
		}
	}()
	for i := range 5 {
		id := string(rune('a' + i))
		s.ids = append(s.ids, id)
		s.nodes[id] = &simNode{id: id, up: true, rate: 0.98 + 0.04*s.r.Float64()}
		if err := s.meta.Apply(&metadata.Command{Type: metadata.CmdRegisterNode, Node: &metadata.Node{ID: id}}); err != nil {
			s.failf("%v", err)
		}
	}
	def := vector.Collection{ID: simColl, Shards: 1, Replicas: 3, Ack: policy}
	if err := s.meta.Apply(&metadata.Command{Type: metadata.CmdCreateCollection, Def: &def, Placement: [][]string{{"a", "b", "c"}}}); err != nil {
		s.failf("%v", err)
	}
	for _, id := range s.ids {
		s.publish(id)
		s.syncLoop(s.nodes[id])
		s.heartbeat(s.nodes[id])
	}
	s.controller()
	s.client()
	s.chaos()
	run := func(until time.Duration) {
		for s.queue.Len() > 0 && s.queue[0].at <= until {
			e := heap.Pop(&s.queue).(event)
			s.now = e.at
			e.f()
		}
		s.now = until
	}
	run(30 * time.Second)

	// Repair everything. The shard must recover by itself.
	s.faults = false
	clear(s.cut)
	s.logf("all faults end")
	for _, id := range s.ids {
		if n := s.nodes[id]; !n.up {
			s.restart(n)
		} else {
			s.publish(id)
		}
	}
	run(50 * time.Second)
	sh := s.shard()
	if sh.Primary == "" || sh.Active != sh.Epoch || len(sh.CatchingUp) > 0 || sh.Learner != "" {
		for _, id := range s.ids {
			if n := s.nodes[id]; n.core != nil {
				s.logf("%s: %+v %+v", id, n.core.Status(n.clock(s)), n.core.cfg)
			}
		}
		s.failf("the shard did not recover: %+v", *sh)
	}
	p := s.nodes[sh.Primary]
	if st := p.core.Status(p.clock(s)); !st.Lease {
		s.failf("the primary has no lease: %+v", st)
	}
	for _, id := range sh.Members {
		if n := s.nodes[id]; len(n.applied)+100 < len(p.applied) || !slices.Equal(n.applied, p.applied[:min(len(n.applied), len(p.applied))]) && len(n.applied) <= len(p.applied) {
			s.failf("%s does not agree with the primary: %d and %d records", id, len(n.applied), len(p.applied))
		}
	}
	if policy != vector.AckPrimary {
		for _, a := range s.acked {
			if uint64(len(p.applied)) < a.lsn || p.applied[a.lsn-1] != a.payload {
				s.failf("R1: write %q, acknowledged at %v, is lost", a.payload, a.at)
			}
		}
	}
	return s, ""
}

func simulate(t *testing.T, policy string) {
	t.Helper()
	first, runs := uint64(1), *simRuns
	if *simSeed != 0 {
		first, runs = *simSeed, 1
	}
	if testing.Short() {
		runs = min(runs, 30)
	}
	var total sim
	acked := 0
	type outcome struct {
		seed    uint64
		s       *sim
		failure string
	}
	seeds, results := make(chan uint64), make(chan outcome)
	for range 4 {
		go func() {
			for seed := range seeds {
				s, failure := runSim(seed, policy)
				results <- outcome{seed, s, failure}
			}
		}()
	}
	go func() {
		defer close(seeds)
		for i := range runs {
			seeds <- first + uint64(i)
		}
	}()
	for range runs {
		o := <-results
		seed, s, failure := o.seed, o.s, o.failure
		if failure != "" {
			t.Fatalf("seed %d: %s\nreplay with -sim.seed=%d\n%s", seed, failure, seed, strings.Join(s.trace[max(0, len(s.trace)-60):], "\n"))
		}
		acked += len(s.acked)
		total.stats.elections += s.stats.elections
		total.stats.wipes += s.stats.wipes
		total.stats.moves += s.stats.moves
		total.stats.snapshots += s.stats.snapshots
		total.stats.truncations += s.stats.truncations
		total.stats.restarts += s.stats.restarts
	}
	t.Logf("%d runs, %d acknowledged writes, %+v", runs, acked, total.stats)
	if acked == 0 || (*simSeed == 0 && total.stats.elections < runs) {
		t.Fatal("the simulation exercised too little")
	}
}

func TestSimulationCanBeReplayed(t *testing.T) {
	a, _ := runSim(7, vector.AckQuorum)
	b, _ := runSim(7, vector.AckQuorum)
	if !slices.Equal(a.trace, b.trace) || !slices.Equal(a.acked, b.acked) {
		t.Fatal("the same seed gave two different runs")
	}
}

func TestR1_R3_SimulatedFailuresWithQuorum(t *testing.T) { t.Parallel(); simulate(t, vector.AckQuorum) }
func TestR1_R3_SimulatedFailuresWithAll(t *testing.T)    { t.Parallel(); simulate(t, vector.AckAll) }
func TestR3_SimulatedFailuresWithPrimaryOnly(t *testing.T) {
	t.Parallel()
	simulate(t, vector.AckPrimary)
}
