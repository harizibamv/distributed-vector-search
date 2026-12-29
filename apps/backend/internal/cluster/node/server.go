package node

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/replication"
	"vectordb/internal/cluster/rpc"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/shard"
	"vectordb/internal/engine/wal"
	"vectordb/internal/vector"
	pb "vectordb/proto/cluster/v1"
)

const (
	maxStreams = 1000
	minPing    = 5 * time.Second
	// maxOps limits one write.
	maxOps        = 1000
	snapshotChunk = 256 << 10
	// snapshotRate leaves disk and network for other work, in bytes per second.
	snapshotRate = 100 << 20
	// sessionWait is how long a replica waits to reach a session's writes before it sends the reader elsewhere.
	sessionWait = 100 * time.Millisecond
)

// server implements the gRPC services.
type server struct {
	pb.UnimplementedShardServiceServer
	pb.UnimplementedReplicationServiceServer
	pb.UnimplementedClusterServiceServer
	*Node
}

func (n *Node) newServer(creds *tls.Config) *grpc.Server {
	g := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(creds)),
		grpc.MaxRecvMsgSize(rpc.MaxMessage), grpc.MaxSendMsgSize(rpc.MaxMessage), grpc.MaxConcurrentStreams(maxStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: minPing, PermitWithoutStream: true}),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (res any, err error) {
			defer n.recovered(info.FullMethod, &err)
			if err := allowed(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			start := time.Now()
			res, err = h(ctx, req)
			err = rpc.ToStatus(err)
			n.m.calls.WithLabelValues(path.Base(info.FullMethod), status.Code(err).String()).Observe(time.Since(start).Seconds())
			return res, err
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) (err error) {
			defer n.recovered(info.FullMethod, &err)
			if err := allowed(ss.Context(), info.FullMethod); err != nil {
				return err
			}
			return rpc.ToStatus(h(srv, ss))
		}),
	)
	s := &server{Node: n}
	pb.RegisterShardServiceServer(g, s)
	pb.RegisterReplicationServiceServer(g, s)
	pb.RegisterClusterServiceServer(g, s)
	return g
}

func (n *Node) recovered(method string, err *error) {
	if p := recover(); p != nil {
		n.log.Error().Str("method", method).Bytes("stack", debug.Stack()).Msg("panic in a request")
		*err = status.Error(codes.Internal, "internal error")
	}
}

// allowed checks the certificate's role. Only nodes may replicate.
func allowed(ctx context.Context, method string) error {
	_, role := rpc.Caller(ctx)
	nodesOnly := strings.HasPrefix(method, "/"+pb.ReplicationService_ServiceDesc.ServiceName+"/") ||
		method == pb.ClusterService_Join_FullMethodName || method == pb.ClusterService_Heartbeat_FullMethodName
	if role == rpc.RoleNode || (role == rpc.RoleClient && !nodesOnly) {
		return nil
	}
	return status.Error(codes.PermissionDenied, "this certificate may not call this method")
}

func (s *server) Write(ctx context.Context, req *pb.WriteRequest) (*pb.WriteResponse, error) {
	r, err := s.replica(req.GetRef())
	if err != nil {
		return nil, err
	}
	if n := len(req.GetOps()); n == 0 || n > maxOps {
		return nil, status.Errorf(codes.InvalidArgument, "a write needs 1 to %d operations", maxOps)
	}
	ops := make([]shard.Op, len(req.GetOps()))
	for i, o := range req.GetOps() {
		if o.GetType() > 255 {
			return nil, shard.ErrOp
		}
		if ops[i], err = shard.DecodeOp(r.opts.Schema, r.opts.Dim, uint8(o.GetType()), o.GetPayload()); err != nil {
			return nil, errors.Join(shard.ErrOp, err)
		}
		// The API checked this already. The node does not rely on it (rules R7 and R9).
		if err := ops[i].Prepare(r.opts.Dim, r.opts.Metric); err != nil {
			return nil, errors.Join(shard.ErrOp, err)
		}
		if a := ops[i].Attrs; a != nil && a.Tenant() != r.def.Tenant {
			return nil, vector.ErrNotFound
		}
	}
	res, lsn, err := r.Write(ctx, ops)
	if err != nil {
		return nil, err
	}
	out := &pb.WriteResponse{Lsn: lsn, Found: make([]bool, len(res))}
	for i := range res {
		out.Found[i] = res[i].Found
	}
	return out, nil
}

var levels = map[pb.Consistency]string{
	pb.Consistency_CONSISTENCY_BOUNDED: vector.Bounded, pb.Consistency_CONSISTENCY_SESSION: vector.Session, pb.Consistency_CONSISTENCY_PRIMARY: vector.Primary,
}

func (s *server) read(ctx context.Context, r *replica, c pb.Consistency, minLSN uint64, f func(*shard.Shard) error) (replication.Freshness, error) {
	level, ok := levels[c]
	if !ok {
		return replication.Freshness{}, status.Error(codes.InvalidArgument, "unknown consistency level")
	}
	wait := ctx
	if level == vector.Session {
		var cancel context.CancelFunc
		wait, cancel = context.WithTimeout(ctx, sessionWait)
		defer cancel()
	}
	return r.Read(wait, level, minLSN, f)
}

func (s *server) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	r, err := s.replica(req.GetRef())
	if err != nil {
		return nil, err
	}
	select { // more searches at once than the processors can handle would only make all of them slow
	case s.searches <- struct{}{}:
		defer func() { <-s.searches }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	e, err := filter.Parse(r.opts.Schema, req.GetFilter())
	if err != nil {
		return nil, errors.Join(vector.ErrInvalid, err)
	}
	q := shard.Query{
		Vector: req.GetVector(), K: int(req.GetK()), Ef: int(req.GetEf()), Strategy: planner.Strategy(req.GetStrategy()),
		Filter: filter.And(filter.Tenant(r.def.Tenant), e), // the node adds it itself (rule R7)
	}
	var res shard.SearchResult
	fresh, err := s.read(ctx, r, req.GetConsistency(), req.GetMinLsn(), func(sh *shard.Shard) error {
		var err error
		res, err = sh.Search(ctx, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := &pb.SearchResponse{Fresh: fresh.Fresh, Applied: fresh.Applied, Hits: make([]*pb.Hit, len(res.Hits))}
	for i, h := range res.Hits {
		out.Hits[i] = &pb.Hit{Id: h.ID, Distance: h.Distance, Attributes: r.opts.Schema.JSON(h.Attrs)}
	}
	for i, p := range res.Plans {
		if i > 0 {
			s.m.plans[i].Add(float64(p))
		}
		out.Plans = append(out.Plans, uint32(p))
	}
	return out, nil
}

func (s *server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	r, err := s.replica(req.GetRef())
	if err != nil {
		return nil, err
	}
	out := &pb.GetResponse{}
	fresh, err := s.read(ctx, r, req.GetConsistency(), req.GetMinLsn(), func(sh *shard.Shard) error {
		it, ok := sh.Get(req.GetId())
		if out.Found = ok; ok {
			out.Vector, out.Attributes = it.Vector, r.opts.Schema.JSON(it.Attrs)
		}
		return nil
	})
	out.Fresh, out.Applied = fresh.Fresh, fresh.Applied
	return out, err
}

// Snapshot can be repeated: a snapshot with the same name is kept.
func (s *server) Snapshot(_ context.Context, req *pb.SnapshotRequest) (*pb.SnapshotResponse, error) {
	r, err := s.byKey(req.GetCollection(), req.GetShard())
	if err != nil {
		return nil, err
	}
	if _, err := uuid.Parse(req.GetName()); err != nil {
		return nil, status.Error(codes.InvalidArgument, "the snapshot's name must be a UUID")
	}
	parent := s.path("snapshots", req.GetName(), req.GetCollection())
	dst := filepath.Join(parent, strconv.Itoa(int(req.GetShard())))
	if _, err := os.Stat(dst); err == nil {
		return &pb.SnapshotResponse{}, nil
	}
	if err := os.MkdirAll(parent, 0o750); err != nil {
		return nil, err
	}
	tmp := dst + ".tmp"
	if err := os.RemoveAll(tmp); err != nil {
		return nil, err
	}
	end, err := r.Snapshot(tmp)
	if err != nil {
		return nil, err
	}
	return &pb.SnapshotResponse{Lsn: end.LSN}, os.Rename(tmp, dst)
}

func (s *server) Append(ctx context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	r, err := s.byKey(req.GetCollection(), req.GetShard())
	if err != nil {
		return nil, err
	}
	in := &replication.AppendRequest{
		Epoch: req.GetEpoch(), Prev: wal.Pos{Epoch: req.GetPrev().GetEpoch(), LSN: req.GetPrev().GetLsn()}, Recs: make([]wal.Record, len(req.GetRecords())),
		Commit: req.GetCommit(), Last: req.GetLast(), Settled: req.GetSettled(), Compacted: req.GetCompacted(),
	}
	for i, rec := range req.GetRecords() {
		in.Recs[i] = wal.Record{Pos: wal.Pos{Epoch: rec.GetPos().GetEpoch(), LSN: rec.GetPos().GetLsn()}, Type: uint8(rec.GetType()), Payload: rec.GetPayload()}
	}
	from, _ := rpc.Caller(ctx)
	res, err := r.HandleAppend(ctx, from, in)
	if err != nil {
		return nil, err
	}
	return &pb.AppendResponse{Instance: res.Instance, Promised: res.Promised, Ok: res.OK, Match: res.Match, Hint: res.Hint}, nil
}

func (s *server) AcceptEpoch(ctx context.Context, req *pb.AcceptEpochRequest) (*pb.AcceptEpochResponse, error) {
	r, err := s.byKey(req.GetCollection(), req.GetShard())
	if err != nil {
		return nil, err
	}
	v, err := r.HandleAcceptEpoch(ctx, req.GetEpoch())
	if err != nil {
		return nil, err
	}
	left := v.LeaseLeft.Milliseconds()
	if v.LeaseLeft > 0 {
		left++ // round up: a wait that is too short would allow two primaries
	}
	return &pb.AcceptEpochResponse{
		Instance: v.Instance, Ok: v.OK, Promised: v.Promised, Last: &pb.Position{Epoch: v.Last.Epoch, Lsn: v.Last.LSN},
		WasPrimary: v.WasPrimary, LeaseLeftMs: left,
	}, nil
}

func (s *server) FetchSnapshot(req *pb.FetchSnapshotRequest, stream grpc.ServerStreamingServer[pb.FetchSnapshotResponse]) error {
	ctx := stream.Context()
	r, err := s.byKey(req.GetCollection(), req.GetShard())
	if err != nil {
		return err
	}
	select {
	case s.outgoing <- struct{}{}:
		defer func() { <-s.outgoing }()
	default:
		return status.Error(codes.ResourceExhausted, "another snapshot is being sent")
	}
	if err := os.MkdirAll(s.path("outgoing"), 0o750); err != nil {
		return err
	}
	dir := s.path("outgoing", uuid.NewString())
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			s.log.Warn().Err(err).Msg("cannot delete a sent snapshot")
		}
	}()
	end, err := r.Snapshot(dir)
	if err != nil {
		return err
	}
	s.m.snapshots.Inc()
	limit := rate.NewLimiter(snapshotRate, 4*snapshotChunk)
	err = filepath.WalkDir(dir, func(file string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, file)
		if err != nil {
			return err
		}
		return sendFile(ctx, stream, limit, file, filepath.ToSlash(rel))
	})
	if err != nil {
		return err
	}
	return stream.Send(&pb.FetchSnapshotResponse{End: &pb.Position{Epoch: end.Epoch, Lsn: end.LSN}})
}

func sendFile(ctx context.Context, stream grpc.ServerStreamingServer[pb.FetchSnapshotResponse], limit *rate.Limiter, file, name string) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	for first := true; ; first = false {
		buf := make([]byte, snapshotChunk) // gRPC may keep it after Send
		n, err := io.ReadFull(f, buf)
		end := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !end {
			return err
		}
		if n > 0 || first {
			if err := limit.WaitN(ctx, n); err != nil {
				return err
			}
			m := &pb.FetchSnapshotResponse{Data: buf[:n]}
			if first {
				m.Path = name
			}
			if err := stream.Send(m); err != nil {
				return err
			}
		}
		if end {
			return nil
		}
	}
}

func (s *server) Join(ctx context.Context, req *pb.JoinRequest) (*pb.JoinResponse, error) {
	var node metadata.Node
	if err := json.Unmarshal(req.GetNode(), &node); err != nil {
		return nil, status.Error(codes.InvalidArgument, "bad node")
	}
	caller, _ := rpc.Caller(ctx)
	if s.group.IsLeader() {
		if caller != node.ID && s.group.State().Nodes[caller] == nil {
			return nil, status.Error(codes.PermissionDenied, "a node can only register itself")
		}
		return &pb.JoinResponse{}, refusal(s.ctl.join(ctx, &node))
	}
	leader := s.group.Leader()
	if caller != node.ID || leader == "" || leader == s.c.ID { // pass on once at most
		return nil, metadata.ErrNoLeader
	}
	return &pb.JoinResponse{}, refusal(s.pool.Join(ctx, s.address(leader), &node))
}

func (s *server) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if caller, _ := rpc.Caller(ctx); caller != req.GetNode() {
		return nil, status.Error(codes.PermissionDenied, "a node can only report itself")
	}
	v, err := s.ctl.heartbeat(req.GetNode())
	return &pb.HeartbeatResponse{Version: v}, err
}

func (s *server) WatchShardMap(_ *pb.WatchShardMapRequest, stream grpc.ServerStreamingServer[pb.WatchShardMapResponse]) error {
	for {
		st, changed := s.group.Watch()
		b, err := json.Marshal(st)
		if err != nil {
			return err
		}
		if err := stream.Send(&pb.WatchShardMapResponse{Version: st.Version, State: b}); err != nil {
			return err
		}
		select {
		case <-changed:
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-s.ctx.Done():
			return status.Error(codes.Unavailable, "the node is stopping")
		}
	}
}

// clientCommands are the changes that the API and the worker may ask for.
var clientCommands = []string{
	metadata.CmdCreateCollection, metadata.CmdDropCollection, metadata.CmdAddLearner, metadata.CmdRemoveLearner, metadata.CmdRemoveMember,
}

func (s *server) ApplyChange(ctx context.Context, req *pb.ApplyChangeRequest) (*pb.ApplyChangeResponse, error) {
	var c metadata.Command
	if err := json.Unmarshal(req.GetCommand(), &c); err != nil {
		return nil, status.Error(codes.InvalidArgument, "bad command")
	}
	if _, role := rpc.Caller(ctx); role != rpc.RoleNode && !slices.Contains(clientCommands, c.Type) {
		return nil, status.Error(codes.PermissionDenied, "only nodes may do this")
	}
	r, err := s.change(ctx, &c, req.GetForwarded())
	if err != nil {
		return nil, refusal(err)
	}
	return &pb.ApplyChangeResponse{Version: r.Version, Epoch: r.Epoch}, nil
}

func refusal(err error) error {
	switch {
	case errors.Is(err, metadata.ErrRefused):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, metadata.ErrNoLeader):
		return status.Error(codes.Unavailable, err.Error())
	}
	return err
}

func (s *server) NodeStatus(context.Context, *pb.NodeStatusRequest) (*pb.NodeStatusResponse, error) {
	out := &pb.NodeStatusResponse{Node: s.c.ID, MetadataLeader: s.group.Leader()}
	for k, st := range s.states() {
		out.Replicas = append(out.Replicas, &pb.ReplicaStatus{
			Collection: k.Collection, Shard: uint32(k.Shard), Epoch: st.Epoch, Leading: st.Leading, Last: st.Last.LSN,
			Applied: st.Applied, Commit: st.Commit, Items: int64(st.Shard.Items), State: stateName(&st),
		})
	}
	return out, nil
}

func (n *Node) states() map[replication.Key]replication.State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make(map[replication.Key]replication.State, len(n.replicas))
	for k, r := range n.replicas {
		out[k] = r.State()
	}
	return out
}

func stateName(s *replication.State) string {
	switch {
	case s.Err != nil:
		return "not_ready"
	case s.Leading:
		return "primary"
	case s.Fresh:
		return "follower"
	}
	return "behind"
}
