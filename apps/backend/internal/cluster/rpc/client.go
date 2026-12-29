package rpc

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/replication"
	"vectordb/internal/engine/fsutil"
	"vectordb/internal/engine/wal"
	pb "vectordb/proto/cluster/v1"
)

// MaxMessage limits a gRPC message. A batch of 500 vectors with 4,096 dimensions takes 8 MB.
const MaxMessage = 32 << 20

const (
	keepaliveTime    = 10 * time.Second
	keepaliveTimeout = 2 * time.Second
	maxReconnect     = 500 * time.Millisecond
	connectTimeout   = time.Second
)

// Pool holds one connection to each address.
type Pool struct {
	tls  *tls.Config
	dial Dialer

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// Dialer opens a TCP connection. Tests replace it to cut the network.
type Dialer func(ctx context.Context, addr string) (net.Conn, error)

func dialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return (&net.Dialer{Timeout: connectTimeout}).DialContext(ctx, "tcp", addr)
}

// NewPool returns an empty pool. A nil dial means normal TCP.
func NewPool(c *tls.Config, dial Dialer) *Pool {
	if dial == nil {
		dial = dialTCP
	}
	return &Pool{tls: c, dial: dial, conns: map[string]*grpc.ClientConn{}}
}

// Close closes all connections.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	clear(p.conns)
}

func (p *Pool) conn(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c := p.conns[addr]; c != nil {
		return c, nil
	}
	if addr == "" {
		return nil, status.Error(codes.Unavailable, "unknown address")
	}
	c, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithContextDialer(p.dial),
		grpc.WithTransportCredentials(credentials.NewTLS(p.tls)),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessage), grpc.MaxCallSendMsgSize(MaxMessage)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: keepaliveTime, Timeout: keepaliveTimeout, PermitWithoutStream: true}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: maxReconnect}, MinConnectTimeout: connectTimeout,
		}),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		return nil, fmt.Errorf("rpc: connect: %w", err)
	}
	p.conns[addr] = c
	return c, nil
}

// Ready waits until addr is connected. If it fails, nothing has been sent, so the caller may safely try again.
func (p *Pool) Ready(ctx context.Context, addr string) error {
	c, err := p.conn(addr)
	if err != nil {
		return err
	}
	for {
		st := c.GetState()
		switch st {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			return status.Error(codes.Unavailable, "not connected")
		case connectivity.Idle:
			c.Connect()
		case connectivity.Connecting:
		}
		if !c.WaitForStateChange(ctx, st) {
			return ctx.Err()
		}
	}
}

// Shards returns a client for a node's shards.
func (p *Pool) Shards(addr string) (pb.ShardServiceClient, error) {
	c, err := p.conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewShardServiceClient(c), nil
}

// Cluster returns a client for membership and the shard map.
func (p *Pool) Cluster(addr string) (pb.ClusterServiceClient, error) {
	c, err := p.conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewClusterServiceClient(c), nil
}

func (p *Pool) replication(addr string) (pb.ReplicationServiceClient, error) {
	c, err := p.conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewReplicationServiceClient(c), nil
}

// ApplyChange sends a command to the node at addr, which passes it on to the metadata leader.
func (p *Pool) ApplyChange(ctx context.Context, addr string, c *metadata.Command, forwarded bool) (*pb.ApplyChangeResponse, error) {
	cl, err := p.Cluster(addr)
	if err != nil {
		return nil, err
	}
	res, err := cl.ApplyChange(ctx, &pb.ApplyChangeRequest{Command: c.Encode(), Forwarded: forwarded})
	if status.Code(err) == codes.FailedPrecondition {
		return nil, fmt.Errorf("%w: %s", metadata.ErrRefused, status.Convert(err).Message())
	}
	return res, err
}

// DecodeState reads a shard map.
func DecodeState(m *pb.WatchShardMapResponse) (*metadata.State, error) {
	s := metadata.NewState()
	if err := json.Unmarshal(m.GetState(), s); err != nil {
		return nil, fmt.Errorf("rpc: decode shard map: %w", err)
	}
	return s, nil
}

// Transport implements replication.Transport. Address finds a node.
type Transport struct {
	Pool    *Pool
	Address func(node string) string
}

func position(p wal.Pos) *pb.Position { return &pb.Position{Epoch: p.Epoch, Lsn: p.LSN} }

func fromPosition(p *pb.Position) wal.Pos { return wal.Pos{Epoch: p.GetEpoch(), LSN: p.GetLsn()} }

// Append implements replication.Transport.
func (t *Transport) Append(ctx context.Context, node string, k replication.Key, r *replication.AppendRequest) (*replication.AppendResponse, error) {
	c, err := t.Pool.replication(t.Address(node))
	if err != nil {
		return nil, err
	}
	recs := make([]*pb.Record, len(r.Recs))
	for i, rec := range r.Recs {
		recs[i] = &pb.Record{Pos: position(rec.Pos), Type: uint32(rec.Type), Payload: rec.Payload}
	}
	res, err := c.Append(ctx, &pb.AppendRequest{
		Collection: k.Collection, Shard: uint32(k.Shard), Epoch: r.Epoch, Prev: position(r.Prev), Records: recs,
		Commit: r.Commit, Last: r.Last, Settled: r.Settled, Compacted: r.Compacted,
	})
	if err != nil {
		return nil, err
	}
	return &replication.AppendResponse{
		Instance: res.GetInstance(), Promised: res.GetPromised(), OK: res.GetOk(), Match: res.GetMatch(), Hint: res.GetHint(),
	}, nil
}

// AcceptEpoch asks a node for its vote.
func (t *Transport) AcceptEpoch(ctx context.Context, node string, k replication.Key, epoch uint64) (*replication.Vote, error) {
	c, err := t.Pool.replication(t.Address(node))
	if err != nil {
		return nil, err
	}
	r, err := c.AcceptEpoch(ctx, &pb.AcceptEpochRequest{Collection: k.Collection, Shard: uint32(k.Shard), Epoch: epoch})
	if err != nil {
		return nil, err
	}
	return &replication.Vote{
		Node: node, Instance: r.GetInstance(), OK: r.GetOk(), Promised: r.GetPromised(), Last: fromPosition(r.GetLast()),
		WasPrimary: r.GetWasPrimary(), LeaseLeft: time.Duration(r.GetLeaseLeftMs()) * time.Millisecond,
	}, nil
}

// FetchSnapshot implements replication.Transport.
func (t *Transport) FetchSnapshot(ctx context.Context, node string, k replication.Key, dst string) (wal.Pos, error) {
	c, err := t.Pool.replication(t.Address(node))
	if err != nil {
		return wal.Pos{}, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.FetchSnapshot(ctx, &pb.FetchSnapshotRequest{Collection: k.Collection, Shard: uint32(k.Shard)})
	if err != nil {
		return wal.Pos{}, err
	}
	var f *os.File
	finish := func() error {
		if f == nil {
			return nil
		}
		err := errors.Join(f.Sync(), f.Close())
		f = nil
		return err
	}
	defer func() { _ = finish() }()
	var end wal.Pos
	for {
		// A primary that stops sending must not block the replica for ever.
		stalled := time.AfterFunc(snapshotStall, cancel)
		m, err := stream.Recv()
		stalled.Stop()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return wal.Pos{}, err
		}
		if m.GetPath() != "" {
			if err := finish(); err != nil {
				return wal.Pos{}, err
			}
			if !filepath.IsLocal(filepath.FromSlash(m.GetPath())) {
				return wal.Pos{}, errors.New("rpc: snapshot has an unsafe path")
			}
			path := filepath.Join(dst, filepath.FromSlash(m.GetPath()))
			if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
				return wal.Pos{}, err
			}
			if f, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err != nil {
				return wal.Pos{}, err
			}
		}
		if len(m.GetData()) > 0 {
			if f == nil {
				return wal.Pos{}, errors.New("rpc: snapshot data without a file")
			}
			if _, err := f.Write(m.GetData()); err != nil {
				return wal.Pos{}, err
			}
		}
		if m.GetEnd() != nil {
			end = fromPosition(m.GetEnd())
		}
	}
	if err := finish(); err != nil {
		return wal.Pos{}, err
	}
	if end.LSN == 0 {
		return wal.Pos{}, errors.New("rpc: snapshot is incomplete")
	}
	return end, syncDirs(dst)
}

func syncDirs(root string) error {
	return filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		return fsutil.SyncDir(path)
	})
}

const snapshotStall = 30 * time.Second

// Join registers a node through the node at addr.
func (p *Pool) Join(ctx context.Context, addr string, n *metadata.Node) error {
	cl, err := p.Cluster(addr)
	if err != nil {
		return err
	}
	b, err := json.Marshal(n)
	if err != nil {
		return fmt.Errorf("rpc: encode node: %w", err)
	}
	_, err = cl.Join(ctx, &pb.JoinRequest{Node: b})
	if status.Code(err) == codes.FailedPrecondition {
		return fmt.Errorf("%w: %s", metadata.ErrRefused, status.Convert(err).Message())
	}
	return err
}
