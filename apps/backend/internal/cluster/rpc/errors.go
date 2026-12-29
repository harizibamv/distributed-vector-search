package rpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"vectordb/internal/cluster/replication"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/shard"
	"vectordb/internal/engine/wal"
	"vectordb/internal/vector"
)

// The meaning of each code between nodes and the coordinator. FailedPrecondition promises that nothing was
// written, so a write may be sent again. Any code that is not listed says nothing about the outcome.
var table = []struct {
	err  error
	code codes.Code
	back error
}{
	{replication.ErrNotPrimary, codes.FailedPrecondition, replication.ErrNotReady},
	{replication.ErrNotReady, codes.FailedPrecondition, replication.ErrNotReady},
	{replication.ErrBusy, codes.ResourceExhausted, vector.ErrOverloaded},
	{shard.ErrOverloaded, codes.ResourceExhausted, vector.ErrOverloaded},
	{vector.ErrOverloaded, codes.ResourceExhausted, vector.ErrOverloaded},
	{replication.ErrBehind, codes.OutOfRange, replication.ErrBehind},
	{vector.ErrNotFound, codes.NotFound, vector.ErrNotFound},
	{shard.ErrOp, codes.InvalidArgument, vector.ErrInvalid},
	{shard.ErrBadQuery, codes.InvalidArgument, vector.ErrInvalid},
	{filter.ErrTenant, codes.InvalidArgument, vector.ErrInvalid},
	{vector.ErrInvalid, codes.InvalidArgument, vector.ErrInvalid},
	{wal.ErrCompacted, codes.Unavailable, nil},
	{context.DeadlineExceeded, codes.DeadlineExceeded, context.DeadlineExceeded},
	{context.Canceled, codes.Canceled, context.Canceled},
}

// ToStatus converts an error for the wire.
func ToStatus(err error) error {
	if err == nil {
		return nil
	}
	for _, t := range table {
		if errors.Is(err, t.err) {
			return status.Error(t.code, err.Error())
		}
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unknown, err.Error())
}

type remoteError struct {
	error
	msg string
}

func (e remoteError) Error() string { return e.msg }
func (e remoteError) Unwrap() error { return e.error }

// FromStatus converts an error from the wire. It returns err itself if the code has no meaning in the table.
func FromStatus(err error) error {
	code := status.Code(err)
	for _, t := range table {
		if err != nil && t.code == code && t.back != nil {
			return remoteError{t.back, status.Convert(err).Message()}
		}
	}
	return err
}
