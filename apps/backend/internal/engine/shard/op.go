package shard

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"vectordb/internal/engine/bin"
	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/schema"
)

// Log record types. They are stored on disk; never renumber them.
const (
	OpUpsert uint8 = 1
	OpPatch  uint8 = 2
	OpDelete uint8 = 3
	OpNoop   uint8 = 4
)

// MaxIDBytes limits an item ID.
const MaxIDBytes = 256

// ErrOp reports an operation that cannot be applied.
var ErrOp = errors.New("invalid operation")

// Op is one change to a shard.
type Op struct {
	Type   uint8
	ID     string
	Vector []float32
	Attrs  *schema.Attrs
	Patch  *schema.Patch

	rawVector []byte // set by decodeOp, to copy the vector only once
}

// Prepare validates an operation and brings its vector into the metric's form. It must run before the
// operation is logged, so that every replica stores the same bytes.
func (op *Op) Prepare(dim int, m distance.Metric) error {
	if op.Type != OpNoop && (op.ID == "" || len(op.ID) > MaxIDBytes) {
		return fmt.Errorf("%w: the ID must have 1 to %d bytes", ErrOp, MaxIDBytes)
	}
	switch op.Type {
	case OpUpsert:
		if op.Attrs == nil {
			return fmt.Errorf("%w: missing attributes", ErrOp)
		}
		if err := distance.Validate(op.Vector, dim); err != nil {
			return err
		}
		return m.Prepare(op.Vector)
	case OpPatch:
		if op.Patch == nil {
			return fmt.Errorf("%w: missing patch", ErrOp)
		}
	case OpDelete, OpNoop:
	default:
		return fmt.Errorf("%w: type %d", ErrOp, op.Type)
	}
	return nil
}

// Encode returns the log payload.
func (op *Op) Encode() []byte {
	if op.Type == OpNoop {
		return nil
	}
	b := make([]byte, 0, 64+len(op.ID)+4*len(op.Vector))
	b = bin.AppendString16(b, op.ID)
	switch op.Type {
	case OpUpsert:
		b = bin.AppendSlice(b, op.Vector)
		b = schema.AppendAttrs(b, op.Attrs)
	case OpPatch:
		b = schema.AppendPatch(b, op.Patch)
	}
	return b
}

// DecodeOp reads an operation from another process. The caller must run Prepare on the result.
func DecodeOp(s *schema.Schema, dim int, typ uint8, payload []byte) (Op, error) {
	op, err := decodeOp(s, dim, typ, payload)
	if err != nil || typ != OpUpsert {
		return op, err
	}
	op.Vector = make([]float32, dim)
	for i := range op.Vector {
		op.Vector[i] = math.Float32frombits(binary.LittleEndian.Uint32(op.rawVector[4*i:]))
	}
	op.rawVector = nil
	return op, nil
}

func decodeOp(s *schema.Schema, dim int, typ uint8, payload []byte) (Op, error) {
	op := Op{Type: typ}
	if typ == OpNoop {
		return op, nil
	}
	r := bin.NewReader(payload)
	op.ID = r.String16()
	var err error
	switch typ {
	case OpUpsert:
		op.rawVector = r.Bytes(4 * dim)
		if r.Err() == nil {
			op.Attrs, err = s.ReadAttrs(r)
		}
	case OpPatch:
		op.Patch, err = s.ReadPatch(r)
	case OpDelete:
	default:
		return op, fmt.Errorf("%w: type %d", ErrOp, typ)
	}
	if err == nil {
		err = r.Done()
	}
	if err != nil {
		return op, fmt.Errorf("%w: %w", ErrOp, err)
	}
	return op, nil
}
