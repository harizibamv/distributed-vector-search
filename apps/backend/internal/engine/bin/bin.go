// Package bin reads and writes little-endian binary data with bounds checks. A Reader never panics: the
// first problem is kept, and every later read returns zero values.
package bin

import (
	"encoding/binary"
	"errors"
	"math"
	"unsafe"
)

// ErrShort reports data that ends early or contains an impossible length.
var ErrShort = errors.New("bin: truncated or malformed data")

// Reader decodes a byte slice.
type Reader struct {
	b   []byte
	err error
}

// NewReader returns a reader over b. Values returned by Bytes are views into b.
func NewReader(b []byte) *Reader { return &Reader{b: b} }

// Err returns the first error.
func (r *Reader) Err() error { return r.err }

// Len returns the number of unread bytes.
func (r *Reader) Len() int { return len(r.b) }

// Done returns an error if reading failed or if data is left over.
func (r *Reader) Done() error {
	if r.err == nil && len(r.b) != 0 {
		return ErrShort
	}
	return r.err
}

// Bytes returns the next n bytes.
func (r *Reader) Bytes(n int) []byte {
	if r.err != nil || n < 0 || n > len(r.b) {
		r.err = ErrShort
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out
}

// U8 reads one byte.
func (r *Reader) U8() uint8 {
	if b := r.Bytes(1); b != nil {
		return b[0]
	}
	return 0
}

// U16 reads two bytes.
func (r *Reader) U16() uint16 {
	if b := r.Bytes(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

// U32 reads four bytes.
func (r *Reader) U32() uint32 {
	if b := r.Bytes(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

// U64 reads eight bytes.
func (r *Reader) U64() uint64 {
	if b := r.Bytes(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

// F64 reads a float64.
func (r *Reader) F64() float64 { return math.Float64frombits(r.U64()) }

// String reads a length-prefixed string.
func (r *Reader) String() string { return string(r.Bytes(int(r.U32()))) }

// String16 reads a string with a two-byte length.
func (r *Reader) String16() string { return string(r.Bytes(int(r.U16()))) }

// Fixed is a fixed-size number.
type Fixed interface {
	~uint32 | ~uint64 | ~int64 | ~float32 | ~float64
}

// ReadSlice reads n numbers into new memory.
func ReadSlice[T Fixed](r *Reader, n int) []T {
	size := int(unsafe.Sizeof(*new(T)))
	if n < 0 || n > r.Len()/size {
		r.err = ErrShort
		return nil
	}
	out := make([]T, n)
	copy(AsBytes(out), r.Bytes(n*size))
	return out
}

// AppendSlice appends the raw bytes of s.
func AppendSlice[T Fixed](b []byte, s []T) []byte { return append(b, AsBytes(s)...) }

// AsBytes views a slice as bytes. The formats here are little-endian, as is every supported platform.
func AsBytes[T Fixed](s []T) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice((*byte)(unsafe.Pointer(&s[0])), len(s)*int(unsafe.Sizeof(s[0]))) // plain numbers
}

// AppendString appends a length-prefixed string.
func AppendString(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint32(b, uint32(len(s))), s...)
}

// AppendString16 appends a string with a two-byte length.
func AppendString16(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint16(b, uint16(len(s))), s...)
}
