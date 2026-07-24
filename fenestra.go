// Package fenestra implements the Monstera core snapshot stream format.
//
// The name comes from the fenestrations (the holes) of a monstera leaf.
//
// A snapshot is a flat, single-pass, write-once stream of frames:
//
//	snapshot := "MSNP" version frame* END
//	TABLE    := 0x01 len name flags   -- declares the current table
//	RECORD   := 0x02 klen key vlen value
//	META     := 0x03 klen key vlen value
//	END      := 0x00                  -- mandatory; absence means truncation
//
// All integers are unsigned LEB128 varints; all byte strings are
// length-prefixed. Rows are logically addressed as (table id, canonical key):
// table ids are application-wide stable UTF-8 names, and keys carry no
// storage prefixes, which is what makes snapshots portable between cores of
// one application.
//
// The format never requires the producer to know record counts upfront (a
// storage range scan can stream rows directly into a Writer) and never
// requires the consumer to look ahead (a Reader yields frames in one pass and
// fails with ErrTruncated if the stream ends before the END frame).
package fenestra

import (
	"errors"
	"fmt"
)

// Magic is the 4-byte stream prefix: "MSNP" (Monstera SNaPshot).
var Magic = [4]byte{'M', 'S', 'N', 'P'}

// Version is the format version this package writes and the only version it
// accepts when reading.
const Version = 1

// Frame tags.
const (
	tagEnd    byte = 0x00
	tagTable  byte = 0x01
	tagRecord byte = 0x02
	tagMeta   byte = 0x03
)

// TABLE frame flag bits. All bits other than the ones defined here are
// reserved and must be zero in version 1.
const (
	flagSorted uint64 = 1 << 0
	knownFlags        = flagSorted
)

// FrameKind identifies the kind of a frame returned by Reader.Next.
type FrameKind int

const (
	// FrameTable declares the current table; subsequent records belong to it.
	FrameTable FrameKind = iota + 1
	// FrameRecord is one row of the current table.
	FrameRecord
	// FrameMeta is an informational key/value annotation. Consumers may
	// ignore every META frame; restore correctness must never depend on one.
	FrameMeta
)

func (k FrameKind) String() string {
	switch k {
	case FrameTable:
		return "TABLE"
	case FrameRecord:
		return "RECORD"
	case FrameMeta:
		return "META"
	default:
		return fmt.Sprintf("FrameKind(%d)", int(k))
	}
}

// Frame is one frame of the stream, as returned by Reader.Next.
//
// Key and Value alias buffers owned by the Reader and are valid only until
// the next call to Next; callers that retain them must copy.
type Frame struct {
	Kind FrameKind

	// Table is the current table id. It is set for FrameTable (the table
	// being declared) and for FrameRecord (the table the record belongs to).
	Table string

	// Sorted is set for FrameTable and reports whether the producer declared
	// the records of this section sorted ascending by key. It is advisory.
	Sorted bool

	// Key and Value are set for FrameRecord and FrameMeta.
	Key   []byte
	Value []byte
}

// Limits bounds the sizes a Reader will accept before allocating. A corrupt
// length fails the read instead of attempting the allocation. Zero fields
// fall back to the defaults.
type Limits struct {
	// MaxTableIDLen bounds TABLE frame names. Default 4 KiB.
	MaxTableIDLen int
	// MaxKeyLen bounds RECORD and META keys. Default 1 MiB.
	MaxKeyLen int
	// MaxValueLen bounds RECORD and META values. Default 256 MiB.
	MaxValueLen int
}

// DefaultLimits are the limits used for zero fields of Limits.
var DefaultLimits = Limits{
	MaxTableIDLen: 4 << 10,
	MaxKeyLen:     1 << 20,
	MaxValueLen:   256 << 20,
}

func (l Limits) withDefaults() Limits {
	if l.MaxTableIDLen == 0 {
		l.MaxTableIDLen = DefaultLimits.MaxTableIDLen
	}
	if l.MaxKeyLen == 0 {
		l.MaxKeyLen = DefaultLimits.MaxKeyLen
	}
	if l.MaxValueLen == 0 {
		l.MaxValueLen = DefaultLimits.MaxValueLen
	}
	return l
}

// Errors returned by Reader and Writer. Reader errors wrap these sentinels;
// use errors.Is to test.
var (
	// ErrBadMagic means the stream does not start with "MSNP".
	ErrBadMagic = errors.New("fenestra: bad magic")
	// ErrUnsupportedVersion means the stream declares a version this package
	// does not read.
	ErrUnsupportedVersion = errors.New("fenestra: unsupported version")
	// ErrTruncated means the stream ended before the END frame.
	ErrTruncated = errors.New("fenestra: truncated snapshot (no END frame)")
	// ErrMalformed means the stream violates the format grammar (unknown
	// frame tag, reserved flag bits, empty or invalid table id, ...).
	ErrMalformed = errors.New("fenestra: malformed snapshot")
	// ErrLimitExceeded means a declared length exceeds the Reader's Limits.
	ErrLimitExceeded = errors.New("fenestra: limit exceeded")
	// ErrNoTable means a RECORD was written or read before any TABLE frame.
	ErrNoTable = errors.New("fenestra: record before any table")
	// ErrClosed means a Writer method was called after Close.
	ErrClosed = errors.New("fenestra: writer is closed")
)
