package fenestra

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"unicode/utf8"
)

// Writer emits a snapshot stream over a forward-only io.Writer. It never
// seeks and never buffers more than one row, so a producer can stream records
// directly from a storage range scan without knowing counts upfront.
//
// The header is written lazily on the first frame (or on Close, producing a
// valid empty snapshot). Errors are sticky: after any method returns an
// error, every subsequent call returns an error and the stream must be
// discarded. Writer is not safe for concurrent use.
type Writer struct {
	bw      *bufio.Writer
	scratch [binary.MaxVarintLen64]byte

	started  bool // header written
	hasTable bool // at least one TABLE frame written
	closed   bool
	err      error // sticky
}

// NewWriter returns a Writer emitting to w. The caller remains responsible
// for closing/syncing w itself; Writer.Close only finalizes and flushes the
// stream.
func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriter(w)}
}

// Meta writes an informational key/value annotation. Consumers may ignore it;
// restore correctness must never depend on one. It may appear anywhere in the
// stream.
func (w *Writer) Meta(key string, value []byte) error {
	if err := w.ensureWritable(); err != nil {
		return err
	}
	return w.frame(tagMeta, func() error {
		if err := w.writeBytes([]byte(key)); err != nil {
			return err
		}
		return w.writeBytes(value)
	})
}

// Table declares the current table: subsequent Record calls belong to it
// until the next Table call. The id must be a non-empty UTF-8 string, stable
// across all shards and cores of the application (it is the universal address
// of the table). A table may be declared more than once; its record sets
// concatenate. sorted declares that the records of this section are sorted
// ascending by key; it is advisory.
func (w *Writer) Table(id string, sorted bool) error {
	if err := w.ensureWritable(); err != nil {
		return err
	}
	if id == "" {
		w.err = fmt.Errorf("%w: empty table id", ErrMalformed)
		return w.err
	}
	if !utf8.ValidString(id) {
		w.err = fmt.Errorf("%w: table id is not valid UTF-8", ErrMalformed)
		return w.err
	}
	err := w.frame(tagTable, func() error {
		if err := w.writeBytes([]byte(id)); err != nil {
			return err
		}
		var flags uint64
		if sorted {
			flags |= flagSorted
		}
		return w.writeUvarint(flags)
	})
	if err == nil {
		w.hasTable = true
	}
	return err
}

// Record writes one row of the current table. The key must be the row's
// canonical key within the table — no storage prefixes. Empty keys and empty
// values are legal. Calling Record before any Table returns ErrNoTable.
func (w *Writer) Record(key, value []byte) error {
	if err := w.ensureWritable(); err != nil {
		return err
	}
	if !w.hasTable {
		w.err = ErrNoTable
		return w.err
	}
	return w.frame(tagRecord, func() error {
		if err := w.writeBytes(key); err != nil {
			return err
		}
		return w.writeBytes(value)
	})
}

// Close writes the mandatory END frame and flushes. It does not close the
// underlying writer. Close is idempotent; any other method called after Close
// returns ErrClosed.
func (w *Writer) Close() error {
	if w.closed {
		return w.err
	}
	if w.err != nil {
		w.closed = true
		return w.err
	}
	if err := w.ensureHeader(); err != nil {
		w.closed = true
		return err
	}
	if err := w.bw.WriteByte(tagEnd); err != nil {
		w.err = err
		w.closed = true
		return err
	}
	if err := w.bw.Flush(); err != nil {
		w.err = err
		w.closed = true
		return err
	}
	w.closed = true
	return nil
}

func (w *Writer) ensureWritable() error {
	if w.closed {
		return ErrClosed
	}
	if w.err != nil {
		return w.err
	}
	return w.ensureHeader()
}

func (w *Writer) ensureHeader() error {
	if w.started {
		return nil
	}
	if _, err := w.bw.Write(Magic[:]); err != nil {
		w.err = err
		return err
	}
	if err := w.writeUvarint(Version); err != nil {
		return err
	}
	w.started = true
	return nil
}

// frame writes a tag byte followed by the frame body.
func (w *Writer) frame(tag byte, body func() error) error {
	if err := w.bw.WriteByte(tag); err != nil {
		w.err = err
		return err
	}
	return body()
}

func (w *Writer) writeUvarint(v uint64) error {
	n := binary.PutUvarint(w.scratch[:], v)
	if _, err := w.bw.Write(w.scratch[:n]); err != nil {
		w.err = err
		return err
	}
	return nil
}

func (w *Writer) writeBytes(b []byte) error {
	if err := w.writeUvarint(uint64(len(b))); err != nil {
		return err
	}
	if _, err := w.bw.Write(b); err != nil {
		w.err = err
		return err
	}
	return nil
}
