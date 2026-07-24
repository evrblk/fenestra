package fenestra

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"unicode/utf8"
)

// Reader is a pull iterator over the frames of a snapshot stream. It reads
// the stream front to back exactly once and never looks ahead.
//
// Next returns io.EOF only after a well-formed END frame; a stream that ends
// anywhere else fails with ErrTruncated. Frame.Key and Frame.Value alias
// buffers owned by the Reader and are valid only until the next call to Next.
// Reader is not safe for concurrent use.
type Reader struct {
	br     *bufio.Reader
	limits Limits

	started bool // header consumed
	done    bool // END frame consumed
	err     error

	table  string // current table id; "" before the first TABLE frame
	keyBuf []byte
	valBuf []byte
}

// NewReader returns a Reader over r. Zero fields of limits fall back to
// DefaultLimits. The header is validated on the first call to Next.
func NewReader(r io.Reader, limits Limits) *Reader {
	return &Reader{
		br:     bufio.NewReader(r),
		limits: limits.withDefaults(),
	}
}

// Next returns the next frame. After the END frame it returns io.EOF (and
// keeps returning it); bytes past the END frame are never read. All other
// errors are terminal and wrap one of the package sentinel errors.
func (r *Reader) Next() (Frame, error) {
	if r.err != nil {
		return Frame{}, r.err
	}
	if r.done {
		return Frame{}, io.EOF
	}
	if !r.started {
		if err := r.readHeader(); err != nil {
			return Frame{}, r.fail(err)
		}
		r.started = true
	}

	tag, err := r.br.ReadByte()
	if err != nil {
		return Frame{}, r.fail(truncated(err))
	}

	switch tag {
	case tagEnd:
		r.done = true
		return Frame{}, io.EOF

	case tagTable:
		name, err := r.readSized(r.limits.MaxTableIDLen, "table id", nil)
		if err != nil {
			return Frame{}, r.fail(err)
		}
		if len(name) == 0 {
			return Frame{}, r.fail(fmt.Errorf("%w: empty table id", ErrMalformed))
		}
		if !utf8.Valid(name) {
			return Frame{}, r.fail(fmt.Errorf("%w: table id is not valid UTF-8", ErrMalformed))
		}
		flags, err := r.readUvarint()
		if err != nil {
			return Frame{}, r.fail(err)
		}
		if flags&^knownFlags != 0 {
			return Frame{}, r.fail(fmt.Errorf("%w: reserved table flag bits 0x%x", ErrMalformed, flags&^knownFlags))
		}
		r.table = string(name)
		return Frame{
			Kind:   FrameTable,
			Table:  r.table,
			Sorted: flags&flagSorted != 0,
		}, nil

	case tagRecord:
		if r.table == "" {
			return Frame{}, r.fail(ErrNoTable)
		}
		key, value, err := r.readKeyValue()
		if err != nil {
			return Frame{}, r.fail(err)
		}
		return Frame{
			Kind:  FrameRecord,
			Table: r.table,
			Key:   key,
			Value: value,
		}, nil

	case tagMeta:
		key, value, err := r.readKeyValue()
		if err != nil {
			return Frame{}, r.fail(err)
		}
		return Frame{
			Kind:  FrameMeta,
			Key:   key,
			Value: value,
		}, nil

	default:
		return Frame{}, r.fail(fmt.Errorf("%w: unknown frame tag 0x%02x", ErrMalformed, tag))
	}
}

func (r *Reader) fail(err error) error {
	r.err = err
	return err
}

func (r *Reader) readHeader() error {
	var magic [4]byte
	if _, err := io.ReadFull(r.br, magic[:]); err != nil {
		return truncated(err)
	}
	if magic != Magic {
		return fmt.Errorf("%w: %q", ErrBadMagic, magic[:])
	}
	version, err := r.readUvarint()
	if err != nil {
		return err
	}
	if version != Version {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, version)
	}
	return nil
}

func (r *Reader) readKeyValue() (key, value []byte, err error) {
	key, err = r.readSized(r.limits.MaxKeyLen, "key", &r.keyBuf)
	if err != nil {
		return nil, nil, err
	}
	value, err = r.readSized(r.limits.MaxValueLen, "value", &r.valBuf)
	if err != nil {
		return nil, nil, err
	}
	return key, value, nil
}

// readSized reads a varint length bounded by limit, then that many bytes.
// When buf is non-nil the bytes land in *buf (grown as needed and retained
// for reuse); otherwise a fresh slice is allocated.
func (r *Reader) readSized(limit int, what string, buf *[]byte) ([]byte, error) {
	n, err := r.readUvarint()
	if err != nil {
		return nil, err
	}
	if n > uint64(limit) {
		return nil, fmt.Errorf("%w: %s length %d exceeds limit %d", ErrLimitExceeded, what, n, limit)
	}

	var b []byte
	if buf != nil {
		if uint64(cap(*buf)) < n {
			*buf = make([]byte, n)
		}
		b = (*buf)[:n]
	} else {
		b = make([]byte, n)
	}
	if _, err := io.ReadFull(r.br, b); err != nil {
		return nil, truncated(err)
	}
	return b, nil
}

func (r *Reader) readUvarint() (uint64, error) {
	v, err := binary.ReadUvarint(r.br)
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return 0, truncated(err)
		}
		// binary.ReadUvarint reports overflow as a plain error.
		return 0, fmt.Errorf("%w: %v", ErrMalformed, err)
	}
	return v, nil
}

// truncated maps an unexpected end of stream to ErrTruncated; any other I/O
// error passes through.
func truncated(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return ErrTruncated
	}
	return err
}
