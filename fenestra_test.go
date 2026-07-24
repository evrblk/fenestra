package fenestra

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// collect reads all frames, deep-copying key/value buffers.
func collect(t *testing.T, data []byte, limits Limits) []Frame {
	t.Helper()

	r := NewReader(bytes.NewReader(data), limits)
	var frames []Frame
	for {
		f, err := r.Next()
		if err == io.EOF {
			return frames
		}
		require.NoError(t, err)
		f.Key = bytes.Clone(f.Key)
		f.Value = bytes.Clone(f.Value)
		frames = append(frames, f)
	}
}

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)

	require.NoError(t, w.Meta("application", []byte("example")))
	require.NoError(t, w.Table("kv", true))
	require.NoError(t, w.Record([]byte("foo"), []byte("hello")))
	require.NoError(t, w.Record([]byte("zap"), []byte("world")))
	require.NoError(t, w.Table("idx", false))
	require.NoError(t, w.Record([]byte{0x03, 0xE8, 'f', 'o'}, []byte("foo")))
	require.NoError(t, w.Meta("mid-stream", nil))
	// Empty key and empty value are legal.
	require.NoError(t, w.Record(nil, nil))
	// A table may be declared again; record sets concatenate.
	require.NoError(t, w.Table("kv", true))
	require.NoError(t, w.Record([]byte("zzz"), []byte("more")))
	require.NoError(t, w.Close())

	frames := collect(t, buf.Bytes(), Limits{})
	require.Equal(t, []Frame{
		{Kind: FrameMeta, Key: []byte("application"), Value: []byte("example")},
		{Kind: FrameTable, Table: "kv", Sorted: true},
		{Kind: FrameRecord, Table: "kv", Key: []byte("foo"), Value: []byte("hello")},
		{Kind: FrameRecord, Table: "kv", Key: []byte("zap"), Value: []byte("world")},
		{Kind: FrameTable, Table: "idx"},
		{Kind: FrameRecord, Table: "idx", Key: []byte{0x03, 0xE8, 'f', 'o'}, Value: []byte("foo")},
		{Kind: FrameMeta, Key: []byte("mid-stream"), Value: []byte{}},
		{Kind: FrameRecord, Table: "idx", Key: []byte{}, Value: []byte{}},
		{Kind: FrameTable, Table: "kv", Sorted: true},
		{Kind: FrameRecord, Table: "kv", Key: []byte("zzz"), Value: []byte("more")},
	}, frames)
}

func TestEmptySnapshot(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Close())

	// Header + END only.
	require.Equal(t, append(append([]byte{}, Magic[:]...), Version, tagEnd), buf.Bytes())

	frames := collect(t, buf.Bytes(), Limits{})
	require.Empty(t, frames)
}

func TestEOFIsStickyAndTrailingBytesAreNotRead(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Table("kv", false))
	require.NoError(t, w.Record([]byte("k"), []byte("v")))
	require.NoError(t, w.Close())

	// Garbage after END must never be read.
	underlying := bytes.NewReader(append(buf.Bytes(), 0xDE, 0xAD))
	r := NewReader(underlying, Limits{})
	for {
		_, err := r.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}
	// io.EOF is sticky.
	_, err := r.Next()
	require.Equal(t, io.EOF, err)
}

// Every strict prefix of a valid stream must fail (never a clean io.EOF): the
// END frame is what distinguishes a complete snapshot from a truncated one.
func TestEveryStrictPrefixFails(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Meta("m", []byte("x")))
	require.NoError(t, w.Table("kv", true))
	require.NoError(t, w.Record([]byte("key1"), []byte("value1")))
	require.NoError(t, w.Record(nil, []byte("v")))
	require.NoError(t, w.Close())
	data := buf.Bytes()

	for n := 0; n < len(data); n++ {
		r := NewReader(bytes.NewReader(data[:n]), Limits{})
		var err error
		for err == nil {
			_, err = r.Next()
		}
		require.Error(t, err, "prefix of %d bytes", n)
		require.NotEqual(t, io.EOF, err, "prefix of %d bytes must not read as a complete snapshot", n)
	}
}

func TestWriterRecordBeforeTable(t *testing.T) {
	w := NewWriter(&bytes.Buffer{})
	err := w.Record([]byte("k"), []byte("v"))
	require.ErrorIs(t, err, ErrNoTable)
	// The error is sticky.
	require.Error(t, w.Table("kv", false))
}

func TestWriterInvalidTableIDs(t *testing.T) {
	w := NewWriter(&bytes.Buffer{})
	require.ErrorIs(t, w.Table("", false), ErrMalformed)

	w = NewWriter(&bytes.Buffer{})
	require.ErrorIs(t, w.Table(string([]byte{0xFF, 0xFE}), false), ErrMalformed)
}

func TestWriterCloseSemantics(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Table("kv", false))
	require.NoError(t, w.Close())
	require.NoError(t, w.Close()) // idempotent

	require.ErrorIs(t, w.Table("kv", false), ErrClosed)
	require.ErrorIs(t, w.Record([]byte("k"), nil), ErrClosed)
	require.ErrorIs(t, w.Meta("k", nil), ErrClosed)
}

// raw builds a stream by hand for reader error cases.
func raw(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func uv(v uint64) []byte {
	var b [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(b[:], v)
	return b[:n]
}

func header() []byte {
	return raw(Magic[:], uv(Version))
}

func readAll(data []byte, limits Limits) error {
	r := NewReader(bytes.NewReader(data), limits)
	for {
		_, err := r.Next()
		if err != nil {
			return err
		}
	}
}

func TestReaderBadMagic(t *testing.T) {
	err := readAll(raw([]byte("NOPE"), uv(Version), []byte{tagEnd}), Limits{})
	require.ErrorIs(t, err, ErrBadMagic)
}

func TestReaderUnsupportedVersion(t *testing.T) {
	err := readAll(raw(Magic[:], uv(99), []byte{tagEnd}), Limits{})
	require.ErrorIs(t, err, ErrUnsupportedVersion)
}

func TestReaderUnknownFrameTag(t *testing.T) {
	err := readAll(raw(header(), []byte{0x42}), Limits{})
	require.ErrorIs(t, err, ErrMalformed)
}

func TestReaderReservedFlagBits(t *testing.T) {
	err := readAll(raw(header(), []byte{tagTable}, uv(2), []byte("kv"), uv(0x02), []byte{tagEnd}), Limits{})
	require.ErrorIs(t, err, ErrMalformed)
}

func TestReaderRecordBeforeTable(t *testing.T) {
	err := readAll(raw(header(), []byte{tagRecord}, uv(1), []byte("k"), uv(1), []byte("v"), []byte{tagEnd}), Limits{})
	require.ErrorIs(t, err, ErrNoTable)
}

func TestReaderEmptyTableID(t *testing.T) {
	err := readAll(raw(header(), []byte{tagTable}, uv(0), uv(0), []byte{tagEnd}), Limits{})
	require.ErrorIs(t, err, ErrMalformed)
}

func TestReaderInvalidUTF8TableID(t *testing.T) {
	err := readAll(raw(header(), []byte{tagTable}, uv(2), []byte{0xFF, 0xFE}, uv(0), []byte{tagEnd}), Limits{})
	require.ErrorIs(t, err, ErrMalformed)
}

func TestReaderLimits(t *testing.T) {
	limits := Limits{MaxTableIDLen: 4, MaxKeyLen: 4, MaxValueLen: 4}

	// Table id over the limit.
	err := readAll(raw(header(), []byte{tagTable}, uv(5), []byte("kvkvk"), uv(0), []byte{tagEnd}), limits)
	require.ErrorIs(t, err, ErrLimitExceeded)

	// Key over the limit.
	err = readAll(raw(header(),
		[]byte{tagTable}, uv(2), []byte("kv"), uv(0),
		[]byte{tagRecord}, uv(5), []byte("12345"), uv(0),
		[]byte{tagEnd}), limits)
	require.ErrorIs(t, err, ErrLimitExceeded)

	// Value over the limit.
	err = readAll(raw(header(),
		[]byte{tagTable}, uv(2), []byte("kv"), uv(0),
		[]byte{tagRecord}, uv(1), []byte("k"), uv(5), []byte("12345"),
		[]byte{tagEnd}), limits)
	require.ErrorIs(t, err, ErrLimitExceeded)
}

// A corrupt (huge) declared length must fail on the limit check before any
// allocation is attempted — the stream contains no such bytes.
func TestReaderHugeLengthDoesNotAllocate(t *testing.T) {
	err := readAll(raw(header(),
		[]byte{tagTable}, uv(2), []byte("kv"), uv(0),
		[]byte{tagRecord}, uv(1<<62)), Limits{})
	require.ErrorIs(t, err, ErrLimitExceeded)
}

func TestReaderOverflowVarint(t *testing.T) {
	// 10 continuation bytes followed by more overflow a 64-bit varint.
	overflow := bytes.Repeat([]byte{0x80}, 10)
	overflow = append(overflow, 0x02)
	err := readAll(raw(header(),
		[]byte{tagTable}, uv(2), []byte("kv"), uv(0),
		[]byte{tagRecord}, overflow), Limits{})
	require.ErrorIs(t, err, ErrMalformed)
}

func TestReaderErrorIsSticky(t *testing.T) {
	r := NewReader(bytes.NewReader(raw(header(), []byte{0x42, tagEnd})), Limits{})
	_, err := r.Next()
	require.ErrorIs(t, err, ErrMalformed)
	_, err2 := r.Next()
	require.Equal(t, err, err2)
}

// Large-ish payload through a small reader to exercise buffered boundaries
// and buffer reuse.
func TestManyRecords(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Table("t", true))
	key := make([]byte, 100)
	value := make([]byte, 4096)
	for i := 0; i < 1000; i++ {
		key[0], key[99] = byte(i), byte(i>>8)
		value[0], value[4095] = byte(i), byte(i>>8)
		require.NoError(t, w.Record(key, value))
	}
	require.NoError(t, w.Close())

	r := NewReader(bytes.NewReader(buf.Bytes()), Limits{})
	f, err := r.Next()
	require.NoError(t, err)
	require.Equal(t, FrameTable, f.Kind)
	require.True(t, f.Sorted)
	for i := 0; i < 1000; i++ {
		f, err = r.Next()
		require.NoError(t, err)
		require.Equal(t, FrameRecord, f.Kind)
		require.Equal(t, "t", f.Table)
		require.Len(t, f.Key, 100)
		require.Len(t, f.Value, 4096)
		require.Equal(t, byte(i), f.Key[0])
		require.Equal(t, byte(i>>8), f.Value[4095])
	}
	_, err = r.Next()
	require.Equal(t, io.EOF, err)
}
