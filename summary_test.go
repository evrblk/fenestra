package fenestra

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrintSummary(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Meta("application", []byte("example")))
	require.NoError(t, w.Table("kv", true))
	require.NoError(t, w.Record([]byte("foo"), []byte("hello")))
	require.NoError(t, w.Record([]byte("zap"), []byte("world")))
	require.NoError(t, w.Table("idx", false))
	require.NoError(t, w.Record([]byte{0x03, 0xE8}, []byte("foo")))
	require.NoError(t, w.Meta("mid-stream", nil))
	// "kv" declared again: counts sum into a single line.
	require.NoError(t, w.Table("kv", true))
	require.NoError(t, w.Record([]byte("zzz"), []byte("more")))
	require.NoError(t, w.Close())

	var out bytes.Buffer
	require.NoError(t, PrintSummary(&out, bytes.NewReader(buf.Bytes()), Limits{}))
	require.Equal(t, `MSNP version 1
META  "application" = "example"
TABLE "kv"  flags: sorted
      3 records
TABLE "idx"  flags: none
      META  "mid-stream" = ""
      1 record
END
`, out.String())
}

// META frames inside a table section are printed under that table's line;
// they never affect record counts.
func TestPrintSummaryMetaFramesInsideTables(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Table("kv", true))
	require.NoError(t, w.Meta("table:kv:checksum", []byte("abc123")))
	require.NoError(t, w.Record([]byte("foo"), []byte("hello")))
	require.NoError(t, w.Meta("table:kv:rows", []byte("2")))
	require.NoError(t, w.Record([]byte("zap"), []byte("world")))
	require.NoError(t, w.Table("idx", false))
	require.NoError(t, w.Meta("table:idx:checksum", []byte("def456")))
	require.NoError(t, w.Record([]byte("k"), []byte("v")))
	require.NoError(t, w.Close())

	var out bytes.Buffer
	require.NoError(t, PrintSummary(&out, bytes.NewReader(buf.Bytes()), Limits{}))
	require.Equal(t, `MSNP version 1
TABLE "kv"  flags: sorted
      META  "table:kv:checksum" = "abc123"
      META  "table:kv:rows" = "2"
      2 records
TABLE "idx"  flags: none
      META  "table:idx:checksum" = "def456"
      1 record
END
`, out.String())
}

func TestPrintSummaryEmptySnapshot(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Close())

	var out bytes.Buffer
	require.NoError(t, PrintSummary(&out, bytes.NewReader(buf.Bytes()), Limits{}))
	require.Equal(t, "MSNP version 1\nEND\n", out.String())
}

func TestPrintSummaryTruncated(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	require.NoError(t, w.Table("kv", false))
	require.NoError(t, w.Record([]byte("k"), []byte("v")))
	require.NoError(t, w.Close())

	var out bytes.Buffer
	err := PrintSummary(&out, bytes.NewReader(buf.Bytes()[:buf.Len()-1]), Limits{})
	require.ErrorIs(t, err, ErrTruncated)
	// Nothing is printed for a snapshot that fails to read.
	require.Empty(t, out.String())
}
