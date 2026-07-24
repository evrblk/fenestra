package fenestra

import (
	"fmt"
	"io"
)

// PrintSummary reads a snapshot stream from src in one pass and writes a
// human-readable summary to dst: the header, the META frames, and one entry
// per table with its total record count instead of the records themselves.
// META frames that appear before the first TABLE are printed at the top;
// META frames inside a table section are printed under that table's line.
//
// Tables are listed in order of first declaration; a table declared more than
// once gets one entry with the counts of all its sections summed, and it is
// reported sorted only if every section declared the sorted flag. Reading
// stops with the same errors a Reader would produce (truncation, limit
// violations, ...).
func PrintSummary(dst io.Writer, src io.Reader, limits Limits) error {
	type tableSummary struct {
		id      string
		sorted  bool
		records int
		metas   [][2]string
	}
	var (
		metas   [][2]string // before the first TABLE frame
		order   []*tableSummary
		byID    = map[string]*tableSummary{}
		current *tableSummary
	)

	r := NewReader(src, limits)
	for {
		f, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		switch f.Kind {
		case FrameMeta:
			// Key/Value alias reader buffers; format them before Next reuses them.
			m := [2]string{
				fmt.Sprintf("%q", f.Key),
				fmt.Sprintf("%q", f.Value),
			}
			if current != nil {
				current.metas = append(current.metas, m)
			} else {
				metas = append(metas, m)
			}
		case FrameTable:
			t := byID[f.Table]
			if t == nil {
				t = &tableSummary{id: f.Table, sorted: true}
				byID[f.Table] = t
				order = append(order, t)
			}
			t.sorted = t.sorted && f.Sorted
			current = t
		case FrameRecord:
			current.records++
		}
	}

	var err error
	printf := func(format string, args ...any) {
		if err == nil {
			_, err = fmt.Fprintf(dst, format, args...)
		}
	}

	printf("MSNP version %d\n", Version)
	for _, m := range metas {
		printf("META  %s = %s\n", m[0], m[1])
	}
	for _, t := range order {
		flags := "none"
		if t.sorted {
			flags = "sorted"
		}
		noun := "records"
		if t.records == 1 {
			noun = "record"
		}
		printf("TABLE %q  flags: %s\n", t.id, flags)
		for _, m := range t.metas {
			printf("      META  %s = %s\n", m[0], m[1])
		}
		printf("      %d %s\n", t.records, noun)
	}
	printf("END\n")
	return err
}
