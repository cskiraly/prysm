package pubsub

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/libp2p/go-msgio"
)

// The read counters over the reader's own loop shape: two whole messages and a third cut short by the
// stream's end. Pulled is every byte, Whole the first two with their prefixes, Cut the third's prefix and
// the part of it that arrived.
func TestReadCounters(t *testing.T) {
	var buf bytes.Buffer
	frame := func(n int) []byte {
		b := binary.AppendUvarint(nil, uint64(n))
		return append(b, bytes.Repeat([]byte{7}, n)...)
	}
	a, b, c := frame(300), frame(5), frame(200) // prefixes of 2, 1 and 2 bytes
	buf.Write(a)
	buf.Write(b)
	buf.Write(c[:120]) // the third ends early: its prefix and 118 of its 200 bytes

	var rc readCounter
	cr := &countingReader{r: &buf, c: &rc}
	r := msgio.NewVarintReaderSize(cr, 1<<20)
	read := 0
	for {
		_, _ = r.NextMsgLen()
		msg, err := r.ReadMsg()
		if err != nil {
			cr.cutShort()
			if err != io.ErrUnexpectedEOF {
				t.Fatalf("the cut message's error: %v", err)
			}
			break
		}
		cr.whole()
		read++
		r.ReleaseMsg(msg)
	}
	if read != 2 {
		t.Fatalf("read %d whole messages, want 2", read)
	}
	s := ReadStat{Pulled: rc.pulled.Load(), Whole: rc.whole.Load(), Cut: rc.cut.Load(), Cuts: rc.cuts.Load()}
	want := ReadStat{Pulled: int64(len(a) + len(b) + 120), Whole: int64(len(a) + len(b)), Cut: 120, Cuts: 1}
	if s != want {
		t.Fatalf("counters %+v, want %+v", s, want)
	}
	// A clean end between messages cuts nothing.
	cr2 := &countingReader{r: bytes.NewReader(a), c: &rc}
	r2 := msgio.NewVarintReaderSize(cr2, 1<<20)
	if _, err := r2.ReadMsg(); err != nil {
		t.Fatal(err)
	}
	cr2.whole()
	if _, err := r2.ReadMsg(); err != io.EOF {
		t.Fatalf("after the last message: %v, want EOF", err)
	}
	cr2.cutShort()
	if got := rc.cuts.Load(); got != 1 {
		t.Fatalf("cuts %d after a clean end, want 1", got)
	}
}
