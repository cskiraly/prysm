package segmentintegrationtest

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime/metrics"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// SEGMENT_MEMPROF=<dir> records where a cell's memory goes: a sampler
// outside the cell's bubble reads the Go runtime's memory classes and the process's RSS every
// SEGMENT_MEMPROF_MS of wall time (1000), appends them to <dir>/mem.tsv, and writes heap profiles
// (pprof's inuse_space is the live heap at the last finished GC, sampled at runtime.MemProfileRate):
// heap-max.pprof at each new high of the live heap (5 % above the last one written), and
// heap-<n>-<phase>.pprof at the first sample of each phase the cell names with memPhase.
//
// The sampler runs on the real clock and touches nothing in the bubble but one atomic pointer, so
// it adds no goroutine, timer or channel to the simulation; a phase is seen up to one sampling
// interval after the cell names it.

var memPhaseName atomic.Pointer[string]

// memPhase names the cell's phase for the memory sampler (a no-op cost when it is off).
func memPhase(name string) { memPhaseName.Store(&name) }

var memSamples = []string{
	"/gc/heap/live:bytes",                        // live heap marked by the last GC
	"/memory/classes/heap/objects:bytes",         // live plus garbage not yet swept
	"/gc/heap/goal:bytes",                        // where the next GC starts
	"/memory/classes/heap/unused:bytes",          // spans' free slots
	"/memory/classes/heap/free:bytes",            // free pages, not yet returned
	"/memory/classes/heap/released:bytes",        // returned to the OS
	"/memory/classes/heap/stacks:bytes",          // goroutine stacks
	"/memory/classes/metadata/other:bytes",       // runtime metadata
	"/memory/classes/total:bytes",                // everything the runtime mapped
	"/sched/goroutines:goroutines",               // goroutines
	"/gc/cycles/total:gc-cycles",                 // GC cycles so far
	"/gc/heap/allocs:bytes",                      // cumulative bytes allocated
	"/memory/classes/metadata/mspan/inuse:bytes", // span structures
}

func startMemProf(t *testing.T) {
	dir := os.Getenv("SEGMENT_MEMPROF")
	if dir == "" {
		return
	}
	every := time.Second
	if s := os.Getenv("SEGMENT_MEMPROF_MS"); s != "" {
		ms, err := strconv.Atoi(s)
		if err != nil || ms < 10 {
			t.Fatalf("bad SEGMENT_MEMPROF_MS %q (want whole milliseconds, at least 10)", s)
		}
		every = time.Duration(ms) * time.Millisecond
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("SEGMENT_MEMPROF: %v", err)
	}
	f, err := os.Create(filepath.Join(dir, "mem.tsv"))
	if err != nil {
		t.Fatalf("SEGMENT_MEMPROF: %v", err)
	}
	memPhase("start")
	write := func(line string) {
		if _, err := f.WriteString(line + "\n"); err != nil {
			t.Logf("SEGMENT_MEMPROF: %v", err)
		}
	}
	var head strings.Builder
	head.WriteString("wall_s\tphase\trss_mib\thwm_mib")
	for _, name := range memSamples {
		head.WriteString("\t" + name)
	}
	write(head.String())
	samples := make([]metrics.Sample, len(memSamples))
	for i, name := range memSamples {
		samples[i].Name = name
	}
	start := time.Now()
	var maxLive uint64
	lastPhase, nphase := "", 0
	profile := func(kind, name string) {
		p, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Logf("SEGMENT_MEMPROF: %v", err)
			return
		}
		if err := pprof.Lookup(kind).WriteTo(p, 0); err != nil {
			t.Logf("SEGMENT_MEMPROF: %v", err)
		}
		_ = p.Close()
	}
	sample := func() {
		metrics.Read(samples)
		rss, hwm := procStatusKiB("VmRSS:"), procStatusKiB("VmHWM:")
		phase := *memPhaseName.Load()
		var line strings.Builder
		line.WriteString(fmt.Sprintf("%.1f\t%s\t%d\t%d", time.Since(start).Seconds(), phase, rss>>10, hwm>>10))
		for _, s := range samples {
			switch s.Value.Kind() {
			case metrics.KindUint64:
				v := s.Value.Uint64()
				if strings.HasSuffix(s.Name, ":bytes") {
					v >>= 20 // MiB
				}
				line.WriteString("\t" + strconv.FormatUint(v, 10))
			default:
				line.WriteString("\t-")
			}
		}
		write(line.String())
		if phase != lastPhase {
			nphase++
			lastPhase = phase
			profile("heap", fmt.Sprintf("heap-%02d-%s.pprof", nphase, phase))
			// Where the goroutines wait at the same moment: a buffer the heap profile shows held by
			// a reader is explained by the goroutines still inside that read.
			profile("goroutine", fmt.Sprintf("goroutine-%02d-%s.pprof", nphase, phase))
		}
		if live := samples[0].Value.Uint64(); live > maxLive+maxLive/20 {
			maxLive = live
			profile("heap", "heap-max.pprof")
		}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				sample()
			}
		}
	}()
	t.Cleanup(func() {
		close(done)
		wg.Wait()
		memPhase("end")
		sample()
		_ = f.Close()
		t.Logf("SEGMENT_MEMPROF: samples and heap profiles in %s (high live heap %d MiB)", dir, maxLive>>20)
	})
}

// procStatusKiB reads one KiB field of /proc/self/status (0 when absent).
func procStatusKiB(field string) uint64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range bytes.Split(b, []byte("\n")) {
		if bytes.HasPrefix(line, []byte(field)) {
			fs := bytes.Fields(line[len(field):])
			if len(fs) > 0 {
				v, _ := strconv.ParseUint(string(fs[0]), 10, 64)
				return v
			}
		}
	}
	return 0
}

// memKnobs applies the memory savers' process-wide switches in the pubsub fork, all off by
// default: SEGMENT_INTERN=1, one canonical copy of each received payload's content shared by every
// node (intern.go); SEGMENT_STREAMED_READ=1, each inbound RPC parsed as it arrives instead of read
// into one buffer of its whole length first (rpcread.go). Neither changes a byte on a wire.
// SEGMENT_STREAMED_READ=check also parses every RPC the stock way and fails the cell where the two
// disagree (pubsub.SetStreamedRPCCheck): a check on real traffic that saves no memory.
// SEGMENT_CHUNKED_WRITE=1: each outbound RPC over 512 KiB written in pieces of at most 512 KiB, each
// marshalled just before it is written, and smaller ones from a buffer of their exact size
// (chunkwrite.go). The stream's bytes are the same; QUIC sends about one more part-filled packet per
// piece.
// SEGMENT_INTERN_EARLY=1 (with SEGMENT_INTERN=1 and SEGMENT_STREAMED_READ): each payload looked up by
// its length and first bytes as soon as they arrive and compared with the canonical copies found while
// the rest arrives, so that one equal to a copy never gets a buffer of its own (rpcread.go's data).
func memKnobs(t *testing.T) {
	var intern, streamed, check, chunked, early bool
	switch v := os.Getenv("SEGMENT_INTERN_EARLY"); v {
	case "":
	case "1":
		early = true
	default:
		t.Fatalf("bad SEGMENT_INTERN_EARLY %q (want 1 or unset)", v)
	}
	switch v := os.Getenv("SEGMENT_CHUNKED_WRITE"); v {
	case "":
	case "1":
		chunked = true
	default:
		t.Fatalf("bad SEGMENT_CHUNKED_WRITE %q (want 1 or unset)", v)
	}
	switch v := os.Getenv("SEGMENT_INTERN"); v {
	case "":
	case "1":
		intern = true
	default:
		t.Fatalf("bad SEGMENT_INTERN %q (want 1 or unset)", v)
	}
	switch v := os.Getenv("SEGMENT_STREAMED_READ"); v {
	case "":
	case "1":
		streamed = true
	case "check":
		streamed, check = true, true
	default:
		t.Fatalf("bad SEGMENT_STREAMED_READ %q (want 1, check or unset)", v)
	}
	if early && !(intern && streamed) {
		t.Fatalf("SEGMENT_INTERN_EARLY=1 needs SEGMENT_INTERN=1 and SEGMENT_STREAMED_READ (1 or check)")
	}
	pubsub.SetPayloadInterning(intern)
	pubsub.SetEarlyInterning(early)
	pubsub.SetStreamedRPCRead(streamed)
	pubsub.SetStreamedRPCCheck(check)
	pubsub.SetChunkedRPCWrite(chunked)
	if intern || streamed || chunked {
		t.Logf("sim-memory: payload interning %v (early %v), streamed RPC reads %v, checked against the stock parse %v, chunked RPC writes %v", intern, early, streamed, check, chunked)
	}
	t.Cleanup(func() {
		if early {
			t.Logf("      sim-memory early interning at the cell's end: %s", earlyLine())
		}
		pubsub.SetPayloadInterning(false)
		pubsub.SetEarlyInterning(false)
		pubsub.SetStreamedRPCRead(false)
		pubsub.SetStreamedRPCCheck(false)
		pubsub.SetChunkedRPCWrite(false)
	})
}

// earlyLine is early interning's counters in one line: a divergence is a payload that shared its
// length and first bytes with a canonical copy but not its content, and got its own buffer.
func earlyLine() string {
	st := pubsub.EarlyStats()
	var at strings.Builder
	for k, c := range st.DivergedAt {
		if c > 0 {
			fmt.Fprintf(&at, " <2^%d:%d", k, c)
		}
	}
	if at.Len() == 0 {
		at.WriteString(" none")
	}
	return fmt.Sprintf("looked up %d, no copy %d, more than one candidate %d, lookups cut %d; matched %d (%d MiB); diverged %d, first differing byte %d, by offset%s; compared now %d (%d MiB), at most %d (%d MiB)",
		st.Payloads, st.NoCopy, st.Multi, st.Capped, st.Matched, st.MatchedBytes>>20, st.Diverged, st.DivergedFirst, at.String(), st.Now, st.NowBytes>>20, st.Max, st.MaxBytes>>20)
}

// memCheck reports the intern table at a slot's end and fails the cell if a shared payload was
// written in place after it was shared (pubsub.InternVerify), or, under SEGMENT_STREAMED_READ=check,
// if the streamed and stock parses of an RPC disagreed. Under SEGMENT_CHUNKED_WRITE it reports the
// RPCs written in pieces and fails the cell if any large RPC was written whole instead (a field
// chunkwrite.go does not know of).
func memCheck(t *testing.T, slot int) {
	if pubsub.ChunkedRPCWrite() {
		chunked, fallback := pubsub.ChunkedRPCStats()
		t.Logf("      sim-memory chunked writes at slot %d's end: %d RPCs over 512 KiB written in pieces, %d written whole", slot, chunked, fallback)
		if fallback > 0 {
			t.Errorf("sim-memory: %d RPCs over 512 KiB were written whole: their parts did not add up", fallback)
		}
	}
	if os.Getenv("SEGMENT_STREAMED_READ") == "check" {
		checked, differ := pubsub.StreamedRPCCheck()
		t.Logf("      sim-memory streamed reads at slot %d's end: %d RPCs checked against the stock parse, %d differ", slot, checked, differ)
		if checked == 0 || differ > 0 {
			t.Errorf("sim-memory: streamed reads checked %d RPCs, %d differ from the stock parse", checked, differ)
		}
	}
	if !pubsub.PayloadInterning() {
		return
	}
	if pubsub.EarlyInterning() {
		t.Logf("      sim-memory early interning at slot %d's end: %s", slot, earlyLine())
	}
	st := pubsub.InternStats()
	checked, changed := pubsub.InternVerify()
	t.Logf("      sim-memory interning at slot %d's end: hits %d (%d MiB), canonical copies made %d (%d MiB), live %d (%d MiB), collisions %d; verified %d live copies, %d changed",
		slot, st.Hits, st.HitBytes>>20, st.Misses, st.MissBytes>>20, st.Live, st.LiveBytes>>20, st.Collisions, checked, changed)
	if changed > 0 {
		t.Errorf("sim-memory: %d shared payloads were written in place after they were shared", changed)
	}
}

// TestMemProfSampler: the sampler writes a header and samples of as many columns, and a heap profile
// at the first phase.
func TestMemProfSampler(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("SEGMENT_MEMPROF", dir)
	t.Setenv("SEGMENT_MEMPROF_MS", "10")
	t.Run("sampler", func(t *testing.T) {
		startMemProf(t)
		memPhase("work")
		time.Sleep(100 * time.Millisecond)
	})
	b, err := os.ReadFile(filepath.Join(dir, "mem.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	cols := len(memSamples) + 4
	if len(lines) < 3 || len(strings.Split(lines[0], "\t")) != cols {
		t.Fatalf("%d lines, header %q", len(lines), lines[0])
	}
	for _, l := range lines[1:] {
		if len(strings.Split(l, "\t")) != cols {
			t.Fatalf("sample %q: want %d columns", l, cols)
		}
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "heap-01-*.pprof")); len(m) != 1 {
		t.Fatalf("first phase's heap profiles: %v", m)
	}
}
