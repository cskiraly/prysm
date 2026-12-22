package segmentintegrationtest

// SEGMENT_HEAP_PROFILE=<prefix> writes a heap profile after each message's report, to
// <prefix>.m<msg>.heap, after a forced collection so it shows what is live at that instant, and
// logs the heap's size. A diagnostic for the harness's memory per run; off by default. The forced
// collection changes when the collector runs, not what the simulation does.
//
// With it set, a watcher outside the synctest bubble (real time, every 200 ms) also writes
// <prefix>.peak.heap whenever the live heap after a collection reaches a new maximum by 5 %, so the
// last one is the run's largest live heap; it never forces a collection.

import (
	"fmt"
	"os"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"testing"
	"time"
)

func init() {
	prefix := os.Getenv("SEGMENT_HEAP_PROFILE")
	if prefix == "" {
		return
	}
	go func() {
		s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
		var best uint64
		for range time.Tick(200 * time.Millisecond) {
			metrics.Read(s)
			live := s[0].Value.Uint64()
			if live < best+best/20 {
				continue
			}
			best = live
			f, err := os.Create(prefix + ".peak.heap.tmp")
			if err != nil {
				continue
			}
			werr := pprof.WriteHeapProfile(f)
			if cerr := f.Close(); werr == nil && cerr == nil && os.Rename(prefix+".peak.heap.tmp", prefix+".peak.heap") == nil {
				fmt.Fprintf(os.Stderr, "heap peak profile: live %d MiB\n", live>>20)
			}
		}
	}()
}

func heapProfile(t *testing.T, msg int) {
	prefix := os.Getenv("SEGMENT_HEAP_PROFILE")
	if prefix == "" {
		return
	}
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	path := fmt.Sprintf("%s.m%d.heap", prefix, msg)
	f, err := os.Create(path)
	if err != nil {
		t.Logf("heap profile: %v", err)
		return
	}
	defer func() { _ = f.Close() }()
	if err := pprof.WriteHeapProfile(f); err != nil {
		t.Logf("heap profile: %v", err)
		return
	}
	t.Logf("heap profile %s: live %d MiB, heap sys %d MiB, stacks %d MiB, sys %d MiB, goroutines %d", path, ms.HeapAlloc>>20, ms.HeapSys>>20, ms.StackSys>>20, ms.Sys>>20, runtime.NumGoroutine())
}
