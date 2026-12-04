package queue

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkEnqueue measures in-memory enqueue throughput.
func BenchmarkEnqueue(b *testing.B) {
	q := New()
	fn := func() error { return nil }
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Enqueue(fn)
	}
}

// BenchmarkDequeue measures Dequeue against pending backlogs of different
// sizes. Dequeue scans the pending list, so cost grows with backlog depth.
func BenchmarkDequeue(b *testing.B) {
	for _, depth := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("backlog=%d", depth), func(b *testing.B) {
			q := New()
			fn := func() error { return nil }
			for i := 0; i < depth; i++ {
				q.Enqueue(fn)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				job, ok := q.Dequeue()
				if !ok {
					b.StopTimer()
					for j := 0; j < depth; j++ { // refill
						q.Enqueue(fn)
					}
					b.StartTimer()
					continue
				}
				q.Complete(job.ID, nil)
			}
		})
	}
}

// BenchmarkPipeline measures end-to-end throughput (enqueue → worker pool →
// complete) for no-op jobs at several pool sizes.
func BenchmarkPipeline(b *testing.B) {
	log.SetOutput(io.Discard) // the pool logs every job
	defer log.SetOutput(os.Stderr)
	for _, workers := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			q := New()
			var done atomic.Int64
			fn := func() error { done.Add(1); return nil }
			pool := NewWorkerPool(q, workers, time.Millisecond)
			pool.Start()
			defer pool.Stop()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				q.Enqueue(fn)
			}
			for done.Load() < int64(b.N) {
				time.Sleep(time.Millisecond)
			}
		})
	}
}

// BenchmarkSQLiteEnqueue measures durable enqueue (write-through to SQLite).
func BenchmarkSQLiteEnqueue(b *testing.B) {
	store, err := OpenSQLite(filepath.Join(b.TempDir(), "bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	q, err := Open(store)
	if err != nil {
		b.Fatal(err)
	}
	defer q.Close()
	q.Register("noop", func([]byte) error { return nil })
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := q.EnqueueJob("noop", []byte("x")); err != nil {
			b.Fatal(err)
		}
	}
}
