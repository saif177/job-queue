package queue

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// claimerFactories returns the stores that support shared workers: SQLite
// always, Postgres when JOBQUEUE_POSTGRES_DSN is set. Each call returns a
// function opening a new connection to the same (fresh) database, simulating
// separate processes.
func claimerFactories(t *testing.T) map[string]func(t *testing.T) func() Claimer {
	f := map[string]func(t *testing.T) func() Claimer{
		"sqlite": func(t *testing.T) func() Claimer {
			path := filepath.Join(t.TempDir(), "shared.db")
			return func() Claimer {
				s, err := OpenSQLite(path)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				return s
			}
		},
	}
	if dsn := os.Getenv("JOBQUEUE_POSTGRES_DSN"); dsn != "" {
		f["postgres"] = func(t *testing.T) func() Claimer {
			s, err := OpenPostgres(dsn)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec(`TRUNCATE jobs`); err != nil {
				t.Fatal(err)
			}
			s.Close()
			return func() Claimer {
				s, err := OpenPostgres(dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				return s
			}
		}
	}
	return f
}

func newShared(t *testing.T, open func() Claimer, owner string, lease time.Duration, opts ...Option) *Queue {
	t.Helper()
	q, err := Open(open(), append(opts, WithSharedStore(owner, lease))...)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func forEachShared(t *testing.T, fn func(t *testing.T, open func() Claimer)) {
	for name, mk := range claimerFactories(t) {
		t.Run(name, func(t *testing.T) { fn(t, mk(t)) })
	}
}

func TestSharedIDsUniqueAcrossProcesses(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		a := newShared(t, open, "a", time.Minute)
		b := newShared(t, open, "b", time.Minute)
		var mu sync.Mutex
		seen := map[int]bool{}
		var wg sync.WaitGroup
		for _, q := range []*Queue{a, b} {
			for i := 0; i < 10; i++ {
				wg.Add(1)
				go func(q *Queue) {
					defer wg.Done()
					id, err := q.EnqueueJob("t", nil)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					if seen[id] {
						t.Errorf("duplicate id %d", id)
					}
					seen[id] = true
				}(q)
			}
		}
		wg.Wait()
		if len(seen) != 20 {
			t.Fatalf("got %d ids, want 20", len(seen))
		}
		if n := len(b.List("")); n != 20 {
			t.Fatalf("other process sees %d jobs, want 20", n)
		}
	})
}

// Two queues (stand-ins for two processes) with worker pools drain one store:
// every job runs exactly once.
func TestSharedWorkersRunEachJobOnce(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		const jobs = 40
		var mu sync.Mutex
		runs := map[string]int{}
		var total atomic.Int32
		h := func(data []byte) error {
			mu.Lock()
			runs[string(data)]++
			mu.Unlock()
			total.Add(1)
			time.Sleep(2 * time.Millisecond)
			return nil
		}
		qs := []*Queue{newShared(t, open, "a", time.Minute), newShared(t, open, "b", time.Minute)}
		for _, q := range qs {
			q.Register("work", h)
		}
		for i := 0; i < jobs; i++ {
			if _, err := qs[i%2].EnqueueJob("work", []byte(fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		}
		var pools []*WorkerPool
		for _, q := range qs {
			p := NewWorkerPool(q, 4, 2*time.Millisecond)
			p.Start()
			pools = append(pools, p)
		}
		deadline := time.Now().Add(10 * time.Second)
		for total.Load() < jobs && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		for _, p := range pools {
			p.Stop()
		}
		mu.Lock()
		defer mu.Unlock()
		if len(runs) != jobs {
			t.Fatalf("ran %d distinct jobs, want %d", len(runs), jobs)
		}
		for k, n := range runs {
			if n != 1 {
				t.Errorf("job %s ran %d times", k, n)
			}
		}
		if got := len(qs[0].List(StatusSucceeded)); got != jobs {
			t.Fatalf("%d succeeded, want %d", got, jobs)
		}
	})
}

func TestSharedPriorityAndSchedule(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		q := newShared(t, open, "a", time.Minute)
		q.Register("t", func([]byte) error { return nil })
		base := time.Now()
		q.now = func() time.Time { return base }
		low, _ := q.EnqueueJobWithPriority("t", nil, PriorityLow)
		later, _ := q.EnqueueJobIn("t", nil, PriorityHigh, time.Hour)
		high, _ := q.EnqueueJobWithPriority("t", nil, PriorityHigh)
		var order []int
		for {
			j, ok := q.Dequeue()
			if !ok {
				break
			}
			order = append(order, j.ID)
		}
		if len(order) != 2 || order[0] != high || order[1] != low {
			t.Fatalf("order = %v, want [%d %d]", order, high, low)
		}
		q.now = func() time.Time { return base.Add(2 * time.Hour) }
		if j, ok := q.Dequeue(); !ok || j.ID != later {
			t.Fatalf("scheduled job not claimed after its time: %+v %v", j, ok)
		}
	})
}

func TestSharedOnlyClaimsRegisteredTypes(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		a := newShared(t, open, "a", time.Minute)
		b := newShared(t, open, "b", time.Minute)
		a.Register("only-a", func([]byte) error { return nil })
		b.Register("only-b", func([]byte) error { return nil })
		idA, _ := a.EnqueueJob("only-a", nil)
		if _, ok := b.Dequeue(); ok {
			t.Fatal("b claimed a job it has no handler for")
		}
		if j, ok := a.Dequeue(); !ok || j.ID != idA || j.Owner != "a" {
			t.Fatalf("a got %+v %v", j, ok)
		}
	})
}

// A worker that dies mid-job loses its lease; another process re-runs the job
// and the dead worker's late result is ignored.
func TestSharedLeaseExpiryAndFencing(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		a := newShared(t, open, "a", time.Minute)
		b := newShared(t, open, "b", time.Minute)
		for _, q := range []*Queue{a, b} {
			q.Register("t", func([]byte) error { return nil })
		}
		now := time.Now()
		clock := &now
		a.now = func() time.Time { return *clock }
		b.now = a.now
		id, _ := a.EnqueueJob("t", nil)

		ja, ok := a.Dequeue()
		if !ok {
			t.Fatal("a should claim the job")
		}
		if _, ok := b.Dequeue(); ok {
			t.Fatal("b must not take a job under a live lease")
		}
		*clock = clock.Add(2 * time.Minute) // a's lease expires
		jb, ok := b.Dequeue()
		if !ok || jb.ID != id || jb.Attempts != 2 || jb.Owner != "b" {
			t.Fatalf("b should take over: %+v %v", jb, ok)
		}
		a.Complete(ja.ID, fmt.Errorf("stale failure")) // fenced out
		got, _ := b.Get(id)
		if got.Status != StatusRunning || got.Owner != "b" {
			t.Fatalf("stale worker overwrote state: %+v", got)
		}
		b.Complete(id, nil)
		got, _ = a.Get(id)
		if got.Status != StatusSucceeded || got.Owner != "" || !got.LeaseUntil.IsZero() {
			t.Fatalf("final state: %+v", got)
		}
	})
}

func TestSharedRetryBackoffAndDeadLetter(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		q := newShared(t, open, "a", time.Minute, WithRetry(1, time.Second, 0), WithDeadLetter())
		q.Register("t", func([]byte) error { return nil })
		now := time.Now()
		q.now = func() time.Time { return now }
		id, _ := q.EnqueueJob("t", nil)

		j, _ := q.Dequeue()
		q.Complete(j.ID, fmt.Errorf("boom"))
		got, _ := q.Get(id)
		if got.Status != StatusPending || got.Err == nil || !got.RunAt.After(now) {
			t.Fatalf("expected pending retry with backoff: %+v", got)
		}
		if _, ok := q.Dequeue(); ok {
			t.Fatal("job claimed during backoff")
		}
		now = now.Add(2 * time.Second)
		j, ok := q.Dequeue()
		if !ok {
			t.Fatal("job not claimed after backoff")
		}
		q.Complete(j.ID, fmt.Errorf("boom again"))
		if dl := q.DeadLetters(); len(dl) != 1 || dl[0].ID != id {
			t.Fatalf("dead letters = %+v", dl)
		}
		if err := q.Requeue(id); err != nil {
			t.Fatal(err)
		}
		got, _ = q.Get(id)
		if got.Status != StatusPending || got.Attempts != 0 {
			t.Fatalf("after requeue: %+v", got)
		}
	})
}

func TestSharedCancelRetryAcrossProcesses(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		a := newShared(t, open, "a", time.Minute)
		b := newShared(t, open, "b", time.Minute)
		a.Register("t", func([]byte) error { return nil })
		id, _ := b.EnqueueJob("t", nil)
		if err := a.Cancel(id); err != nil {
			t.Fatal(err)
		}
		if _, ok := a.Dequeue(); ok {
			t.Fatal("cancelled job was claimed")
		}
		if err := a.Cancel(id); err == nil {
			t.Fatal("cancelling a cancelled job should fail")
		}
		if err := a.Cancel(999); err == nil {
			t.Fatal("cancelling unknown job should fail")
		}
		if err := b.Retry(id); err != nil {
			t.Fatal(err)
		}
		if j, ok := a.Dequeue(); !ok || j.ID != id {
			t.Fatalf("retried job not claimable: %+v %v", j, ok)
		}
		if err := a.Discard(id); err == nil {
			t.Fatal("Discard should be unsupported in shared mode")
		}
	})
}

// A job that outlives its lease keeps it by renewal, so no other process runs it.
func TestSharedLeaseRenewedWhileRunning(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		a := newShared(t, open, "a", 150*time.Millisecond)
		b := newShared(t, open, "b", 150*time.Millisecond)
		var runs atomic.Int32
		h := func([]byte) error { runs.Add(1); time.Sleep(500 * time.Millisecond); return nil }
		a.Register("slow", h)
		b.Register("slow", h)
		id, _ := a.EnqueueJob("slow", nil)
		pa := NewWorkerPool(a, 1, 5*time.Millisecond)
		pb := NewWorkerPool(b, 1, 5*time.Millisecond)
		pa.Start()
		pb.Start()
		defer pa.Stop()
		defer pb.Stop()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if j, _ := a.Get(id); j.Status == StatusSucceeded {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if j, _ := a.Get(id); j.Status != StatusSucceeded || j.Attempts != 1 {
			t.Fatalf("job = %+v", j)
		}
		if n := runs.Load(); n != 1 {
			t.Fatalf("job ran %d times, want 1", n)
		}
	})
}

type plainStore struct{ Store }

func TestSharedRequiresClaimer(t *testing.T) {
	s, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := Open(plainStore{s}, WithSharedStore("a", time.Second)); err == nil {
		t.Fatal("expected error for a store without Claimer")
	}
}

func TestSharedKeepsLocalFuncJobs(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		q := newShared(t, open, "a", time.Minute)
		ran := false
		q.Enqueue(func() error { ran = true; return nil })
		j, ok := q.Dequeue()
		if !ok || j.Payload == nil {
			t.Fatalf("func job not dequeued: %+v %v", j, ok)
		}
		if err := q.Execute(j); err != nil || !ran {
			t.Fatalf("ran=%v err=%v", ran, err)
		}
		q.Complete(j.ID, nil)
	})
}

func TestSharedFuncJobIDsDoNotClash(t *testing.T) {
	forEachShared(t, func(t *testing.T, open func() Claimer) {
		q := newShared(t, open, "a", time.Minute)
		q.Register("t", func([]byte) error { return nil })
		fid := q.Enqueue(func() error { return nil })
		tid, _ := q.EnqueueJob("t", nil)
		if fid == tid || fid >= 0 {
			t.Fatalf("func id %d, typed id %d", fid, tid)
		}
	})
}
