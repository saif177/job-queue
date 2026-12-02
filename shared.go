package queue

import (
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"sync/atomic"
	"time"
)

// Claimer is implemented by stores that several worker processes can share.
// Instead of each process keeping its own in-memory working set, jobs are
// claimed from the store under a time-limited lease, so every job is handed to
// one worker at a time. SQLiteStore (processes on one machine sharing a file)
// and PostgresStore (processes anywhere) implement it.
type Claimer interface {
	Store
	// Insert stores a new job, assigns it a unique ID and returns it.
	Insert(Job) (int, error)
	// FindByKey returns the job enqueued with an idempotency key.
	FindByKey(key string) (Job, bool, error)
	// Claim atomically leases the best runnable job whose type is in types
	// (pending and due, or running with an expired lease).
	Claim(owner string, types []string, now time.Time, lease time.Duration) (Job, bool, error)
	// Renew extends owner's lease on a running job; false if it no longer holds it.
	Renew(owner string, id int, now time.Time, lease time.Duration) (bool, error)
	// Finish records an outcome fenced on owner still holding the lease.
	Finish(owner string, j Job) (bool, error)
	// Find loads one job by ID.
	Find(id int) (Job, bool, error)
	// Transition changes a job's status if it is currently in one of from.
	Transition(id int, from []Status, to Status, now time.Time) (bool, error)
}

type sharedConfig struct {
	store Claimer
	owner string
	lease time.Duration
}

var ownerSeq atomic.Uint64

// DefaultOwnerID returns an identifier unique to this process, of the form
// "host-pid-n".
func DefaultOwnerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	return fmt.Sprintf("%s-%d-%d", host, os.Getpid(), ownerSeq.Add(1))
}

// WithSharedStore makes the queue one of several processes working off the
// same store (open it with Open and a Claimer store such as a shared SQLite
// file or Postgres). The store is the source of truth: typed jobs are
// inserted with database-assigned IDs, Dequeue claims jobs under a lease of
// the given length, and Get/List/Cancel/Retry go to the store, so every
// process sees the same jobs. owner identifies this process ("" generates
// one); lease bounds how long a crashed worker can hold a job. A running job's
// lease is renewed automatically while it executes (via Execute), and a job
// whose lease expires is run again by another process, so delivery is
// at-least-once.
//
// Limitations: rate and concurrency limits apply per process, not globally;
// bare-func jobs still run only in the process that enqueued them; cron
// schedules should be registered in a single process or jobs will be created
// once per process; Discard is unsupported; Prometheus gauges read the store.
func WithSharedStore(owner string, lease time.Duration) Option {
	return func(q *Queue) {
		if owner == "" {
			owner = DefaultOwnerID()
		}
		if lease <= 0 {
			lease = 30 * time.Second
		}
		q.shared = &sharedConfig{owner: owner, lease: lease}
	}
}

// Owner returns this process's worker ID in shared mode, or "" otherwise.
func (q *Queue) Owner() string {
	if q.shared == nil {
		return ""
	}
	return q.shared.owner
}

// sharedInsert persists a new job and returns its database-assigned ID.
// Callers hold q.mu.
func (q *Queue) sharedInsert(typ string, data []byte, p Priority, runAt time.Time, key string) (int, bool, error) {
	if key != "" {
		prev, ok, err := q.shared.store.FindByKey(key)
		if err != nil {
			return 0, false, fmt.Errorf("lookup key: %w", err)
		}
		if ok {
			return q.dupResult(prev, typ, data)
		}
	}
	id, err := q.shared.store.Insert(Job{Type: typ, Data: data, Priority: p, Status: StatusPending, EnqueuedAt: q.now(), RunAt: runAt, Key: key})
	if errors.Is(err, ErrDuplicateKey) { // lost a race with another process
		prev, ok, ferr := q.shared.store.FindByKey(key)
		if ferr != nil || !ok {
			return 0, false, fmt.Errorf("lookup key: %v", ferr)
		}
		return q.dupResult(prev, typ, data)
	}
	if err != nil {
		return 0, false, fmt.Errorf("persist job: %w", err)
	}
	return id, false, nil
}

// sharedClaim leases the next runnable job from the store. Only types with a
// registered handler that pass the local concurrency and rate limits are
// considered. Callers hold q.mu.
func (q *Queue) sharedClaim(now time.Time) (Job, bool) {
	var types []string
	for typ := range q.handlers {
		if q.concurrencyOK(typ) && q.rateOK(typ, now) {
			types = append(types, typ)
		}
	}
	sort.Strings(types)
	job, ok, err := q.shared.store.Claim(q.shared.owner, types, now, q.shared.lease)
	if err != nil {
		log.Printf("queue: claim: %v", err)
		return Job{}, false
	}
	if !ok {
		return Job{}, false
	}
	q.takeToken(job.Type)
	q.startRunning(job.Type)
	cp := job
	q.all[job.ID] = &cp
	job.Payload = q.payloadFor(&cp)
	return job, true
}

// sharedFinish writes a completed job's outcome, fenced on this process still
// owning its lease, and forgets the local copy. Callers hold q.mu.
func (q *Queue) sharedFinish(job *Job) {
	ok, err := q.shared.store.Finish(q.shared.owner, *job)
	switch {
	case err != nil:
		log.Printf("queue: finish job %d: %v", job.ID, err)
	case !ok:
		log.Printf("queue: job %d finished after its lease expired; result discarded", job.ID)
	}
	delete(q.all, job.ID)
}

func (q *Queue) sharedGet(id int) (Job, bool) {
	job, ok, err := q.shared.store.Find(id)
	if err != nil {
		log.Printf("queue: find job %d: %v", id, err)
		return Job{}, false
	}
	return job, ok
}

func (q *Queue) sharedList(status Status) []Job {
	all, err := q.shared.store.Load()
	if err != nil {
		log.Printf("queue: list jobs: %v", err)
		return nil
	}
	out := all[:0]
	for _, j := range all {
		if status == "" || j.Status == status {
			out = append(out, j)
		}
	}
	return out
}

func (q *Queue) sharedTransition(id int, from []Status, to Status, wanted string) error {
	ok, err := q.shared.store.Transition(id, from, to, q.now())
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	job, found, err := q.shared.store.Find(id)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("queue: job %d not found", id)
	}
	return fmt.Errorf("queue: job %d is %s, only %s jobs can be moved to %s", id, job.Status, wanted, to)
}

// keepLease renews job's lease every third of the lease period until stop is
// closed, so a long-running job isn't taken over by another process.
func (q *Queue) keepLease(job Job) (stop func()) {
	if q.shared == nil || job.Owner == "" {
		return func() {}
	}
	done := make(chan struct{})
	finished := make(chan struct{})
	every := q.shared.lease / 3
	if every <= 0 {
		every = time.Millisecond
	}
	go func() {
		defer close(finished)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				ok, err := q.shared.store.Renew(q.shared.owner, job.ID, q.now(), q.shared.lease)
				if err != nil {
					log.Printf("queue: renew lease for job %d: %v", job.ID, err)
				} else if !ok {
					log.Printf("queue: lost lease on job %d", job.ID)
					return
				}
			}
		}
	}()
	return func() { close(done); <-finished }
}
