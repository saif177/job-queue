package queue

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"
)

// Status is the lifecycle state of a job.
type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	// StatusDead marks a job that exhausted its retries and was moved to the
	// dead-letter queue (only when WithDeadLetter is enabled).
	StatusDead Status = "dead"
	// StatusCancelled marks a pending job that was cancelled before it ran.
	StatusCancelled Status = "cancelled"
)

// Priority orders pending jobs: higher priorities are dequeued first.
// The zero value is PriorityNormal, so jobs enqueued without a priority
// behave as before.
type Priority int

const (
	PriorityLow    Priority = -1
	PriorityNormal Priority = 0
	PriorityHigh   Priority = 1
)

func (p Priority) String() string {
	switch p {
	case PriorityLow:
		return "low"
	case PriorityNormal:
		return "normal"
	case PriorityHigh:
		return "high"
	}
	return fmt.Sprintf("priority(%d)", int(p))
}

// Valid reports whether p is one of the defined priorities.
func (p Priority) Valid() bool { return p >= PriorityLow && p <= PriorityHigh }

// Job is a unit of work submitted to the queue.
type Job struct {
	ID         int
	Payload    func() error
	Status     Status
	Err        error // set when Status is StatusFailed
	EnqueuedAt time.Time
	StartedAt  time.Time
	FinishedAt time.Time
	Attempts   int       // number of times the job has been dequeued to run
	RunAt      time.Time // earliest time the job may be dequeued (set when awaiting a retry)
	Priority   Priority  // higher priority jobs are dequeued first; FIFO within a priority

	// Owner and LeaseUntil are set while a job is running under a shared
	// store (see WithSharedStore): the worker process that claimed it and when
	// its claim expires.
	Owner      string
	LeaseUntil time.Time

	// Type and Data identify a persistable job: Type names a registered Handler
	// and Data is its opaque argument. Jobs enqueued with a bare func have an
	// empty Type and live in memory only.
	Type string
	Data []byte

	// Key is the optional idempotency key the job was enqueued with (see
	// EnqueueJobKeyed). At most one job exists per key.
	Key string
}

var (
	// ErrDuplicateKey is returned by stores when an idempotency key is taken.
	ErrDuplicateKey = errors.New("queue: idempotency key already used")
	// ErrKeyMismatch means an idempotency key was reused for a different
	// job type or payload.
	ErrKeyMismatch = errors.New("queue: idempotency key reused with a different job")
)

// Handler runs a persistable job of a registered type.
type Handler func(data []byte) error

// Store persists job records so a Queue can recover after a restart.
type Store interface {
	// Save inserts or updates a job record.
	Save(Job) error
	// Load returns all persisted jobs.
	Load() ([]Job, error)
	Close() error
}

// Option configures a Queue.
type Option func(*Queue)

// WithRetry makes failed jobs retry up to maxRetries times (so a job runs at
// most maxRetries+1 times). The delay before retry n is base * 2^(n-1),
// capped at max (no cap if max <= 0).
func WithRetry(maxRetries int, base, max time.Duration) Option {
	return func(q *Queue) {
		q.maxRetries = maxRetries
		q.baseDelay = base
		q.maxDelay = max
	}
}

// WithDeadLetter moves jobs that exhaust their retries to the dead-letter
// queue (StatusDead) instead of leaving them as StatusFailed. Dead jobs are
// kept for inspection and can be re-run with Requeue or dropped with Discard.
func WithDeadLetter() Option {
	return func(q *Queue) { q.deadLetter = true }
}

// WithStore enables write-through persistence for typed jobs. Use Open to
// also recover previously persisted jobs.
func WithStore(s Store) Option {
	return func(q *Queue) { q.store = s }
}

// Queue is a thread-safe job queue: highest priority first, FIFO within a priority.
type Queue struct {
	mu   sync.Mutex
	jobs []int // IDs of pending jobs, in FIFO order
	all  map[int]*Job
	next int
	keys map[string]int // idempotency key -> job ID (non-shared mode)

	cronMu sync.Mutex
	crons  map[string]*cronEntry

	store    Store
	handlers map[string]Handler

	limits map[string]*bucket // per-type token buckets (see WithRateLimit)

	concLimits map[string]int // max concurrently running jobs per type (see WithConcurrencyLimit)
	running    map[string]int // currently running typed jobs per type

	middleware []Middleware // wraps job execution (see WithMiddleware)
	metrics    *Metrics     // optional collector exported at /metrics (see WithMetrics)

	shared *sharedConfig // non-nil when several processes share the store (see WithSharedStore)

	deadLetter bool
	maxRetries int
	baseDelay  time.Duration
	maxDelay   time.Duration
	now        func() time.Time // overridable clock for tests
}

func New(opts ...Option) *Queue {
	q := &Queue{all: make(map[int]*Job), handlers: make(map[string]Handler), keys: make(map[string]int), now: time.Now}
	for _, opt := range opts {
		opt(q)
	}
	return q
}

// Open creates a Queue backed by store and recovers its persisted jobs.
// Jobs that were running when the previous process stopped are put back to
// pending so they run again (at-least-once).
func Open(store Store, opts ...Option) (*Queue, error) {
	q := New(append(opts, WithStore(store))...)
	if q.shared != nil {
		c, ok := store.(Claimer)
		if !ok {
			return nil, fmt.Errorf("queue: store %T does not support shared workers (no Claimer)", store)
		}
		q.shared.store = c
		return q, nil // the store, not memory, is the source of truth
	}
	jobs, err := store.Load()
	if err != nil {
		return nil, fmt.Errorf("load jobs: %w", err)
	}
	for _, j := range jobs {
		job := j
		if job.Status == StatusRunning {
			job.Status = StatusPending
		}
		q.all[job.ID] = &job
		if job.Key != "" {
			q.keys[job.Key] = job.ID
		}
		if job.ID > q.next {
			q.next = job.ID
		}
		if job.Status == StatusPending {
			q.jobs = append(q.jobs, job.ID)
		}
	}
	sort.Ints(q.jobs)
	return q, nil
}

// Register associates a handler with a job type. Register handlers before
// workers start; jobs of an unregistered type fail when run.
func (q *Queue) Register(typ string, h Handler) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.handlers[typ] = h
}

// save writes a job through to the store, if any. Func-only jobs are skipped.
// Callers hold q.mu.
func (q *Queue) save(job *Job) error {
	if q.store == nil || job.Type == "" {
		return nil
	}
	return q.store.Save(*job)
}

func (q *Queue) mustSave(job *Job) {
	if err := q.save(job); err != nil {
		log.Printf("queue: persist job %d: %v", job.ID, err)
	}
}

// Close closes the underlying store, if any.
func (q *Queue) Close() error {
	if q.store == nil {
		return nil
	}
	return q.store.Close()
}

// EnqueueJob adds a persistable job of a registered-by-name type and returns
// its ID. The job is written to the store before it becomes visible.
func (q *Queue) EnqueueJob(typ string, data []byte) (int, error) {
	return q.EnqueueJobWithPriority(typ, data, PriorityNormal)
}

// EnqueueJobWithPriority is EnqueueJob with an explicit priority.
func (q *Queue) EnqueueJobWithPriority(typ string, data []byte, p Priority) (int, error) {
	return q.enqueueJob(typ, data, p, time.Time{})
}

// EnqueueJobAt schedules a persistable job to become eligible at runAt.
// A runAt in the past (or zero) makes the job ready immediately.
func (q *Queue) EnqueueJobAt(typ string, data []byte, p Priority, runAt time.Time) (int, error) {
	return q.enqueueJob(typ, data, p, runAt)
}

// EnqueueJobIn schedules a persistable job to become eligible after delay.
func (q *Queue) EnqueueJobIn(typ string, data []byte, p Priority, delay time.Duration) (int, error) {
	return q.enqueueJob(typ, data, p, q.now().Add(delay))
}

// EnqueueJobKeyed enqueues a persistable job at most once per idempotency
// key. If a job with the same key already exists (in any state, including
// finished) no new job is created: its ID is returned with duplicate=true, so
// retrying a submission after a timeout is safe. Reusing a key with a
// different type or data returns ErrKeyMismatch. Keys live as long as their
// job record (they are persisted with it, and enforced by a unique index in
// the shared SQL stores); an empty key behaves like EnqueueJobAt.
func (q *Queue) EnqueueJobKeyed(key, typ string, data []byte, p Priority, runAt time.Time) (id int, duplicate bool, err error) {
	return q.enqueueJobKeyed(typ, data, p, runAt, key)
}

func (q *Queue) enqueueJob(typ string, data []byte, p Priority, runAt time.Time) (int, error) {
	id, _, err := q.enqueueJobKeyed(typ, data, p, runAt, "")
	return id, err
}

// dupResult resolves an enqueue that found an existing job with the same key.
func (q *Queue) dupResult(prev Job, typ string, data []byte) (int, bool, error) {
	if prev.Type != typ || !bytes.Equal(prev.Data, data) {
		return 0, false, fmt.Errorf("%w (job %d)", ErrKeyMismatch, prev.ID)
	}
	return prev.ID, true, nil
}

func (q *Queue) enqueueJobKeyed(typ string, data []byte, p Priority, runAt time.Time, key string) (int, bool, error) {
	if typ == "" {
		return 0, false, errors.New("queue: job type must not be empty")
	}
	if !p.Valid() {
		return 0, false, fmt.Errorf("queue: invalid priority %d", int(p))
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.shared != nil {
		return q.sharedInsert(typ, data, p, runAt, key)
	}
	if key != "" {
		if id, ok := q.keys[key]; ok {
			if prev, ok := q.all[id]; ok {
				return q.dupResult(*prev, typ, data)
			}
		}
	}
	job := &Job{ID: q.next + 1, Type: typ, Data: data, Priority: p, Status: StatusPending, EnqueuedAt: q.now(), RunAt: runAt, Key: key}
	if err := q.save(job); err != nil {
		return 0, false, fmt.Errorf("persist job: %w", err)
	}
	q.next++
	if key != "" {
		q.keys[key] = job.ID
	}
	q.all[job.ID] = job
	q.jobs = append(q.jobs, job.ID)
	return job.ID, false, nil
}

// backoff returns the delay before the retry following the given failed attempt (1-based).
func (q *Queue) backoff(attempt int) time.Duration {
	d := q.baseDelay
	for i := 1; i < attempt; i++ {
		d *= 2
		if q.maxDelay > 0 && d >= q.maxDelay {
			return q.maxDelay
		}
	}
	if q.maxDelay > 0 && d > q.maxDelay {
		return q.maxDelay
	}
	return d
}

// Enqueue adds a job to the queue and returns its assigned ID.
func (q *Queue) Enqueue(payload func() error) int {
	id, _ := q.EnqueueWithPriority(payload, PriorityNormal)
	return id
}

// EnqueueWithPriority adds a job with an explicit priority. It returns an
// error if p is not a defined priority.
func (q *Queue) EnqueueWithPriority(payload func() error, p Priority) (int, error) {
	if !p.Valid() {
		return 0, fmt.Errorf("queue: invalid priority %d", int(p))
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	q.allocFuncID()
	job := &Job{ID: q.next, Payload: payload, Priority: p, Status: StatusPending, EnqueuedAt: q.now()}
	q.all[job.ID] = job
	q.jobs = append(q.jobs, job.ID)
	return job.ID, nil
}

// EnqueueAt schedules a func job to become eligible at runAt. A runAt in the
// past (or zero) makes it ready immediately.
func (q *Queue) EnqueueAt(payload func() error, p Priority, runAt time.Time) (int, error) {
	if !p.Valid() {
		return 0, fmt.Errorf("queue: invalid priority %d", int(p))
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	q.allocFuncID()
	job := &Job{ID: q.next, Payload: payload, Priority: p, Status: StatusPending, EnqueuedAt: q.now(), RunAt: runAt}
	q.all[job.ID] = job
	q.jobs = append(q.jobs, job.ID)
	return job.ID, nil
}

// EnqueueIn schedules a func job to become eligible after delay.
func (q *Queue) EnqueueIn(payload func() error, p Priority, delay time.Duration) (int, error) {
	return q.EnqueueAt(payload, p, q.now().Add(delay))
}

// Dequeue removes and returns the next ready job, marking it running.
// The highest-priority ready job wins; ties go to the job queued earliest.
// Jobs waiting out a retry backoff are skipped until their RunAt passes.
// It returns ok=false if no job is ready. The returned Job is a snapshot.
func (q *Queue) Dequeue() (Job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := q.now()
	best := -1
	for i, id := range q.jobs {
		job := q.all[id]
		if job.RunAt.After(now) {
			continue
		}
		if job.Type != "" && (!q.concurrencyOK(job.Type) || !q.rateOK(job.Type, now)) {
			continue
		}
		if best < 0 || job.Priority > q.all[q.jobs[best]].Priority {
			best = i
		}
	}
	if best < 0 && q.shared != nil {
		return q.sharedClaim(now)
	}
	if best >= 0 {
		job := q.all[q.jobs[best]]
		q.jobs = append(q.jobs[:best], q.jobs[best+1:]...)
		q.takeToken(job.Type)
		q.startRunning(job.Type)
		job.Status = StatusRunning
		job.StartedAt = now
		job.Attempts++
		q.mustSave(job)
		snap := *job
		if job.Type != "" {
			snap.Payload = q.payloadFor(job)
		}
		return snap, true
	}
	return Job{}, false
}

// payloadFor builds the runnable for a typed job. Callers hold q.mu.
func (q *Queue) payloadFor(job *Job) func() error {
	h, ok := q.handlers[job.Type]
	if !ok {
		typ := job.Type
		return func() error { return fmt.Errorf("no handler registered for job type %q", typ) }
	}
	data := job.Data
	return func() error { return h(data) }
}

// Complete records the outcome of a running job: succeeded if err is nil.
// On error the job is re-queued with exponential backoff while retries
// remain; otherwise it is marked failed. It is a no-op for unknown IDs.
func (q *Queue) Complete(id int, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.all[id]
	if !ok {
		return
	}
	now := q.now()
	if job.Status == StatusRunning {
		q.stopRunning(job.Type)
	}
	shared := q.shared != nil && job.Owner != ""
	switch {
	case err == nil:
		job.FinishedAt = now
		job.Status = StatusSucceeded
		job.Err = nil
	case job.Attempts <= q.maxRetries:
		job.Status = StatusPending
		job.Err = err // last error, visible while awaiting retry
		job.RunAt = now.Add(q.backoff(job.Attempts))
		if !shared {
			q.jobs = append(q.jobs, job.ID)
		}
	default:
		job.FinishedAt = now
		job.Status = StatusFailed
		if q.deadLetter {
			job.Status = StatusDead
		}
		job.Err = err
	}
	if shared {
		q.sharedFinish(job)
		return
	}
	q.mustSave(job)
}

// Get looks up a job by ID and returns a snapshot of its current state.
func (q *Queue) Get(id int) (Job, bool) {
	if q.shared != nil {
		return q.sharedGet(id)
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	job, ok := q.all[id]
	if !ok {
		return Job{}, false
	}
	return *job, true
}

// Len returns the number of jobs currently waiting in the queue.
func (q *Queue) Len() int {
	if q.shared != nil {
		return len(q.sharedList(StatusPending))
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.jobs)
}

// DeadLetters returns snapshots of all dead-lettered jobs, ordered by ID.
func (q *Queue) DeadLetters() []Job {
	if q.shared != nil {
		return q.sharedList(StatusDead)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []Job
	for _, job := range q.all {
		if job.Status == StatusDead {
			out = append(out, *job)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Requeue moves a dead-lettered job back to pending with its attempt count
// reset, so it gets a fresh set of retries. Jobs enqueued with a bare func
// cannot be requeued after a restart, but work normally within a process.
func (q *Queue) Requeue(id int) error {
	if q.shared != nil {
		return q.sharedTransition(id, []Status{StatusDead}, StatusPending, "dead")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	job, ok := q.all[id]
	if !ok {
		return fmt.Errorf("queue: job %d not found", id)
	}
	if job.Status != StatusDead {
		return fmt.Errorf("queue: job %d is %s, not dead", id, job.Status)
	}
	job.Status = StatusPending
	job.Attempts = 0
	job.Err = nil
	job.RunAt = time.Time{}
	job.FinishedAt = time.Time{}
	q.jobs = append(q.jobs, job.ID)
	q.mustSave(job)
	return nil
}

// Discard permanently drops a dead-lettered job from the in-memory queue.
// The persisted record is kept (marked dead) for auditing.
func (q *Queue) Discard(id int) error {
	if q.shared != nil {
		return errors.New("queue: Discard is not supported with a shared store")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	job, ok := q.all[id]
	if !ok {
		return fmt.Errorf("queue: job %d not found", id)
	}
	if job.Status != StatusDead {
		return fmt.Errorf("queue: job %d is %s, not dead", id, job.Status)
	}
	delete(q.all, id)
	if job.Key != "" {
		delete(q.keys, job.Key)
	}
	return nil
}

// List returns snapshots of all known jobs ordered by ID. If status is
// non-empty only jobs in that status are returned.
func (q *Queue) List(status Status) []Job {
	if q.shared != nil {
		return q.sharedList(status)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Job, 0, len(q.all))
	for _, job := range q.all {
		if status == "" || job.Status == status {
			out = append(out, *job)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Cancel stops a pending job from ever running and marks it cancelled.
// Running and finished jobs cannot be cancelled.
func (q *Queue) Cancel(id int) error {
	if q.shared != nil {
		return q.sharedTransition(id, []Status{StatusPending}, StatusCancelled, "pending")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	job, ok := q.all[id]
	if !ok {
		return fmt.Errorf("queue: job %d not found", id)
	}
	if job.Status != StatusPending {
		return fmt.Errorf("queue: job %d is %s, only pending jobs can be cancelled", id, job.Status)
	}
	for i, qid := range q.jobs {
		if qid == id {
			q.jobs = append(q.jobs[:i], q.jobs[i+1:]...)
			break
		}
	}
	job.Status = StatusCancelled
	job.FinishedAt = q.now()
	q.mustSave(job)
	return nil
}

// Retry puts a failed, dead or cancelled job back in the queue with a fresh
// set of retries. Other states return an error.
func (q *Queue) Retry(id int) error {
	if q.shared != nil {
		return q.sharedTransition(id, []Status{StatusFailed, StatusDead, StatusCancelled}, StatusPending, "failed, dead or cancelled")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	job, ok := q.all[id]
	if !ok {
		return fmt.Errorf("queue: job %d not found", id)
	}
	switch job.Status {
	case StatusFailed, StatusDead, StatusCancelled:
	default:
		return fmt.Errorf("queue: job %d is %s, only failed, dead or cancelled jobs can be retried", id, job.Status)
	}
	job.Status = StatusPending
	job.Attempts = 0
	job.Err = nil
	job.RunAt = time.Time{}
	job.FinishedAt = time.Time{}
	q.jobs = append(q.jobs, job.ID)
	q.mustSave(job)
	return nil
}

// allocFuncID advances q.next to a fresh ID for a bare-func job. With a shared
// store, typed jobs take their IDs from the database, so func jobs (which only
// exist in this process) count downwards into negative IDs to avoid clashes.
func (q *Queue) allocFuncID() {
	if q.shared != nil {
		q.next--
		return
	}
	q.next++
}
