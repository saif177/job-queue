# Delivery semantics

## What the queue guarantees: at-least-once

A job is **never lost** once `EnqueueJob*` returns (with a persistent store), but it **may run more than once**. Exactly-once execution of arbitrary side effects is not achievable by a queue alone; the queue instead gives at-least-once *delivery* plus tools to make handlers effectively-once.

A job can run again when:

| Situation | Why |
|---|---|
| Handler returns an error and retries remain (`WithRetry`) | Intentional retry with backoff. |
| Process crashes or is killed mid-job (persistent store) | Jobs that were `running` revert to `pending` on `Open`. |
| Shared store: worker dies or stalls longer than its lease | Another worker claims the job once the lease expires (`WithSharedStore`). |
| Shared store: slow worker finishes after losing its lease | The result is discarded (fenced), but the handler's side effects already happened. |
| `Timeout` middleware fires | The job is failed and retried, but the original handler goroutine keeps running in the background. |
| Operator action: `Retry` / `Requeue` | Deliberate re-run. |

A job that succeeds is never re-run by the queue itself.

## Making handlers safe: idempotency

Two separate problems, two tools:

### 1. Duplicate *submissions* — idempotency keys (built in)

Clients that time out and retry a submit can create the same job twice. Pass an idempotency key and the queue creates **at most one job per key**:

```go
id, duplicate, err := q.EnqueueJobKeyed("order-1234-confirmation", "email", data, queue.PriorityNormal, time.Time{})
```

- Same key, same type and data → returns the original job's ID with `duplicate=true`; nothing new is queued, even if the original already finished.
- Same key, different type or data → `ErrKeyMismatch` (a client bug, not a replay).
- HTTP: `idempotency_key` in the body or an `Idempotency-Key` header. A replay returns `200` with `Idempotent-Replayed: true` and the original job; a first submission returns `201`; a mismatch returns `409`.
- CLI: `jobqueue submit -key order-1234 email a@example.com`.
- With SQLite/Postgres the key is stored with the job and enforced by a unique index, so it holds across restarts and across worker processes sharing a store (concurrent submitters racing on one key create exactly one job).
- A key lives as long as its job record. `Discard` (in-memory only) releases it. There is no TTL/expiry yet.

### 2. Duplicate *executions* — handler-side idempotency (your code)

Because a job can be delivered more than once, handlers with external side effects must tolerate it. Every job has a stable `ID` (and optionally `Key`) that is the same across retries and takeovers — use it as the idempotency key towards downstream systems:

- Payment/API calls: pass the job key/ID as the provider's idempotency key.
- Database writes: `INSERT ... ON CONFLICT DO NOTHING` keyed by job ID, or record "job N done" in the same transaction as the effect.
- Emails/webhooks: record sent-state keyed by job ID before/after sending; accept that a crash between send and record can still duplicate.

## What the queue does *not* provide

- No exactly-once execution, and no transactional enqueue (enqueueing in the same DB transaction as your business write).
- Idempotency keys deduplicate submissions only; they don't make a running handler safe to run twice.
- Func jobs (`Enqueue(func)`) are in-memory and take no key.
