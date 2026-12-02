package queue

import (
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"
)

// sqlClaims implements Store's SQL persistence plus the Claimer interface on
// top of database/sql. It is shared by SQLiteStore and PostgresStore, which
// differ only in placeholder syntax and row locking.
type sqlClaims struct {
	db *sql.DB
	pg bool
}

const jobCols = `id, type, data, status, err, enqueued_at, started_at, finished_at, attempts, run_at, priority, owner, lease_until, idem_key`

// ph returns the placeholder for the n-th (1-based) argument.
func (s sqlClaims) ph(n int) string {
	if s.pg {
		return "$" + strconv.Itoa(n)
	}
	return "?"
}

func (s sqlClaims) phs(from, count int) string {
	out := make([]string, count)
	for i := range out {
		out[i] = s.ph(from + i)
	}
	return strings.Join(out, ", ")
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s sqlClaims) save(j Job) error {
	_, err := s.db.Exec(`INSERT INTO jobs (`+jobCols+`) VALUES (`+s.phs(1, 14)+`)
		ON CONFLICT(id) DO UPDATE SET
			status=excluded.status, err=excluded.err, started_at=excluded.started_at,
			finished_at=excluded.finished_at, attempts=excluded.attempts, run_at=excluded.run_at,
			priority=excluded.priority, owner=excluded.owner, lease_until=excluded.lease_until`,
		j.ID, j.Type, j.Data, string(j.Status), errText(j.Err), toNanos(j.EnqueuedAt),
		toNanos(j.StartedAt), toNanos(j.FinishedAt), j.Attempts, toNanos(j.RunAt), int(j.Priority),
		j.Owner, toNanos(j.LeaseUntil), j.Key)
	return err
}

type rowScanner interface{ Scan(dest ...any) error }

func scanJob(r rowScanner) (Job, error) {
	var (
		j                                  Job
		status, errMsg                     string
		enq, started, finished, run, lease int64
		prio                               int
	)
	if err := r.Scan(&j.ID, &j.Type, &j.Data, &status, &errMsg, &enq, &started, &finished,
		&j.Attempts, &run, &prio, &j.Owner, &lease, &j.Key); err != nil {
		return Job{}, err
	}
	j.Priority = Priority(prio)
	j.Status = Status(status)
	if errMsg != "" {
		j.Err = errors.New(errMsg)
	}
	j.EnqueuedAt, j.StartedAt, j.FinishedAt = fromNanos(enq), fromNanos(started), fromNanos(finished)
	j.RunAt, j.LeaseUntil = fromNanos(run), fromNanos(lease)
	return j, nil
}

func (s sqlClaims) load() ([]Job, error) {
	rows, err := s.db.Query(`SELECT ` + jobCols + ` FROM jobs ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// Find returns the job with the given ID straight from the database.
func (s sqlClaims) Find(id int) (Job, bool, error) {
	j, err := scanJob(s.db.QueryRow(`SELECT `+jobCols+` FROM jobs WHERE id = `+s.ph(1), id))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

// FindByKey returns the job enqueued with the given idempotency key.
func (s sqlClaims) FindByKey(key string) (Job, bool, error) {
	j, err := scanJob(s.db.QueryRow(`SELECT `+jobCols+` FROM jobs WHERE idem_key = `+s.ph(1), key))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

// Insert stores a new job under an ID assigned by the database (one more than
// the current maximum), so concurrent processes never collide. The assigned
// ID is returned. If j.Key is already used, the existing job's ID is returned
// with ErrDuplicateKey. A unique-violation race with another inserter is retried.
func (s sqlClaims) Insert(j Job) (int, error) {
	const attempts = 20
	var lastErr error
	for i := 0; i < attempts; i++ {
		var id int
		err := s.db.QueryRow(`INSERT INTO jobs (`+jobCols+`)
			SELECT COALESCE(MAX(id), 0) + 1, `+s.phs(1, 13)+` FROM jobs RETURNING id`,
			j.Type, j.Data, string(j.Status), errText(j.Err), toNanos(j.EnqueuedAt),
			toNanos(j.StartedAt), toNanos(j.FinishedAt), j.Attempts, toNanos(j.RunAt), int(j.Priority),
			j.Owner, toNanos(j.LeaseUntil), j.Key).Scan(&id)
		if err == nil {
			return id, nil
		}
		lastErr = err
		if !isUniqueViolation(err) {
			break
		}
		if j.Key != "" {
			// Either the key is taken (report the original job) or we lost an ID race.
			if prev, ok, ferr := s.FindByKey(j.Key); ferr == nil && ok {
				return prev.ID, ErrDuplicateKey
			}
		}
	}
	return 0, lastErr
}

func isUniqueViolation(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "SQLSTATE 23505") || strings.Contains(msg, "UNIQUE constraint failed")
}

// Claim atomically takes the best runnable job of one of the given types and
// leases it to owner. Runnable means pending with run_at due, or running with
// an expired lease (its worker presumably died). Highest priority wins, then
// the lowest ID. It is a single statement, so concurrent claimers (in this or
// other processes) never receive the same job: SQLite serializes writers, and
// Postgres uses FOR UPDATE SKIP LOCKED.
func (s sqlClaims) Claim(owner string, types []string, now time.Time, lease time.Duration) (Job, bool, error) {
	if len(types) == 0 {
		return Job{}, false, nil
	}
	n := toNanos(now)
	args := []any{string(StatusRunning), owner, n + int64(lease), n}
	// $1 status, $2 owner, $3 lease_until, $4 started_at
	args = append(args, string(StatusPending), n, string(StatusRunning), n) // $5..$8
	for _, t := range types {
		args = append(args, t)
	}
	lock := ""
	if s.pg {
		lock = " FOR UPDATE SKIP LOCKED"
	}
	q := `UPDATE jobs SET status=` + s.ph(1) + `, owner=` + s.ph(2) + `, lease_until=` + s.ph(3) +
		`, started_at=` + s.ph(4) + `, attempts=attempts+1, err=''
		WHERE id = (SELECT id FROM jobs
			WHERE ((status=` + s.ph(5) + ` AND run_at<=` + s.ph(6) + `)
			    OR (status=` + s.ph(7) + ` AND owner<>'' AND lease_until<` + s.ph(8) + `))
			  AND type IN (` + s.phs(9, len(types)) + `)
			ORDER BY priority DESC, id ASC LIMIT 1` + lock + `)
		RETURNING ` + jobCols
	j, err := scanJob(s.db.QueryRow(q, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

// Renew extends owner's lease on a running job. It returns false if the job is
// no longer leased to owner (the lease expired and the job was re-claimed).
func (s sqlClaims) Renew(owner string, id int, now time.Time, lease time.Duration) (bool, error) {
	res, err := s.db.Exec(`UPDATE jobs SET lease_until=`+s.ph(1)+
		` WHERE id=`+s.ph(2)+` AND owner=`+s.ph(3)+` AND status=`+s.ph(4),
		toNanos(now.Add(lease)), id, owner, string(StatusRunning))
	return affected(res, err)
}

// Finish records the outcome of a job leased to owner, releasing the lease. It
// is fenced: if the job is no longer running under owner (its lease expired
// and another worker took over) nothing is written and false is returned, so a
// slow worker cannot overwrite the new owner's result.
func (s sqlClaims) Finish(owner string, j Job) (bool, error) {
	res, err := s.db.Exec(`UPDATE jobs SET status=`+s.ph(1)+`, err=`+s.ph(2)+`, finished_at=`+s.ph(3)+
		`, run_at=`+s.ph(4)+`, owner='', lease_until=0 WHERE id=`+s.ph(5)+` AND owner=`+s.ph(6)+` AND status=`+s.ph(7),
		string(j.Status), errText(j.Err), toNanos(j.FinishedAt), toNanos(j.RunAt), j.ID, owner, string(StatusRunning))
	return affected(res, err)
}

func affected(res sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// Transition moves job id to status `to` if it is currently in one of the
// `from` statuses, returning false if it is not. Moving to pending resets the
// attempt count, error, schedule and finish time (a fresh set of retries);
// moving to cancelled stamps finished_at with now.
func (s sqlClaims) Transition(id int, from []Status, to Status, now time.Time) (bool, error) {
	args := []any{string(to)}
	set := `status=` + s.ph(1)
	switch to {
	case StatusPending:
		set += `, attempts=0, err='', run_at=0, finished_at=0, owner='', lease_until=0`
	case StatusCancelled:
		set += `, finished_at=` + s.ph(2)
		args = append(args, toNanos(now))
	}
	args = append(args, id)
	idPh := s.ph(len(args))
	ph := make([]string, len(from))
	for i, f := range from {
		args = append(args, string(f))
		ph[i] = s.ph(len(args))
	}
	res, err := s.db.Exec(`UPDATE jobs SET `+set+` WHERE id=`+idPh+` AND status IN (`+strings.Join(ph, ", ")+`)`, args...)
	return affected(res, err)
}
