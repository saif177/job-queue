package queue

import (
	"database/sql"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver
)

// SQLiteStore is a Store backed by a SQLite database file.
type SQLiteStore struct {
	sqlClaims
}

const schema = `CREATE TABLE IF NOT EXISTS jobs (
	id          INTEGER PRIMARY KEY,
	type        TEXT NOT NULL,
	data        BLOB,
	status      TEXT NOT NULL,
	err         TEXT NOT NULL DEFAULT '',
	enqueued_at INTEGER NOT NULL,
	started_at  INTEGER NOT NULL,
	finished_at INTEGER NOT NULL,
	attempts    INTEGER NOT NULL,
	run_at      INTEGER NOT NULL,
	priority    INTEGER NOT NULL DEFAULT 0,
	owner       TEXT NOT NULL DEFAULT '',
	lease_until INTEGER NOT NULL DEFAULT 0,
	idem_key    TEXT NOT NULL DEFAULT ''
)`

// idemIndex enforces idempotency-key uniqueness; jobs without a key are exempt.
const idemIndex = `CREATE UNIQUE INDEX IF NOT EXISTS jobs_idem_key ON jobs (idem_key) WHERE idem_key <> ''`

// OpenSQLite opens (creating if needed) the SQLite database at path.
// Use ":memory:" for a throwaway database.
func OpenSQLite(path string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// A single connection serializes writes and keeps ":memory:" coherent.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	// Wait for other processes' write locks instead of failing immediately,
	// so several processes can share one database file.
	if _, err := db.Exec(`PRAGMA busy_timeout = 5000`); err != nil {
		db.Close()
		return nil, err
	}
	for _, col := range []struct{ name, ddl string }{
		{"priority", "INTEGER NOT NULL DEFAULT 0"},
		{"owner", "TEXT NOT NULL DEFAULT ''"},
		{"lease_until", "INTEGER NOT NULL DEFAULT 0"},
		{"idem_key", "TEXT NOT NULL DEFAULT ''"},
	} {
		if err := addColumnIfMissing(db, col.name, col.ddl); err != nil {
			db.Close()
			return nil, err
		}
	}
	if _, err := db.Exec(idemIndex); err != nil {
		db.Close()
		return nil, err
	}
	return &SQLiteStore{sqlClaims{db: db}}, nil
}

// addColumnIfMissing adds a column to the jobs table of databases created
// before that column existed.
func addColumnIfMissing(db *sql.DB, column, ddl string) error {
	rows, err := db.Query(`PRAGMA table_info(jobs)`)
	if err != nil {
		return err
	}
	has := false
	for rows.Next() {
		var (
			cid, notnull, pk int
			name, typ        string
			dflt             sql.NullString
		)
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == column {
			has = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if has {
		return nil
	}
	_, err = db.Exec(`ALTER TABLE jobs ADD COLUMN ` + column + ` ` + ddl)
	return err
}

// zero time is stored as 0 so it round-trips as time.Time{}.
func toNanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

func (s *SQLiteStore) Save(j Job) error { return s.save(j) }

func (s *SQLiteStore) Load() ([]Job, error) { return s.load() }

func (s *SQLiteStore) Close() error { return s.db.Close() }
