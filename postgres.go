package queue

import (
	"database/sql"

	_ "github.com/jackc/pgx/v5/stdlib" // Postgres driver (database/sql name "pgx")
)

// PostgresStore is a Store backed by a PostgreSQL database. It is a drop-in
// replacement for SQLiteStore: pass it to Open or WithStore. Unlike SQLite it
// uses a normal connection pool, so several processes can share one database
// (note: the queue itself still keeps its working set in memory per process).
type PostgresStore struct {
	sqlClaims
}

const pgSchema = `CREATE TABLE IF NOT EXISTS jobs (
	id          BIGINT PRIMARY KEY,
	type        TEXT NOT NULL,
	data        BYTEA,
	status      TEXT NOT NULL,
	err         TEXT NOT NULL DEFAULT '',
	enqueued_at BIGINT NOT NULL,
	started_at  BIGINT NOT NULL,
	finished_at BIGINT NOT NULL,
	attempts    INTEGER NOT NULL,
	run_at      BIGINT NOT NULL,
	priority    INTEGER NOT NULL DEFAULT 0,
	owner       TEXT NOT NULL DEFAULT '',
	lease_until BIGINT NOT NULL DEFAULT 0,
	idem_key    TEXT NOT NULL DEFAULT ''
)`

// OpenPostgres connects to the database identified by dsn (a URL such as
// "postgres://user:pass@host:5432/db" or a key=value string) and creates the
// jobs table if needed. Timestamps are stored as Unix nanoseconds, matching
// the SQLite store.
func OpenPostgres(dsn string) (*PostgresStore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.Exec(pgSchema); err != nil {
		db.Close()
		return nil, err
	}
	for _, ddl := range []string{
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS owner TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS lease_until BIGINT NOT NULL DEFAULT 0`,
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS idem_key TEXT NOT NULL DEFAULT ''`,
		idemIndex,
	} {
		if _, err := db.Exec(ddl); err != nil {
			db.Close()
			return nil, err
		}
	}
	return &PostgresStore{sqlClaims{db: db, pg: true}}, nil
}

func (s *PostgresStore) Save(j Job) error { return s.save(j) }

func (s *PostgresStore) Load() ([]Job, error) { return s.load() }

func (s *PostgresStore) Close() error { return s.db.Close() }
