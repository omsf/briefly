package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

// store is the one piece of state that has to survive a restart: which jobs
// have instances, and which repository each belongs to. Without it the sweep
// cannot ask GitHub about an instance it finds in brev, and a restart between
// create and completed orphans a running instance it can only log.
//
// It replaces what used to be two in-memory maps, and is deliberately one row
// per in-flight job rather than a log.
type store struct {
	db *sql.DB
}

type instance struct {
	jobID   int64
	repo    string // "owner/name"
	started time.Time
	budget  time.Duration // launch-time provisioning budget
}

func openStore(path string) (*store, error) {
	// _pragma applies to every connection, so these survive the pool
	// recycling them.
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}

	// One connection: the table is tiny and low-traffic, and a single
	// connection sidesteps SQLITE_BUSY entirely.
	db.SetMaxOpenConns(1)

	if err := migrateStore(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate schema: %w", err)
	}

	return &store{db: db}, nil
}

func migrateStore(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS instances (
		job_id INTEGER PRIMARY KEY,
		repo TEXT NOT NULL,
		started INTEGER NOT NULL
	)`); err != nil {
		return err
	}
	var version int
	if err := tx.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version == 0 {
		// Preserve the old ten-minute budget for already-running instances.
		if _, err := tx.Exec(`ALTER TABLE instances ADD COLUMN timeout_seconds INTEGER NOT NULL DEFAULT 600`); err != nil {
			return err
		}
		if _, err := tx.Exec(`PRAGMA user_version = 1`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *store) Close() error { return s.db.Close() }

// add records an instance and reports whether the row was new.
//
// The insert is the dedup: a redelivered queued event loses the race and gets
// false. Doing it in the database rather than in memory means it also holds
// across a restart, which is what stops a restart mid-provision from starting
// a second instance for the same job.
func (s *store) add(ctx context.Context, jobID int64, repo string) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO instances (job_id, repo, started) VALUES (?, ?, ?)
		 ON CONFLICT(job_id) DO NOTHING`,
		jobID, repo, time.Now().Unix())
	if err != nil {
		return false, err
	}

	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// beginProvision snapshots the budget and its start time before any launch.
func (s *store) beginProvision(ctx context.Context, jobID int64, budget time.Duration) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE instances SET started = ?, timeout_seconds = ? WHERE job_id = ?`,
		time.Now().Unix(), int64(budget/time.Second), jobID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("job %d is no longer tracked", jobID)
	}
	return nil
}

func (s *store) get(ctx context.Context, jobID int64) (instance, bool, error) {
	var (
		repo                    string
		started, timeoutSeconds int64
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT repo, started, timeout_seconds FROM instances WHERE job_id = ?`, jobID,
	).Scan(&repo, &started, &timeoutSeconds)

	if errors.Is(err, sql.ErrNoRows) {
		return instance{}, false, nil
	}
	if err != nil {
		return instance{}, false, err
	}

	return instance{jobID: jobID, repo: repo, started: time.Unix(started, 0), budget: time.Duration(timeoutSeconds) * time.Second}, true, nil
}

func (s *store) list(ctx context.Context) ([]instance, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT job_id, repo, started, timeout_seconds FROM instances`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []instance
	for rows.Next() {
		var (
			inst                    instance
			started, timeoutSeconds int64
		)
		if err := rows.Scan(&inst.jobID, &inst.repo, &started, &timeoutSeconds); err != nil {
			return nil, err
		}
		inst.started = time.Unix(started, 0)
		inst.budget = time.Duration(timeoutSeconds) * time.Second
		out = append(out, inst)
	}
	return out, rows.Err()
}

func (s *store) delete(ctx context.Context, jobID int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM instances WHERE job_id = ?`, jobID)
	return err
}
