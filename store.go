package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

// SQLite is the source of truth for pending demand, launches, and cleanup.
type store struct {
	db *sql.DB
}

type instance struct {
	runnerID, assignedJob int64
	cleanup               bool
	jobID                 int64
	repo                  string // "owner/name"
	started               time.Time
	expiresAtMS           int64
	budget                time.Duration // launch-time provisioning budget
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

	if err := initStore(db); err != nil {
		db.Close()
		return nil, err
	}

	return &store{db: db}, nil
}

func initStore(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// An obsolete local database must not be silently reused or erased.
	var legacy bool
	if err := tx.QueryRow(`SELECT EXISTS(
     SELECT 1 FROM pragma_table_info('instances')
 ) AND NOT EXISTS(
     SELECT 1 FROM pragma_table_info('instances') WHERE name='expires_at_ms'
 )`).Scan(&legacy); err != nil {
		return err
	}
	if legacy {
		return errors.New("outdated database schema; move it aside before starting")
	}
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS instances (
     job_id INTEGER PRIMARY KEY, repo TEXT NOT NULL,
     started INTEGER NOT NULL, timeout_seconds INTEGER NOT NULL DEFAULT 600,
     expires_at_ms INTEGER NOT NULL,
     runner_id INTEGER NOT NULL DEFAULT 0,
     assigned_job INTEGER NOT NULL DEFAULT 0,
     cleanup INTEGER NOT NULL DEFAULT 0
 );
 CREATE INDEX IF NOT EXISTS instances_cleanup ON instances(job_id) WHERE cleanup=1;
 CREATE TABLE IF NOT EXISTS pending (
     job_id INTEGER PRIMARY KEY, repo TEXT NOT NULL, labels TEXT NOT NULL,
     created INTEGER NOT NULL, claimed INTEGER NOT NULL DEFAULT 0
 );
 CREATE INDEX IF NOT EXISTS pending_ready ON pending(claimed, created, job_id);
 CREATE TABLE IF NOT EXISTS terminal (job_id INTEGER PRIMARY KEY);
 CREATE TRIGGER IF NOT EXISTS remember_launch AFTER DELETE ON instances BEGIN
     INSERT OR IGNORE INTO terminal(job_id) VALUES (OLD.job_id);
 END;
 UPDATE pending SET claimed=0 WHERE claimed=1`); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *store) Close() error { return s.db.Close() }

// beginProvision moves a claim into the launched inventory before minting JIT.
func (s *store) beginProvision(ctx context.Context, id int64, budget time.Duration, expires time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO instances(job_id,repo,started,expires_at_ms)
        SELECT job_id,repo,0,? FROM pending WHERE job_id=? AND claimed=1`, expires.UnixMilli(), id); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE instances SET started=?,timeout_seconds=?,expires_at_ms=?
        WHERE job_id=? AND NOT EXISTS(SELECT 1 FROM terminal WHERE job_id=?)`,
		time.Now().Unix(), int64(budget/time.Second), expires.UnixMilli(), id, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return errNoDemand
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM pending WHERE job_id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

var errNoDemand = errors.New("job has no outstanding demand")

func (s *store) get(ctx context.Context, jobID int64) (instance, bool, error) {
	var (
		inst                    instance
		repo                    string
		started, timeoutSeconds int64
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT repo, started, timeout_seconds, runner_id, assigned_job, cleanup, expires_at_ms FROM instances WHERE job_id = ?`, jobID,
	).Scan(&repo, &started, &timeoutSeconds, &inst.runnerID, &inst.assignedJob, &inst.cleanup, &inst.expiresAtMS)

	if errors.Is(err, sql.ErrNoRows) {
		return instance{}, false, nil
	}
	if err != nil {
		return instance{}, false, err
	}

	inst.jobID, inst.repo, inst.started, inst.budget = jobID, repo, time.Unix(started, 0), time.Duration(timeoutSeconds)*time.Second
	return inst, true, nil
}

func (s *store) list(ctx context.Context) ([]instance, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT job_id, repo, started, timeout_seconds, runner_id, assigned_job, cleanup, expires_at_ms FROM instances`)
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
		if err := rows.Scan(&inst.jobID, &inst.repo, &started, &timeoutSeconds, &inst.runnerID, &inst.assignedJob, &inst.cleanup, &inst.expiresAtMS); err != nil {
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

// enqueue checks both forms of deduplication in the insert itself.
func (s *store) enqueue(ctx context.Context, p pending) (bool, error) {
	labels, err := json.Marshal(p.labels)
	if err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO pending(job_id, repo, labels, created)
        SELECT ?, ?, ?, ?
        WHERE NOT EXISTS (SELECT 1 FROM terminal WHERE job_id=?)
          AND NOT EXISTS (SELECT 1 FROM instances WHERE job_id=?)
        ON CONFLICT(job_id) DO NOTHING`, p.jobID, p.repo, string(labels), time.Now().Unix(), p.jobID, p.jobID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// Claim without losing the payload on a restart during the boot estimate lookup.
func (s *store) claimNext(ctx context.Context) (pending, bool, error) {
	var p pending
	var labels string
	err := s.db.QueryRowContext(ctx, `UPDATE pending SET claimed=1
        WHERE job_id=(SELECT job_id FROM pending WHERE claimed=0 ORDER BY created,job_id LIMIT 1)
        RETURNING job_id,repo,labels`).Scan(&p.jobID, &p.repo, &labels)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	if err != nil {
		return p, false, err
	}
	err = json.Unmarshal([]byte(labels), &p.labels)
	return p, err == nil, err
}

// markTerminal means the job no longer needs capacity, even if it is running
// rather than completed. Keep only its ID to suppress reordered deliveries.
func (s *store) markTerminal(ctx context.Context, id int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO terminal(job_id) VALUES (?)`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM pending WHERE job_id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *store) isTerminal(ctx context.Context, id int64) (bool, error) {
	var done bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM terminal WHERE job_id=?)`, id).Scan(&done)
	return done, err
}

func (s *store) tracked(ctx context.Context, id int64) (bool, error) {
	var known bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM instances WHERE job_id=? UNION ALL SELECT 1 FROM pending WHERE job_id=?)`, id, id).Scan(&known)
	return known, err
}

// Expiry is independent of GitHub job state and the Brev inventory sweep.
func (s *store) markExpired(ctx context.Context, now time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE instances SET cleanup=1
    WHERE cleanup=0 AND expires_at_ms<=?`, now.UnixMilli())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Release SQLite's single connection before running any Brev deletes.
func (s *store) cleanupIDs(ctx context.Context) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT job_id FROM instances WHERE cleanup=1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
