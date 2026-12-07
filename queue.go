package main

import (
	"context"
	"log"
	"time"
)

const (
	// defaultWorkerCount is the fixed number of provisioning workers. It
	// bounds concurrent brev/GitHub calls without spawning a goroutine per
	// webhook.
	defaultWorkerCount = 4

	// queuePollInterval is how often an idle worker checks the durable queue
	// for work that arrived while it was busy or that predates this process.
	queuePollInterval = 5 * time.Second
)

// pending is one durable queued provisioning request. It carries everything a
// worker needs to reconstruct the job event after a restart, so a queued job is
// not lost when the process is rescheduled.
type pending struct {
	jobID  int64
	repo   string
	labels []string
}

// worker drains the queue and then polls for new work. Claiming is atomic, so
// two workers never provision the same job even when they wake together.
func (s *server) worker(ctx context.Context) {
	ticker := time.NewTicker(queuePollInterval)
	defer ticker.Stop()
	for {
		s.drainQueue(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// drainQueue claims and provisions pending jobs until none are left or ctx is
// done. Provisioning is synchronous within the worker, which is what caps
// concurrency at the worker count.
func (s *server) drainQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		p, ok, err := s.store.claimNext(ctx)
		if err != nil {
			log.Printf("queue: claim: %v", err)
			return
		}
		if !ok {
			return
		}
		s.provision(ctx, p)
		// A database error before beginProvision leaves the payload intact.
		// Release it for a later poll, rather than spinning or losing the job.
		res, err := s.store.db.ExecContext(ctx, `UPDATE pending SET claimed=0 WHERE job_id=? AND claimed=1`, p.jobID)
		if err != nil {
			return
		}
		if n, _ := res.RowsAffected(); n != 0 {
			return
		}
	}
}
