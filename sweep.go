package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

func (s *server) sweepLoop(ctx context.Context) {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweep(ctx)
		}
	}
}

// Read launch rows *before* inventory. Only this snapshot can be pruned.
func (s *server) sweep(ctx context.Context) {
	at := time.Now()
	rows, err := s.store.list(ctx)
	if err != nil {
		log.Printf("sweep: %v", err)
		return
	}
	inv, cancel := context.WithTimeout(ctx, 30*time.Second)
	names, err := s.brevInstances(inv)
	cancel()
	if err != nil {
		log.Printf("sweep: inventory incomplete: %v", err)
		return
	}
	live := make(map[int64]bool, len(names))
	for _, name := range names {
		if id, ok := jobIDFromName(name); ok {
			live[id] = true
		}
	}
	s.pruneStaleRowsAt(ctx, at, live, rows)
	// Bound the number of goroutines, not just the number of active requests.
	work := make(chan int64)
	var wg sync.WaitGroup
	for range min(4, len(live)) {
		wg.Go(func() {
			for id := range work {
				rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				s.reconcile(rctx, instanceName(id), id)
				cancel()
			}
		})
	}
loop:
	for id := range live {
		select {
		case <-ctx.Done():
			break loop
		case work <- id:
		}
	}
	close(work)
	wg.Wait()
}

func (s *server) pruneStaleRowsAt(ctx context.Context, at time.Time, live map[int64]bool, rows []instance) {
	for _, r := range rows {
		if live[r.jobID] || at.Sub(r.started) < 2*r.budget || s.launching(r.jobID) {
			continue
		}
		current, known, err := s.store.get(ctx, r.jobID)
		if err != nil || !known || current != r {
			continue
		}
		// A restart can interrupt a launch after its durable intent but before
		// any workspace exists. Don't forget still-queued demand in that gap.
		check, cancel := context.WithTimeout(ctx, 30*time.Second)
		resolved := s.missingDemandResolved(check, r)
		cancel()
		if !resolved {
			continue
		}
		_, err = s.store.db.ExecContext(ctx, `DELETE FROM instances
            WHERE job_id=? AND repo=? AND started=? AND timeout_seconds=?
              AND runner_id=? AND assigned_job=? AND cleanup=? AND expires_at_ms=?`,
			r.jobID, r.repo, r.started.Unix(), int64(r.budget/time.Second), r.runnerID, r.assignedJob, r.cleanup, r.expiresAtMS)
		if err != nil {
			log.Printf("prune job %d: %v", r.jobID, err)
		}
	}
}

func (s *server) missingDemandResolved(ctx context.Context, r instance) bool {
	done, err := s.store.isTerminal(ctx, r.jobID)
	if done || err != nil {
		return done
	}
	if r.cleanup || r.assignedJob != 0 {
		return true
	}
	owner, repo, ok := strings.Cut(r.repo, "/")
	if !ok {
		return false
	}
	job, _, err := s.gh.Actions.GetWorkflowJobByID(ctx, owner, repo, r.jobID)
	if err != nil {
		log.Printf("sweep missing job %d: %v", r.jobID, err)
		return false
	}
	if job.GetID() != r.jobID {
		return false
	}
	switch job.GetStatus() {
	case "completed", "in_progress":
		return true
	case "queued":
		s.failJob(ctx, owner, repo, job, fmt.Errorf("no usable runner found after the provisioning budget"))
	}
	return false // wait for confirmed status, including when GitHub rejected cancellation
}
