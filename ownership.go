package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/go-github/v69/github"
)

// A JIT runner serves at most one job, not necessarily the job in its name.
// Bind and test identity in the same SQL statement: reordered deliveries can
// neither rebind a runner nor undo an already observed completion.
func (s *server) recordAssignment(ctx context.Context, ev *github.WorkflowJobEvent) error {
	job, repo := ev.GetWorkflowJob(), ev.GetRepo().GetFullName()
	id := job.GetID()
	complete := ev.GetAction() == "completed"
	if id <= 0 || (!complete && ev.GetAction() != "in_progress") {
		return nil
	}
	if job.GetRunnerName() == "" {
		if !complete {
			return nil
		}
		_, err := s.store.db.ExecContext(ctx, `UPDATE instances SET cleanup=1 WHERE repo=? AND assigned_job=?
            AND (?=0 OR runner_id=0 OR runner_id=?)`, repo, id, job.GetRunnerID(), job.GetRunnerID())
		return err
	}
	origin, ok := jobIDFromName(job.GetRunnerName())
	if !ok {
		return nil
	}
	rid := job.GetRunnerID()
	_, err := s.store.db.ExecContext(ctx, `UPDATE instances SET assigned_job=?, runner_id=CASE WHEN runner_id=0 THEN ? ELSE runner_id END, cleanup=MAX(cleanup,?)
        WHERE repo=? AND job_id=? AND (assigned_job=0 OR assigned_job=?)
          AND (runner_id=0 OR ?=0 OR runner_id=?)`, id, rid, complete, repo, origin, id, rid, rid)
	return err
}

// A single cleanup loop owns all Brev deletes. An unsuccessful delete keeps
// its durable flag for retry; one bad workspace doesn't hide later rows.
func (s *server) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		s.cleanupOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *server) cleanupOnce(ctx context.Context) {
	if expired, err := s.store.markExpired(ctx, time.Now()); err != nil {
		log.Printf("cleanup: record expiration: %v", err)
	} else if expired != 0 {
		log.Printf("cleanup: %d instance(s) reached their maximum lifetime", expired)
	}
	ids, err := s.store.cleanupIDs(ctx)
	if err != nil {
		log.Printf("cleanup: %v", err)
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if !s.launching(id) {
			s.deleteInstance(ctx, id)
		}
	}
}

// Reconciliation schedules deletion only on positive evidence: an actual
// assignment completed, or a known one-shot registration has been retired.
func (s *server) reconcile(ctx context.Context, name string, id int64) {
	inst, known, err := s.store.get(ctx, id)
	if err != nil {
		log.Printf("sweep %s: %v", name, err)
		return
	}
	if !known {
		log.Printf("sweep: untracked %s; leaving it alone", name)
		return
	}
	if inst.cleanup || s.launching(id) || name != instanceName(id) {
		return
	}
	owner, repo, ok := strings.Cut(inst.repo, "/")
	if !ok {
		return
	}
	busy := false
	if inst.runnerID != 0 {
		runners, resp, err := s.gh.Actions.ListRunners(ctx, owner, repo, &github.ListRunnersOptions{Name: &name, ListOptions: github.ListOptions{PerPage: 100}})
		if err != nil {
			log.Printf("sweep %s: runner inventory: %v", name, err)
			return
		}
		// A partial, malformed, or unauthorized inventory cannot prove retirement.
		if resp.NextPage != 0 || runners.Runners == nil || runners.TotalCount != len(runners.Runners) {
			log.Printf("sweep %s: incomplete runner inventory", name)
			return
		}
		switch len(runners.Runners) {
		case 0:
			// A newly minted registration may not be visible yet. Don't infer
			// retirement or abandon still-queued demand from that first miss.
			if time.Since(inst.started) < inst.budget || !s.missingDemandResolved(ctx, inst) {
				return
			}
			_, err = s.store.db.ExecContext(ctx, `UPDATE instances SET cleanup=1 WHERE job_id=? AND runner_id=?`, id, inst.runnerID)
			if err != nil {
				log.Printf("sweep %s: %v", name, err)
			}
			return
		case 1:
			r := runners.Runners[0]
			if r.GetID() != inst.runnerID || r.GetName() != name || r.Busy == nil {
				return
			}
			busy = r.GetBusy()
		default:
			return
		}
	}
	actual := inst.assignedJob
	if actual == 0 {
		actual = id
	}
	job, _, err := s.gh.Actions.GetWorkflowJobByID(ctx, owner, repo, actual)
	if err != nil {
		log.Printf("sweep job %d: %v", actual, err)
		return
	}
	if job.GetID() != actual {
		return
	}
	switch job.GetStatus() {
	case "completed", "in_progress":
		ev := &github.WorkflowJobEvent{WorkflowJob: job, Repo: &github.Repository{FullName: &inst.repo}, Action: job.Status}
		if err := s.recordAssignment(ctx, ev); err != nil {
			log.Printf("sweep job %d: %v", actual, err)
		}
	case "queued":
		if actual != id || busy || inst.runnerID == 0 || time.Since(inst.started) < inst.budget {
			return
		}
		done, err := s.store.isTerminal(ctx, id)
		if err != nil || done {
			return
		}
		// Failure of demand is not proof that this VM can be deleted.
		s.failJob(ctx, owner, repo, job, fmt.Errorf("no runner registered within %s", inst.budget))
	}
}
