package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-github/v69/github"
)

func addOwned(t *testing.T, st *store, id int64, repo string, runnerID int64) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.add(ctx, id, repo); err != nil {
		t.Fatal(err)
	}
	if runnerID > 0 {
		if _, err := st.db.ExecContext(ctx, `UPDATE instances SET runner_id = ? WHERE job_id = ?`, runnerID, id); err != nil {
			t.Fatal(err)
		}
	}
}

func jobEvent(action string, id, runID, runnerID int64, runnerName, repo string) *github.WorkflowJobEvent {
	job := &github.WorkflowJob{ID: github.Ptr(id), RunID: github.Ptr(runID)}
	if runnerID != 0 {
		job.RunnerID = github.Ptr(runnerID)
	}
	if runnerName != "" {
		job.RunnerName = github.Ptr(runnerName)
	}
	return &github.WorkflowJobEvent{
		Action:      github.Ptr(action),
		Repo:        &github.Repository{FullName: github.Ptr(repo)},
		WorkflowJob: job,
	}
}

// brevMarkers writes a brev stub that records its argv and succeeds unless
// BREV_TEST_FAIL is set.
func brevMarkers(t *testing.T) (brev, argsPath string) {
	t.Helper()
	dir := t.TempDir()
	argsPath = filepath.Join(dir, "args")
	t.Setenv("BREV_TEST_ARGS", argsPath)
	brev = filepath.Join(dir, "brev")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$BREV_TEST_ARGS\"\n[ -z \"$BREV_TEST_FAIL\" ] || exit 1\n"
	if err := os.WriteFile(brev, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return brev, argsPath
}

func readArgs(t *testing.T, argsPath string) string {
	t.Helper()
	b, err := os.ReadFile(argsPath)
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func ghServer(t *testing.T, fn http.HandlerFunc) *github.Client {
	t.Helper()
	ts := httptest.NewServer(fn)
	t.Cleanup(ts.Close)
	base, err := url.Parse(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	c := github.NewClient(nil)
	c.BaseURL = base
	return c
}

// ghStub serves the jobs, runners, cancel and check-run endpoints reconcile
// touches, and records the side effects.
type ghStub struct {
	runnersJSON string
	runnersErr  int
	jobJSON     string
	cancelled   bool
	checkBody   string
}

func (g *ghStub) client(t *testing.T) *github.Client {
	return ghServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/repos/acme/widgets/actions/runners"):
			if g.runnersErr != 0 {
				w.WriteHeader(g.runnersErr)
				return
			}
			fmt.Fprint(w, g.runnersJSON)
		case strings.HasPrefix(r.URL.Path, "/repos/acme/widgets/actions/jobs/"):
			fmt.Fprint(w, g.jobJSON)
		case strings.HasSuffix(r.URL.Path, "/cancel"):
			g.cancelled = true
			w.WriteHeader(http.StatusAccepted)
		case r.URL.Path == "/repos/acme/widgets/check-runs":
			b, _ := io.ReadAll(r.Body)
			g.checkBody = string(b)
			fmt.Fprint(w, `{"id":1}`)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

// A runner minted for one job can serve another. Completion of that other job
// must clean up the instance behind the runner, and the origin job must never
// be used as the key.
func TestRecordAssignmentSwapAndLateProgress(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	addOwned(t, st, 100, "acme/widgets", 55)

	s := &server{store: st}
	if err := s.recordAssignment(ctx, jobEvent("in_progress", 200, 7, 55, "brev-job-100", "acme/widgets")); err != nil {
		t.Fatal(err)
	}
	own, ok, err := st.get(ctx, 100)
	if err != nil || !ok {
		t.Fatalf("assignment: ok=%v err=%v", ok, err)
	}
	if own.runnerID != 55 || own.assignedJob != 200 || own.cleanup {
		t.Fatalf("after swap: %+v, want runner 55 assigned 200 and no cleanup", own)
	}

	// Two concurrent requests swap runners. A completes on B's runner while
	// B is still running on A's. Only B's instance is safe to delete.
	addOwned(t, st, 200, "acme/widgets", 66)
	s.brev, _ = brevMarkers(t)
	if err := s.recordAssignment(ctx, jobEvent("completed", 100, 7, 66, "brev-job-200", "acme/widgets")); err != nil {
		t.Fatal(err)
	}
	s.active.Store(int64(200), true)
	s.cleanupOnce(ctx)
	if _, ok, err := st.get(ctx, 200); !ok || err != nil {
		t.Fatalf("delete raced create: %v %v", ok, err)
	}
	s.active.Delete(int64(200))
	s.cleanupOnce(ctx)
	if _, ok, err := st.get(ctx, 200); ok || err != nil {
		t.Fatalf("actual completed runner not removed: %v %v", ok, err)
	}
	own, ok, err = st.get(ctx, 100)
	if !ok || err != nil || own.cleanup {
		t.Fatalf("swapped active instance lost: %+v %v", own, err)
	}
	// The assigned job completing, named by the origin instance, does mark it.
	if err := s.recordAssignment(ctx, jobEvent("completed", 200, 7, 55, "brev-job-100", "acme/widgets")); err != nil {
		t.Fatal(err)
	}
	own, _, _ = st.get(ctx, 100)
	if !own.cleanup {
		t.Fatal("assigned completion did not mark cleanup")
	}

	// A late in_progress must not clear a requested cleanup.
	if err := s.recordAssignment(ctx, jobEvent("in_progress", 200, 7, 55, "brev-job-100", "acme/widgets")); err != nil {
		t.Fatal(err)
	}
	own, _, _ = st.get(ctx, 100)
	if !own.cleanup {
		t.Fatal("late progress cleared cleanup")
	}
}

// A completed job that names no runner can finish a previously recorded
// assignment, but only via that assignment, never via the origin name.
func TestRecordAssignmentCompletedWithoutRunnerUsesAssigned(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	addOwned(t, st, 300, "acme/widgets", 77)
	s := &server{store: st}

	if err := s.recordAssignment(ctx, jobEvent("in_progress", 400, 8, 77, "brev-job-300", "acme/widgets")); err != nil {
		t.Fatal(err)
	}
	if err := s.recordAssignment(ctx, jobEvent("completed", 400, 8, 0, "", "acme/widgets")); err != nil {
		t.Fatal(err)
	}
	own, _, err := st.get(ctx, 300)
	if err != nil {
		t.Fatal(err)
	}
	if own.assignedJob != 400 || !own.cleanup {
		t.Fatalf("assignment: %+v, want assigned 400 and cleanup", own)
	}
}

func TestRecordAssignmentNeverAdopts(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	addOwned(t, st, 100, "acme/widgets", 55)
	s := &server{store: st}

	for _, tc := range []struct {
		name string
		ev   *github.WorkflowJobEvent
	}{
		{"foreign repo", jobEvent("in_progress", 200, 7, 55, "brev-job-100", "other/repo")},
		{"foreign name", jobEvent("in_progress", 200, 7, 55, "someone-elses-runner", "acme/widgets")},
		{"mismatched id", jobEvent("in_progress", 200, 7, 99, "brev-job-100", "acme/widgets")},
		{"untracked name", jobEvent("in_progress", 200, 7, 55, "brev-job-999", "acme/widgets")},
		{"completed with no assignment", jobEvent("completed", 12345, 7, 0, "", "acme/widgets")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.recordAssignment(ctx, tc.ev); err != nil {
				t.Fatal(err)
			}
			own, ok, err := st.get(ctx, 100)
			if err != nil || !ok {
				t.Fatalf("assignment: ok=%v err=%v", ok, err)
			}
			if own.runnerID != 55 || own.assignedJob != 0 || own.cleanup {
				t.Fatalf("foreign event changed ownership: %+v", own)
			}
		})
	}

	if _, ok, err := st.get(ctx, 999); err != nil || ok {
		t.Fatalf("adopted an untracked name: ok=%v err=%v", ok, err)
	}
}

// A still-registered busy runner is never deleted, and a timeout is not acted
// on while it might be serving the job.
func TestReconcileBusyRunnerSafe(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	addOwned(t, st, 100, "acme/widgets", 55)

	gh := (&ghStub{
		runnersJSON: `{"total_count":1,"runners":[{"id":55,"name":"brev-job-100","busy":true}]}`,
		jobJSON:     `{"id":100,"run_id":7,"status":"queued"}`,
	}).client(t)
	brev, argsPath := brevMarkers(t)
	s := &server{store: st, gh: gh, brev: brev}
	s.reconcile(ctx, "brev-job-100", 100)

	if got := readArgs(t, argsPath); got != "" {
		t.Fatalf("reconcile invoked brev: %q", got)
	}
	own, _, _ := st.get(ctx, 100)
	if own.cleanup {
		t.Fatal("busy runner was marked for cleanup")
	}
}

// Reconcile leaves an instance alone on a partial/errored inventory or an
// id/name mismatch, and marks cleanup only when the exact minted runner is
// absent from a complete name-filtered inventory.
func TestReconcileRetirementProof(t *testing.T) {
	for _, tc := range []struct {
		name      string
		runners   string
		runnerErr int
		want      bool
	}{
		{"retired", `{"total_count":0,"runners":[]}`, 0, true},
		{"still idle", `{"total_count":1,"runners":[{"id":55,"name":"brev-job-100","busy":false}]}`, 0, false},
		{"id mismatch", `{"total_count":1,"runners":[{"id":99,"name":"brev-job-100"}]}`, 0, false},
		{"malformed inventory", `{}`, 0, false},
		{"missing page", `{"total_count":1,"runners":[]}`, 0, false},
		{"partial inventory", ``, http.StatusInternalServerError, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newTestStore(t)
			ctx := context.Background()
			addOwned(t, st, 100, "acme/widgets", 55)
			if _, err := st.db.Exec(`UPDATE instances SET started=?`, time.Now().Add(-time.Hour).Unix()); err != nil {
				t.Fatal(err)
			}

			gh := (&ghStub{
				runnersJSON: tc.runners,
				runnersErr:  tc.runnerErr,
				jobJSON:     `{"id":100,"run_id":7,"status":"in_progress"}`,
			}).client(t)
			brev, argsPath := brevMarkers(t)
			s := &server{store: st, gh: gh, brev: brev}
			s.reconcile(ctx, "brev-job-100", 100)

			own, _, _ := st.get(ctx, 100)
			if own.cleanup != tc.want {
				t.Fatalf("cleanup = %v, want %v", own.cleanup, tc.want)
			}
			if got := readArgs(t, argsPath); got != "" {
				t.Fatalf("reconcile invoked brev: %q", got)
			}
			if _, tracked, _ := st.get(ctx, 100); !tracked {
				t.Fatal("reconcile dropped the row instead of marking it")
			}
		})
	}
}

// The cleanup worker deletes exactly the marked instance, keeps the row on a
// failed delete for retry, and never touches unmarked rows.
func TestCleanupOnceRetries(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	addOwned(t, st, 42, "acme/widgets", 55)
	addOwned(t, st, 43, "acme/widgets", 56)
	if _, err := st.db.Exec(`UPDATE instances SET cleanup=1 WHERE job_id=42`); err != nil {
		t.Fatal(err)
	}

	brev, argsPath := brevMarkers(t)
	s := &server{store: st, brev: brev}

	t.Setenv("BREV_TEST_FAIL", "1")
	s.cleanupOnce(ctx)
	if got := readArgs(t, argsPath); got != "delete\nbrev-job-42\n" {
		t.Fatalf("delete args = %q, want the exact marked instance", got)
	}
	if _, tracked, _ := st.get(ctx, 42); !tracked {
		t.Fatal("failed delete dropped the marked row")
	}

	t.Setenv("BREV_TEST_FAIL", "")
	s.cleanupOnce(ctx)
	if _, tracked, _ := st.get(ctx, 42); tracked {
		t.Fatal("successful delete kept the marked row")
	}
	if _, tracked, _ := st.get(ctx, 43); !tracked {
		t.Fatal("cleanup deleted an unmarked row")
	}
}

func TestCleanupExpiresAfterRestartWithoutGitHub(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "lifetime.db")
	st, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	expired := now.Add(-time.Minute)
	future := now.Add(time.Hour)
	for id, cutoff := range map[int64]time.Time{42: expired, 43: future} {
		addOwned(t, st, id, "acme/widgets", id+100)
		if err := st.beginProvision(ctx, id, time.Minute, cutoff); err != nil {
			t.Fatal(err)
		}
	}
	// No completed webhook: the expired runner may still be serving this job.
	if _, err := st.db.Exec(`UPDATE instances SET assigned_job=100 WHERE job_id=42`); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	brev, argsPath := brevMarkers(t)
	// No GitHub client or inventory call; a different configured lifetime does
	// not change either existing deadline.
	s := &server{store: reopened, brev: brev, maxLifetime: 48 * time.Hour}
	t.Setenv("BREV_TEST_FAIL", "1")
	s.cleanupOnce(ctx)
	inst, ok, err := reopened.get(ctx, 42)
	if err != nil || !ok || !inst.cleanup || inst.expiresAtMS != expired.UnixMilli() {
		t.Fatalf("expiry was not retained for retry: %+v, %t, %v", inst, ok, err)
	}
	t.Setenv("BREV_TEST_FAIL", "")
	s.cleanupOnce(ctx)
	if got := readArgs(t, argsPath); got != "delete\nbrev-job-42\n" {
		t.Fatalf("deleted wrong instance: %q", got)
	}
	if _, ok, err := reopened.get(ctx, 42); ok || err != nil {
		t.Fatalf("expired runner still tracked: %t, %v", ok, err)
	}
	if inst, ok, err := reopened.get(ctx, 43); !ok || err != nil || inst.cleanup {
		t.Fatalf("unexpired runner was scheduled: %+v, %t, %v", inst, ok, err)
	}
}
