package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/go-github/v69/github"
)

// seedStale records a job and backdates its launch, leaving it old enough for
// the prune to consider (stale after twice its budget).
func seedStale(t *testing.T, st *store, id int64, age, budget time.Duration) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.add(ctx, id, "acme/widgets"); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := st.beginProvision(ctx, id, budget, time.Now().Add(defaultMaxLifetime)); err != nil {
		t.Fatalf("beginProvision: %v", err)
	}
	if _, err := st.db.Exec(`UPDATE instances SET started = ? WHERE job_id = ?`, time.Now().Add(-age).Unix(), id); err != nil {
		t.Fatalf("backdate: %v", err)
	}
}

// A failed inventory says nothing about what is running, so it must not be
// used to drop records.
func TestSweepSkipsPruneOnFailedInventory(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, 10*time.Minute)

	brev, _ := timeoutTestBrev(t, `{"workspaces":[]}`, 1)
	s := &server{brev: brev, store: st}
	s.sweep(ctx)

	if _, tracked, err := st.get(ctx, 42); err != nil || !tracked {
		t.Fatalf("sweep pruned a row from a failed inventory: tracked=%v err=%v", tracked, err)
	}
}

// A hung `brev ls` is an incomplete inventory too. The sweep has to give up on
// its deadline and leave the store alone, not block forever.
func TestSweepSkipsPruneOnInventoryTimeout(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, 10*time.Minute)

	dir := t.TempDir()
	fifo := filepath.Join(dir, "block")
	if out, err := exec.Command("mkfifo", fifo).CombinedOutput(); err != nil {
		t.Fatalf("mkfifo: %v: %s", err, out)
	}
	brev := filepath.Join(dir, "brev")
	// Opening the FIFO for read blocks until a writer appears, so the CLI hangs
	// without the test sleeping.
	script := "#!/bin/sh\nread _ < \"$BREV_TEST_FIFO\"\necho '{\"workspaces\":[]}'\n"
	if err := os.WriteFile(brev, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BREV_TEST_FIFO", fifo)

	s := &server{brev: brev, store: st}
	callCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		s.sweep(callCtx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("sweep did not return after its inventory deadline")
	}
	if _, tracked, err := st.get(ctx, 42); err != nil || !tracked {
		t.Fatalf("sweep pruned a row after a timed-out inventory: tracked=%v err=%v", tracked, err)
	}
}

// A skipped inventory is only deferred: the next, complete sweep drops the row.
func TestSweepRetriesAfterFailedInventory(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, 10*time.Minute)
	if err := st.markTerminal(ctx, 42); err != nil {
		t.Fatal(err)
	}

	fail, _ := timeoutTestBrev(t, `{"workspaces":[]}`, 1)
	s := &server{brev: fail, store: st}
	s.sweep(ctx)
	if _, tracked, _ := st.get(ctx, 42); !tracked {
		t.Fatal("first sweep pruned despite a failed inventory")
	}

	ok, _ := timeoutTestBrev(t, `{"workspaces":[]}`, 0)
	s.brev = ok
	s.sweep(ctx)
	if _, tracked, _ := st.get(ctx, 42); tracked {
		t.Fatal("second sweep did not prune the stale row")
	}
}

// The conditional delete is the guard against a re-provision that lands while
// the sweep is running: the row no longer matches the snapshot, so it stays.
func TestPruneEqualityGuard(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, 10*time.Minute)

	rows, err := st.list(ctx)
	if err != nil {
		t.Fatal(err)
	}
	observed := rows

	// beginProvision rewrites both started and budget, exactly as a retry does.
	if err := st.beginProvision(ctx, 42, 20*time.Minute, time.Now().Add(defaultMaxLifetime)); err != nil {
		t.Fatal(err)
	}

	s := &server{store: st}
	s.pruneStaleRowsAt(ctx, time.Now(), nil, observed)

	if _, tracked, err := st.get(ctx, 42); err != nil || !tracked {
		t.Fatalf("prune deleted a row that changed after the snapshot: tracked=%v err=%v", tracked, err)
	}
}

// The flip side of the guard: an unchanged stale row is removed.
func TestPruneDeletesUnchangedRow(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, 10*time.Minute)
	if err := st.markTerminal(ctx, 42); err != nil {
		t.Fatal(err)
	}

	rows, err := st.list(ctx)
	if err != nil {
		t.Fatal(err)
	}

	s := &server{store: st}
	s.pruneStaleRowsAt(ctx, time.Now(), nil, rows)

	if _, tracked, err := st.get(ctx, 42); err != nil || tracked {
		t.Fatalf("unchanged stale row was not pruned: tracked=%v err=%v", tracked, err)
	}
}

// Age comes from the pinned inventory start, not the wall clock, so a slow
// sweep cannot age a row into eligibility.
func TestPruneUsesInventoryStart(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, 10*time.Minute)
	if err := st.markTerminal(ctx, 42); err != nil {
		t.Fatal(err)
	}

	rows, err := st.list(ctx)
	if err != nil {
		t.Fatal(err)
	}
	observed := rows
	started := observed[0].started

	s := &server{store: st}
	// 19 minutes after launch is short of the 20-minute stale age even though
	// the wall clock is an hour later.
	s.pruneStaleRowsAt(ctx, started.Add(19*time.Minute), nil, observed)
	if _, tracked, _ := st.get(ctx, 42); !tracked {
		t.Fatal("prune measured age from the wall clock instead of inventory start")
	}

	// At exactly the stale age it becomes eligible.
	s.pruneStaleRowsAt(ctx, started.Add(20*time.Minute), nil, observed)
	if _, tracked, _ := st.get(ctx, 42); tracked {
		t.Fatal("row at the stale age was not pruned")
	}
}

// One hung lookup must not delay the rest of the sweep. With the inventory
// listing job 1 first, a sequential sweep would block on it; the per-job
// deadline plus concurrency lets job 2 be reconciled straight away.
func TestSweepSlowLookupDoesNotStallOthers(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	for _, id := range []int64{1, 2} {
		if _, err := st.add(ctx, id, "acme/widgets"); err != nil {
			t.Fatal(err)
		}
		if err := st.beginProvision(ctx, id, 10*time.Minute, time.Now().Add(defaultMaxLifetime)); err != nil {
			t.Fatal(err)
		}
	}

	job2Seen := make(chan struct{})
	var once sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/acme/widgets/actions/jobs/1", func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	mux.HandleFunc("/repos/acme/widgets/actions/jobs/2", func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(job2Seen) })
		fmt.Fprint(w, `{"id":2,"status":"in_progress"}`)
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	gh := github.NewClient(nil)
	base, err := url.Parse(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	gh.BaseURL = base

	brev, _ := timeoutTestBrev(t, `{"workspaces":[{"name":"brev-job-1"},{"name":"brev-job-2"}]}`, 0)
	s := &server{brev: brev, store: st, gh: gh}

	sweepCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		s.sweep(sweepCtx)
		close(done)
	}()

	select {
	case <-job2Seen:
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("job 2 was not reconciled while job 1's lookup hung")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("sweep did not return after cancellation")
	}
}

// Convenience for store-only tests. Real sweeps pin both values before inventory.
func (s *server) pruneStaleRows(ctx context.Context, live map[int64]bool) {
	rows, err := s.store.list(ctx)
	if err != nil {
		panic(err)
	}
	s.pruneStaleRowsAt(ctx, time.Now(), live, rows)
}

func TestSweepRecoversInterruptedLaunch(t *testing.T) {
	st := newTestStore(t)
	seedStale(t, st, 42, time.Hour, time.Minute)
	ctx := t.Context()
	cli, _ := timeoutTestBrev(t, `{"workspaces":[]}`, 0)
	gh := &ghStub{jobJSON: `{"id":42,"status":"queued","run_id":7}`}
	s := &server{store: st, gh: gh.client(t), brev: cli}
	s.sweep(ctx)
	if !gh.cancelled {
		t.Fatal("silently pruned unfulfilled demand")
	}
	if _, ok, err := st.get(ctx, 42); err != nil || !ok {
		t.Fatalf("lost row before confirmation: %v %v", ok, err)
	}
	gh.jobJSON = `{"id":42,"status":"completed"}`
	s.sweep(ctx)
	if _, ok, err := st.get(ctx, 42); err != nil || ok {
		t.Fatalf("confirmed row not pruned: %v %v", ok, err)
	}
}
