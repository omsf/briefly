package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-github/v69/github"
)

// --- store: durable queue -------------------------------------------------

// A queued job is only durable in pending until a worker claims the launch,
// at which point the instances row the rest of the system reconciles from is
// created.
func TestEnqueueClaimsAtLaunch(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	added, err := st.enqueue(ctx, pending{
		jobID:  42,
		repo:   "acme/widgets",
		labels: []string{"self-hosted", "brev"},
	})
	if err != nil || !added {
		t.Fatalf("enqueue = %v, %v; want true, nil", added, err)
	}
	if n, err := st.pendingCount(ctx); err != nil || n != 1 {
		t.Fatalf("pendingCount = %d, %v; want 1", n, err)
	}

	// No instances row before a worker claims the launch.
	if _, known, err := st.get(ctx, 42); err != nil || known {
		t.Fatalf("instances row before claim: known=%v err=%v", known, err)
	}

	// A redelivered queued event is a no-op.
	added, err = st.enqueue(ctx, pending{jobID: 42, repo: "acme/widgets", labels: []string{"brev"}})
	if err != nil || added {
		t.Fatalf("duplicate enqueue = %v, %v; want false, nil", added, err)
	}

	p, ok, err := st.claimNext(ctx)
	if err != nil || !ok {
		t.Fatalf("claimNext = %+v, %v, %v; want a claim", p, ok, err)
	}
	if p.jobID != 42 || p.repo != "acme/widgets" {
		t.Errorf("claimed %+v, want the enqueued payload", p)
	}
	if !slices.Equal(p.labels, []string{"self-hosted", "brev"}) {
		t.Errorf("labels = %v, want [self-hosted brev]", p.labels)
	}
	if n, err := st.pendingCount(ctx); err != nil || n != 0 {
		t.Fatalf("pendingCount after claim = %d, %v; want 0", n, err)
	}
	if _, known, err := st.get(ctx, 42); err != nil || known {
		t.Fatalf("claim counted as launch: known=%t err=%v", known, err)
	}
	if err := st.beginProvision(ctx, 42, time.Minute, time.Now().Add(defaultMaxLifetime)); err != nil {
		t.Fatal(err)
	}

	if _, ok, err := st.claimNext(ctx); err != nil || ok {
		t.Fatalf("second claimNext = %v, %v; want no work", ok, err)
	}
}

// The queue must survive a restart: that is the whole point of the durable
// pending row.
func TestPendingSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	ctx := context.Background()

	st, err := openStore(path)
	if err != nil {
		t.Fatalf("openStore: %v", err)
	}
	if _, err := st.enqueue(ctx, pending{jobID: 7, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := st.claimNext(ctx); err != nil || !ok {
		t.Fatalf("claim before crash: ok=%v err=%v", ok, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := openStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()

	if n, err := st2.pendingCount(ctx); err != nil || n != 1 {
		t.Fatalf("pendingCount after reopen = %d, %v; want 1", n, err)
	}
	p, ok, err := st2.claimNext(ctx)
	if err != nil || !ok || p.jobID != 7 {
		t.Fatalf("claim after reopen = %+v, %v, %v; want job 7", p, ok, err)
	}
}

// A completed job must never be enqueued again, and neither must a job whose
// instance already exists (legacy rows included).
func TestEnqueueSkipsTerminalAndLaunched(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	if err := st.markTerminal(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if added, err := st.enqueue(ctx, pending{jobID: 1, repo: "acme/widgets", labels: []string{"brev"}}); err != nil || added {
		t.Fatalf("enqueue after terminal = %v, %v; want false", added, err)
	}

	// Job 2 launches through the normal claim path.
	if _, err := st.enqueue(ctx, pending{jobID: 2, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := st.claimNext(ctx); err != nil || !ok {
		t.Fatalf("claim = %v, %v", ok, err)
	}
	if added, err := st.enqueue(ctx, pending{jobID: 2, repo: "acme/widgets", labels: []string{"brev"}}); err != nil || added {
		t.Fatalf("enqueue after launch = %v, %v; want false", added, err)
	}

	// Job 3 exists only as a legacy instances row.
	if _, err := st.add(ctx, 3, "acme/widgets"); err != nil {
		t.Fatal(err)
	}
	if added, err := st.enqueue(ctx, pending{jobID: 3, repo: "acme/widgets", labels: []string{"brev"}}); err != nil || added {
		t.Fatalf("enqueue after legacy launch = %v, %v; want false", added, err)
	}
}

// A terminal marker drops any queued entry so a worker cannot pick it up.
func TestMarkTerminalRemovesPending(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	if _, err := st.enqueue(ctx, pending{jobID: 5, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
		t.Fatal(err)
	}
	if err := st.markTerminal(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if n, err := st.pendingCount(ctx); err != nil || n != 0 {
		t.Fatalf("pendingCount = %d, %v; want 0", n, err)
	}
	if term, err := st.isTerminal(ctx, 5); err != nil || !term {
		t.Fatalf("isTerminal = %v, %v; want true", term, err)
	}
	if _, ok, err := st.claimNext(ctx); err != nil || ok {
		t.Fatalf("claimNext = %v, %v; want no work", ok, err)
	}
}

// Four workers are blocked in JIT generation. The fifth request is older than
// the default stale-row cutoff, but has not spent any of its launch budget.
func TestFifthPendingSurvivesSweep(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered := make(chan string, 5)
	release := make(chan struct{})
	st := newTestStore(t)
	gh := ghServer(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/generate-jitconfig") {
			t.Errorf("unexpected GitHub request %s", r.URL.Path)
			w.WriteHeader(500)
			return
		}
		var req github.GenerateJITConfigRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		id, ok := jobIDFromName(req.Name)
		if !ok {
			t.Errorf("bad runner name %q", req.Name)
			return
		}
		entered <- req.Name
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		fmt.Fprintf(w, `{"runner":{"name":%q,"id":%d},"encoded_jit_config":"dGVzdA=="}`, req.Name, id+100)
	})
	cli := filepath.Join(t.TempDir(), "brev")
	if err := os.WriteFile(cli, []byte(`#!/bin/sh
case "$1" in ls) echo '{"workspaces":[]}' ;; search) echo '[]' ;; create) ;; *) exit 1 ;; esac
`), 0700); err != nil {
		t.Fatal(err)
	}
	s := &server{store: st, gh: gh, brev: cli, instanceType: "gpu"}
	enqueue := func(id int64) {
		t.Helper()
		if _, err := st.enqueue(ctx, pending{jobID: id, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
			t.Fatal(err)
		}
	}
	for id := int64(1); id <= 4; id++ {
		enqueue(id)
	}
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() { s.drainQueue(ctx) })
	}
	defer func() { close(release); workers.Wait() }()
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("four workers did not start")
		}
	}
	enqueue(5)
	if _, err := st.db.Exec(`UPDATE pending SET created=? WHERE job_id=5`, time.Now().Add(-time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
	s.sweep(ctx)
	if n, err := st.pendingCount(ctx); n != 1 || err != nil {
		t.Fatalf("pending after sweep: %d %v", n, err)
	}
	// Allow each create to finish. The fifth must now reach GitHub normally.
	for range 4 {
		release <- struct{}{}
	}
	select {
	case name := <-entered:
		if name != instanceName(5) {
			t.Fatal(name)
		}
	case <-ctx.Done():
		t.Fatal("fifth request lost after sweep")
	}
}

// Many workers racing on the same queue must claim each job exactly once.
func TestClaimNextIsAtomic(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	const jobs = 24

	for id := int64(1); id <= jobs; id++ {
		if _, err := st.enqueue(ctx, pending{jobID: id, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
			t.Fatalf("enqueue %d: %v", id, err)
		}
	}

	var wg sync.WaitGroup
	claimed := make(chan int64, jobs)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				p, ok, err := st.claimNext(ctx)
				if err != nil {
					t.Errorf("claimNext: %v", err)
					return
				}
				if !ok {
					return
				}
				claimed <- p.jobID
			}
		}()
	}
	wg.Wait()
	close(claimed)

	seen := make(map[int64]int, jobs)
	for id := range claimed {
		seen[id]++
	}
	for id := int64(1); id <= jobs; id++ {
		if seen[id] != 1 {
			t.Errorf("job %d claimed %d times, want exactly once", id, seen[id])
		}
	}
}

// --- worker pool ----------------------------------------------------------

// A fixed worker turns a durable pending row into a brev create and leaves the
// instances row behind for the sweep.
func TestWorkerProvisionsPendingJob(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)

	var jitCalls int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/acme/widgets/actions/runners/generate-jitconfig" {
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		jitCalls++
		fmt.Fprint(w, `{"encoded_jit_config":"dGVzdA==","runner":{"id":101,"name":"brev-job-42"}}`)
	}))
	defer ts.Close()
	base, err := url.Parse(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	gh := github.NewClient(nil)
	gh.BaseURL = base

	brev, argsPath := timeoutTestBrev(t, `[{"type":"g5.xlarge","boot_time_seconds":60}]`, 0)
	s := &server{gh: gh, store: st, brev: brev, instanceType: "g5.xlarge", label: "brev"}

	if _, err := st.enqueue(ctx, pending{
		jobID:  42,
		repo:   "acme/widgets",
		labels: []string{"self-hosted", "brev"},
	}); err != nil {
		t.Fatal(err)
	}
	s.drainQueue(ctx)

	if jitCalls != 1 {
		t.Errorf("jit config calls = %d, want 1", jitCalls)
	}
	if n, err := st.pendingCount(ctx); err != nil || n != 0 {
		t.Errorf("pendingCount = %d, %v; want 0", n, err)
	}
	if _, known, err := st.get(ctx, 42); err != nil || !known {
		t.Errorf("instances row after provisioning: known=%v err=%v", known, err)
	}
	args, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatalf("read brev args: %v", err)
	}
	if !strings.Contains(string(args), "create\nbrev-job-42\n") {
		t.Errorf("brev args = %q, want a create for brev-job-42", args)
	}
}

// A job that reached a terminal state before a worker launched it must be
// skipped, not provisioned and not failed (no cancel, no check run, no brev).
func TestProvisionSkipsTerminalJob(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	if err := st.markTerminal(ctx, 42); err != nil {
		t.Fatal(err)
	}

	var requests int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()
	base, err := url.Parse(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	gh := github.NewClient(nil)
	gh.BaseURL = base
	brev, argsPath := timeoutTestBrev(t, "[]", 0)
	s := &server{gh: gh, store: st, brev: brev, instanceType: "g5.xlarge"}

	s.provision(ctx, pending{repo: "acme/widgets", jobID: int64(42)})

	if requests != 0 {
		t.Errorf("made %d GitHub requests, want 0", requests)
	}
	if _, err := os.Stat(argsPath); !os.IsNotExist(err) {
		t.Errorf("brev was invoked for a terminal job: %v", err)
	}
}

// --- webhook ---------------------------------------------------------------

func webhookRequest(t *testing.T, secret, action, repo string, jobID int64, labels []string) *http.Request {
	t.Helper()

	body, err := json.Marshal(map[string]any{
		"action": action,
		"workflow_job": map[string]any{
			"id":       jobID,
			"run_id":   jobID + 100,
			"head_sha": "deadbeef",
			"labels":   labels,
		},
		"repository": map[string]any{"full_name": repo},
	})
	if err != nil {
		t.Fatal(err)
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("X-GitHub-Event", "workflow_job")
	req.Header.Set("Content-Type", "application/json")
	return req
}

func TestWebhookQueuedEnqueuesDurably(t *testing.T) {
	st := newTestStore(t)
	s := &server{secret: []byte("s3cret"), store: st, label: "brev"}

	rr := httptest.NewRecorder()
	s.handleWebhook(rr, webhookRequest(t, "s3cret", "queued", "acme/widgets", 42, []string{"self-hosted", "brev"}))

	if rr.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rr.Code)
	}
	if n, err := st.pendingCount(context.Background()); err != nil || n != 1 {
		t.Fatalf("pendingCount = %d, %v; want 1", n, err)
	}
}

func TestWebhookQueuedIgnoresOtherLabels(t *testing.T) {
	st := newTestStore(t)
	s := &server{secret: []byte("s3cret"), store: st, label: "brev"}

	rr := httptest.NewRecorder()
	s.handleWebhook(rr, webhookRequest(t, "s3cret", "queued", "acme/widgets", 42, []string{"ubuntu-latest"}))

	if rr.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rr.Code)
	}
	if n, err := st.pendingCount(context.Background()); err != nil || n != 0 {
		t.Fatalf("pendingCount = %d, %v; want 0", n, err)
	}
}

// Completion for a queued job whose labels no longer match must still mark it
// terminal, because we are already tracking it.
func TestWebhookCompletedTracksQueuedJob(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	if _, err := st.enqueue(ctx, pending{jobID: 42, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
		t.Fatal(err)
	}
	s := &server{secret: []byte("s3cret"), store: st, label: "brev"}

	rr := httptest.NewRecorder()
	s.handleWebhook(rr, webhookRequest(t, "s3cret", "completed", "acme/widgets", 42, []string{"other-label"}))

	if rr.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rr.Code)
	}
	if term, err := st.isTerminal(ctx, 42); err != nil || !term {
		t.Fatalf("isTerminal = %v, %v; want true", term, err)
	}
}

// A completed delivery for a job we never managed is acknowledged without
// recording anything.
func TestWebhookCompletedUnrelatedIsSafe(t *testing.T) {
	st := newTestStore(t)
	s := &server{secret: []byte("s3cret"), store: st, label: "brev"}

	rr := httptest.NewRecorder()
	s.handleWebhook(rr, webhookRequest(t, "s3cret", "completed", "acme/widgets", 99, []string{"other-label"}))

	if rr.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rr.Code)
	}
	if term, err := st.isTerminal(context.Background(), 99); err != nil || term {
		t.Fatalf("isTerminal = %v, %v; want false", term, err)
	}
}

func (s *store) pendingCount(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM pending WHERE claimed=0`).Scan(&n)
	return n, err
}
