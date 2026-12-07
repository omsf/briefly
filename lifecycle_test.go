package main

import (
	"context"
	"fmt"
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

// Send real signed deliveries so the worker, handler, and database all see the
// same ordering. No real GitHub requests or workspaces are involved.
func deliverLifecycle(t *testing.T, s *server, action string) {
	t.Helper()
	req := webhookRequest(t, string(s.secret), action, "acme/widgets", 42, []string{"brev"})
	rr := httptest.NewRecorder()
	s.handleWebhook(rr, req)
	want := http.StatusNoContent
	if action == "queued" {
		want = http.StatusAccepted
	}
	if rr.Code != want {
		t.Fatalf("%s = %d (%s), want %d", action, rr.Code, rr.Body.String(), want)
	}
}

func TestCompletionDuringJITPreventsLaunch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/generate-jitconfig"):
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			fmt.Fprint(w, `{"encoded_jit_config":"dGVzdA==","runner":{"id":101,"name":"brev-job-42"}}`)
		case r.Method == "DELETE" && strings.HasSuffix(r.URL.Path, "/runners/101"):
			w.WriteHeader(http.StatusNoContent)
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/jobs/42"):
			fmt.Fprint(w, `{"id":42,"run_id":7,"status":"queued"}`)
		default:
			t.Errorf("unexpected GitHub request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer ghAPI.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	gh := github.NewClient(nil)
	gh.BaseURL, _ = url.Parse(ghAPI.URL + "/")
	tmp := t.TempDir()
	cli := filepath.Join(tmp, "brev")
	logPath := filepath.Join(tmp, "unexpected")
	t.Setenv("BRIEFLY_TEST_UNEXPECTED", logPath)
	if err := os.WriteFile(cli, []byte(`#!/bin/sh
if [ "$1" = search ]; then echo '[]'; exit 0; fi
echo "$*" >> "$BRIEFLY_TEST_UNEXPECTED"
`), 0700); err != nil {
		t.Fatal(err)
	}
	s := &server{secret: []byte("secret"), gh: gh, brev: cli, instanceType: "gpu", store: newTestStore(t), label: "brev"}
	deliverLifecycle(t, s, "queued")
	done := make(chan struct{})
	go func() { defer close(done); s.drainQueue(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("worker never reached JIT")
	}
	deliverLifecycle(t, s, "completed")
	close(release)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("worker never returned")
	}
	deliverLifecycle(t, s, "queued")
	s.drainQueue(ctx)
	if out, err := os.ReadFile(logPath); err == nil || !os.IsNotExist(err) {
		t.Fatalf("unexpected CLI after completion: %q, err=%v", out, err)
	}
}

func TestFailedCreateRechecksDemand(t *testing.T) {
	for _, status := range []string{"queued", "in_progress"} {
		t.Run(status, func(t *testing.T) {
			ctx := t.Context()
			var checked, cancelled bool
			gh := ghServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/acme/widgets/actions/runners/generate-jitconfig":
					fmt.Fprint(w, `{"runner":{"name":"brev-job-42","id":101},"encoded_jit_config":"dGVzdA=="}`)
				case "/repos/acme/widgets/actions/jobs/42":
					checked = true
					fmt.Fprintf(w, `{"id":42,"run_id":7,"status":%q}`, status)
				case "/repos/acme/widgets/actions/runs/7/cancel":
					cancelled = true
					w.WriteHeader(http.StatusAccepted)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			cli, _ := timeoutTestBrev(t, "[]", 1)
			s := &server{store: newTestStore(t), gh: gh, brev: cli, instanceType: "gpu"}
			if _, err := s.store.enqueue(ctx, pending{jobID: 42, repo: "acme/widgets", labels: []string{"brev"}}); err != nil {
				t.Fatal(err)
			}
			s.drainQueue(ctx)
			if !checked || cancelled != (status == "queued") {
				t.Fatalf("status %s: checked=%v cancelled=%v", status, checked, cancelled)
			}
		})
	}
}
