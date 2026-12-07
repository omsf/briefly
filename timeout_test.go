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

func timeoutTestBrev(t *testing.T, output string, exitCode int) (string, string) {
	t.Helper()
	dir := t.TempDir()
	argsPath := filepath.Join(dir, "args")
	outputPath := filepath.Join(dir, "output")
	t.Setenv("BREV_TEST_ARGS", argsPath)
	t.Setenv("BREV_TEST_OUTPUT", outputPath)
	if err := os.WriteFile(outputPath, []byte(output), 0600); err != nil {
		t.Fatal(err)
	}
	brev := filepath.Join(dir, "brev")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > \"$BREV_TEST_ARGS\"\ncat \"$BREV_TEST_OUTPUT\"\nexit %d\n", exitCode)
	if err := os.WriteFile(brev, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return brev, argsPath
}

func TestBrevBootTimeout(t *testing.T) {
	for _, tt := range []struct {
		name, requested, output string
		exitCode                int
		want                    time.Duration
	}{
		{"twice boot time", "g5.xlarge", `[{"type":"g5.xlarge","boot_time_seconds":420}]`, 0, 14 * time.Minute},
		{"no ten minute floor", "fast", `[{"type":"fast","boot_time_seconds":60}]`, 0, 2 * time.Minute},
		{"exact match only", "g5.xlarge", `[{"type":"g5.xlarge-extra","boot_time_seconds":900}]`, 0, defaultBootTimeout},
		{"slowest fallback", "fast, slow", `[{"type":"fast","boot_time_seconds":60},{"type":"slow","boot_time_seconds":600}]`, 0, 20 * time.Minute},
		{"missing fallback estimate", "fast,missing", `[{"type":"fast","boot_time_seconds":60}]`, 0, defaultBootTimeout},
		{"duplicate types", "g5.xlarge", `[{"type":"g5.xlarge","boot_time_seconds":420},{"type":"g5.xlarge","boot_time_seconds":60}]`, 0, 14 * time.Minute},
		{"absent boot time", "g5.xlarge", `[{"type":"g5.xlarge"}]`, 0, defaultBootTimeout},
		{"zero boot time", "g5.xlarge", `[{"type":"g5.xlarge","boot_time_seconds":0}]`, 0, defaultBootTimeout},
		{"negative boot time", "g5.xlarge", `[{"type":"g5.xlarge","boot_time_seconds":-1}]`, 0, defaultBootTimeout},
		{"overflow", "g5.xlarge", `[{"type":"g5.xlarge","boot_time_seconds":9223372036854775807}]`, 0, defaultBootTimeout},
		{"empty results", "g5.xlarge", `[]`, 0, defaultBootTimeout},
		{"invalid JSON", "g5.xlarge", `not JSON`, 0, defaultBootTimeout},
		{"wrong shape", "g5.xlarge", `{}`, 0, defaultBootTimeout},
		{"CLI failure", "g5.xlarge", `[]`, 1, defaultBootTimeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			brev, argsPath := timeoutTestBrev(t, tt.output, tt.exitCode)
			s := &server{brev: brev, instanceType: tt.requested}
			if got := s.brevBootTimeout(context.Background()); got != tt.want {
				t.Errorf("timeout = %s, want %s", got, tt.want)
			}
			args, err := os.ReadFile(argsPath)
			if err != nil {
				t.Fatal(err)
			}
			if string(args) != "search\n--json\n" {
				t.Errorf("brev arguments = %q, want search --json", args)
			}
		})
	}
}

func TestBrevCreateTimeout(t *testing.T) {
	brev, argsPath := timeoutTestBrev(t, "", 0)
	s := &server{brev: brev, instanceType: "g5.xlarge,g5.2xlarge"}
	if err := s.brevCreate(context.Background(), "brev-job-42", "/tmp/startup.sh", 14*time.Minute); err != nil {
		t.Fatal(err)
	}
	args, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatal(err)
	}
	want := "create\nbrev-job-42\n--startup-script\n@/tmp/startup.sh\n--type\ng5.xlarge,g5.2xlarge\n--timeout\n840\n--jupyter=false\n"
	if string(args) != want {
		t.Errorf("brev arguments = %q, want %q", args, want)
	}
}

func TestReconcileBootTimeout(t *testing.T) {
	for _, age := range []time.Duration{12 * time.Minute, 15 * time.Minute} {
		t.Run(age.String(), func(t *testing.T) {
			var cancelled bool
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/acme/widgets/actions/runners":
					fmt.Fprint(w, `{"total_count":1,"runners":[{"id":101,"name":"brev-job-42","busy":false}]}`)
				case "/repos/acme/widgets/actions/jobs/42":
					fmt.Fprint(w, `{"id":42,"run_id":7,"status":"queued"}`)
				case "/repos/acme/widgets/actions/runs/7/cancel":
					cancelled = true
					w.WriteHeader(http.StatusAccepted)
				default:
					t.Errorf("unexpected request: %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer ts.Close()
			gh := github.NewClient(nil)
			base, err := url.Parse(ts.URL + "/")
			if err != nil {
				t.Fatal(err)
			}
			gh.BaseURL = base
			st := newTestStore(t)
			ctx := context.Background()
			if _, err := st.add(ctx, 42, "acme/widgets"); err != nil {
				t.Fatal(err)
			}
			if err := st.beginProvision(ctx, 42, 14*time.Minute, time.Now().Add(defaultMaxLifetime)); err != nil {
				t.Fatal(err)
			}
			if _, err := st.db.Exec(`UPDATE instances SET started = ?, runner_id=101 WHERE job_id = 42`, time.Now().Add(-age).Unix()); err != nil {
				t.Fatal(err)
			}
			brev, argsPath := timeoutTestBrev(t, "", 0)
			// A restarted server may have a different type or no search metadata.
			s := &server{gh: gh, store: st, brev: brev, instanceType: "different-type"}
			s.reconcile(ctx, "brev-job-42", 42)
			wantExpired := age > 14*time.Minute
			if cancelled != wantExpired {
				t.Errorf("cancelled = %v, want %v", cancelled, wantExpired)
			}
			_, tracked, err := st.get(ctx, 42)
			if err != nil {
				t.Fatal(err)
			}
			if !tracked {
				t.Fatal("idle registration disappeared from state")
			}
			if _, err := os.Stat(argsPath); !os.IsNotExist(err) {
				t.Fatalf("ambiguous runner deleted: %v", err)
			}
		})
	}
}

func TestPruneStaleRowsBootTimeout(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	for _, id := range []int64{1, 2} {
		if _, err := st.add(ctx, id, "acme/widgets"); err != nil {
			t.Fatal(err)
		}
	}
	for id, age := range map[int64]time.Duration{1: 25 * time.Minute, 2: 57 * time.Minute} {
		if err := st.beginProvision(ctx, id, 28*time.Minute, time.Now().Add(defaultMaxLifetime)); err != nil {
			t.Fatal(err)
		}
		if err := st.markTerminal(ctx, id); err != nil {
			t.Fatal(err)
		}
		if _, err := st.db.Exec(`UPDATE instances SET started = ? WHERE job_id = ?`, time.Now().Add(-age).Unix(), id); err != nil {
			t.Fatal(err)
		}
	}
	s := &server{store: st, instanceType: "different-type"}
	s.pruneStaleRows(ctx, nil)
	rows, err := st.list(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].jobID != 1 {
		t.Fatalf("remaining rows = %+v, want job 1 only", rows)
	}
}

func TestProcessShutdownDoesNotCancelGitHubRun(t *testing.T) {
	var cancelled bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/cancel") {
			cancelled = true
			w.WriteHeader(http.StatusAccepted)
			return
		}
		t.Errorf("unexpected request: %s", r.URL.Path)
	}))
	defer ts.Close()
	gh := github.NewClient(nil)
	base, err := url.Parse(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	gh.BaseURL = base
	brev, _ := timeoutTestBrev(t, "[]", 0)
	s := &server{gh: gh, store: newTestStore(t), brev: brev, instanceType: "g5.xlarge"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.provision(ctx, pending{repo: "acme/widgets", jobID: int64(42)})
	if cancelled {
		t.Error("process shutdown cancelled a GitHub run")
	}
}

func TestStartRunnerSnapshotsBootBudgetAndLifetime(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	brev, argsPath := timeoutTestBrev(t, "", 0)
	var jobID int64
	var wantBudget time.Duration
	const lifetime = 3 * time.Hour
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/acme/widgets/actions/runners/generate-jitconfig" {
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		// The timeout must already be durable before contacting GitHub/creating.
		inst, known, err := st.get(ctx, jobID)
		if err != nil || !known || inst.budget != wantBudget || time.Since(inst.started) > 5*time.Second {
			t.Errorf("launch snapshot: %+v known=%v err=%v, want budget %s and a fresh start time", inst, known, err, wantBudget)
		}
		remaining := time.Until(time.UnixMilli(inst.expiresAtMS))
		if remaining > lifetime || remaining < lifetime-5*time.Second {
			t.Errorf("deadline has %s left, want %s", remaining, lifetime)
		}
		args, err := os.ReadFile(argsPath)
		if err != nil || string(args) != "search\n--json\n" {
			t.Errorf("expected search before JIT: args=%q err=%v", args, err)
		}
		fmt.Fprintf(w, `{"encoded_jit_config":"dGVzdA==","runner":{"id":%d,"name":%q}}`, jobID+100, instanceName(jobID))
	}))
	defer ts.Close()
	gh := github.NewClient(nil)
	base, err := url.Parse(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	gh.BaseURL = base
	s := &server{gh: gh, store: st, brev: brev, instanceType: "g5.xlarge,g5.2xlarge", maxLifetime: lifetime}

	for i, bootSeconds := range []int{420, 600} {
		jobID = int64(i + 1)
		wantBudget = 4 * time.Duration(bootSeconds) * time.Second
		output := fmt.Sprintf(`[{"type":"g5.xlarge","boot_time_seconds":%d},{"type":"g5.2xlarge","boot_time_seconds":60}]`, bootSeconds)
		if err := os.WriteFile(os.Getenv("BREV_TEST_OUTPUT"), []byte(output), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := st.add(ctx, jobID, "acme/widgets"); err != nil {
			t.Fatal(err)
		}
		// Time queued for a slot must not consume the launch budget.
		if _, err := st.db.Exec(`UPDATE instances SET started = ? WHERE job_id = ?`, time.Now().Add(-time.Hour).Unix(), jobID); err != nil {
			t.Fatal(err)
		}
		ev := pending{repo: "acme/widgets", jobID: jobID}
		if err := s.startRunner(ctx, ev); err != nil {
			t.Fatal(err)
		}
		args, err := os.ReadFile(argsPath)
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("--timeout\n%d\n", 2*bootSeconds); !strings.Contains(string(args), want) {
			t.Errorf("create args = %q, want %q", args, want)
		}
	}
	// The changed estimate must not rewrite the first job's snapshot.
	first, _, err := st.get(ctx, 1)
	if err != nil || first.budget != 28*time.Minute {
		t.Errorf("first job budget = %s err=%v, want original 28m", first.budget, err)
	}
}

func TestStartRunnerDoesNotLaunchWithoutSnapshot(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed_%v", closed), func(t *testing.T) {
			st := newTestStore(t)
			if closed {
				st.Close()
			}
			brev, argsPath := timeoutTestBrev(t, `[{"type":"g5.xlarge","boot_time_seconds":420}]`, 0)
			s := &server{store: st, brev: brev, instanceType: "g5.xlarge"}
			ev := pending{repo: "acme/widgets", jobID: int64(42)}
			if err := s.startRunner(context.Background(), ev); err == nil || !strings.Contains(err.Error(), "record provisioning budget") {
				t.Fatalf("error = %v, want snapshot failure", err)
			}
			args, err := os.ReadFile(argsPath)
			if err != nil || string(args) != "search\n--json\n" {
				t.Errorf("launched despite snapshot failure: args=%q err=%v", args, err)
			}
		})
	}
}
