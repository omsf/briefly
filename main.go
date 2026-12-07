// Command briefly receives GitHub workflow_job webhooks and provisions
// one Brev instance per queued job.
//
// Webhooks are the fast path, not the truth: deliveries get missed and the
// process can restart mid-provision, so a periodic sweep re-derives the real
// state from Brev and GitHub. An instance name identifies a launch request;
// GitHub determines which job actually runs there.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/go-github/v69/github"
)

const (
	// maxBodyBytes caps the request body; GitHub payloads are far smaller.
	maxBodyBytes = 1 << 20

	// brevPrefix names every instance we create, so the sweep can recognise
	// its own and recover the job ID from the name.
	brevPrefix = "brev-job-"

	// defaultBootTimeout is used when search has no usable boot-time estimate.
	defaultBootTimeout = 10 * time.Minute

	defaultMaxLifetime = 24 * time.Hour

	// sweepInterval is how often we reconcile against brev and GitHub.
	sweepInterval = 5 * time.Minute

	// runnerVersion is the actions/runner release the startup script fetches.
	runnerVersion = "2.338.2"

	// defaultRunnerGroup is the "Default" runner group.
	defaultRunnerGroup = 1
)

type server struct {
	secret       []byte
	gh           *github.Client
	brev         string // resolved path to the brev binary
	instanceType string
	label        string
	store        *store
	maxLifetime  time.Duration

	active sync.Map // launch IDs currently inside a worker (at most four)
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	secret := flag.String("secret", os.Getenv("GITHUB_WEBHOOK_SECRET"), "webhook secret")
	token := flag.String("token", os.Getenv("GITHUB_TOKEN"), "GitHub API token")
	instanceType := flag.String("type", "g5.xlarge", "brev instance type(s), comma separated for fallback")
	maxLifetime := flag.Duration("max-lifetime", defaultMaxLifetime, "maximum VM lifetime from launch (e.g. 12h)")
	label := flag.String("label", "brev", "only jobs with this label get a runner")

	// Keep the default path stable across restarts.
	dbPath := flag.String("db", "brev-scaleset.db", "path to the SQLite state file")
	flag.Parse()

	if *maxLifetime < time.Second {
		log.Fatal("-max-lifetime must be at least 1s")
	}

	if *secret == "" {
		log.Fatal("missing webhook secret (use -secret or GITHUB_WEBHOOK_SECRET)")
	}

	// Fail fast rather than 500-ing on every webhook.
	brev, err := exec.LookPath("brev")
	if err != nil {
		log.Fatal("brev not found in PATH")
	}

	// brev inherits our environment, so setting BREV_API_KEY is all that is
	// needed to authenticate it. Without one it falls back to the CLI's stored
	// login, which exists in development but not on a deployed host -- there,
	// every brev call fails with an authentication error.
	if os.Getenv("BREV_API_KEY") == "" {
		log.Print("warning: BREV_API_KEY is not set, falling back to the brev CLI's stored login")
	}

	gh := github.NewClient(nil)
	if *token != "" {
		gh = gh.WithAuthToken(*token)
	}

	st, err := openStore(*dbPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer st.Close()

	s := &server{
		secret:       []byte(*secret),
		gh:           gh,
		brev:         brev,
		instanceType: *instanceType,
		label:        *label,
		store:        st,
		maxLifetime:  *maxLifetime,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/webhook", s.handleWebhook)

	// Stop accepting work and let in-flight requests drain on SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var workers sync.WaitGroup
	workers.Go(func() { s.sweepLoop(ctx) })
	workers.Go(func() { s.cleanupLoop(ctx) })
	for range defaultWorkerCount {
		workers.Go(func() { s.worker(ctx) })
	}

	httpServer := &http.Server{Addr: *addr, Handler: mux}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()

	log.Printf("listening on %s", *addr)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("listen: %v", err)
	}
	stop()
	<-shutdownDone
	workers.Wait()
}

func (s *server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// ValidatePayload reads the whole body without a size limit, so cap it
	// here before handing the request over.
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	// Validates the X-Hub-Signature-256 header against the secret.
	payload, err := github.ValidatePayload(r, s.secret)
	if err != nil {
		log.Printf("rejecting webhook: %v", err)
		http.Error(w, "invalid payload", http.StatusUnauthorized)
		return
	}

	event, err := github.ParseWebHook(github.WebHookType(r), payload)
	if err != nil {
		http.Error(w, "bad payload", http.StatusBadRequest)
		return
	}

	jobEvent, ok := event.(*github.WorkflowJobEvent)
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	job := jobEvent.GetWorkflowJob()
	repo := jobEvent.GetRepo().GetFullName()
	owner, repository, validRepo := strings.Cut(repo, "/")
	if job.GetID() <= 0 || !validRepo || owner == "" || repository == "" || strings.Contains(repository, "/") {
		http.Error(w, "missing job or repository", http.StatusBadRequest)
		return
	}

	switch jobEvent.GetAction() {
	case "queued":
		// The job is only eligible for a runner once it is queued, and only
		// if it asked for us. Without this filter we would provision an
		// instance for every ubuntu-latest job in the repo.
		if !slices.Contains(job.Labels, s.label) {
			log.Printf("job %d: ignoring, labels %v do not include %q", job.GetID(), job.Labels, s.label)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// Recording the job is also the dedup, so a redelivered event is a
		// no-op rather than a second instance. The row is durable, so a
		// restart before a worker claims it does not lose the job. Only ack
		// once it is recorded, so a failed write is visible to the sender.
		if _, err := s.store.enqueue(r.Context(), pending{
			jobID:  job.GetID(),
			repo:   repo,
			labels: job.Labels,
		}); err != nil {
			log.Printf("job %d: %v", job.GetID(), err)
			http.Error(w, "could not record job", http.StatusInternalServerError)
			return
		}

		// Ack before provisioning: brev create takes minutes and GitHub times
		// out at 10s. A fixed worker picks the job up from the durable queue.
		w.WriteHeader(http.StatusAccepted)

	case "in_progress", "completed":
		// Both actions supersede outstanding demand. Runner assignment is
		// independent: this job may be using another request's instance.
		eligible := slices.Contains(job.Labels, s.label)
		if !eligible {
			tracked, err := s.store.tracked(r.Context(), job.GetID())
			if err != nil {
				log.Printf("job %d: %v", job.GetID(), err)
				http.Error(w, "could not check job", http.StatusInternalServerError)
				return
			}
			eligible = tracked
		}
		if eligible {
			if err := s.store.markTerminal(r.Context(), job.GetID()); err != nil {
				log.Printf("job %d: mark terminal: %v", job.GetID(), err)
				http.Error(w, "could not record completion", http.StatusInternalServerError)
				return
			}
		}

		// Record the assignment for every completed delivery, even one whose
		// labels are not ours, so the cleanup path can decide safely. It is a
		// no-op for jobs we never managed.
		if err := s.recordAssignment(r.Context(), jobEvent); err != nil {
			log.Printf("job %d: record assignment: %v", job.GetID(), err)
			http.Error(w, "could not record assignment", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	default:
		// "waiting" means protection rules are holding the job, so no runner
		// would help; anything else is not ours. Only "queued" means the job
		// can be taken right now.
		w.WriteHeader(http.StatusNoContent)
	}
}

// forgetJob drops our record of a job once its instance is gone.
func (s *server) forgetJob(ctx context.Context, id int64) {
	if err := s.store.delete(ctx, id); err != nil {
		log.Printf("job %d: %v", id, err)
	}
}

func (s *server) provision(ctx context.Context, p pending) {
	id := p.jobID

	s.active.Store(id, true)
	defer s.active.Delete(id)
	if done, err := s.store.isTerminal(ctx, id); err != nil || done {
		if err != nil {
			log.Printf("job %d: %v", id, err)
		}
		return
	}
	if err := s.startRunner(ctx, p); err != nil {
		log.Printf("job %d: provisioning: %v", id, err)
		// Process shutdown and revoked local demand are not launch failures.
		if ctx.Err() != nil || errors.Is(err, errNoDemand) {
			return
		}
		// Pre-launch store errors leave a retryable queue entry.
		if _, launched, storeErr := s.store.get(ctx, id); storeErr != nil || !launched {
			return
		}
		owner, repo, _ := strings.Cut(p.repo, "/")
		failureCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		done, checkErr := s.store.isTerminal(failureCtx, id)
		if checkErr != nil || done {
			return
		}
		// Another runner may have picked the job up while create was blocked.
		current, _, checkErr := s.gh.Actions.GetWorkflowJobByID(failureCtx, owner, repo, id)
		if checkErr != nil {
			log.Printf("job %d: verify demand: %v", id, checkErr)
			return
		}
		if current.GetID() == id && current.GetStatus() == "queued" {
			s.failJob(failureCtx, owner, repo, current, err)
		}
		return
	}
	log.Printf("job %d: provisioning finished", id)
}

func (s *server) launching(id int64) bool {
	_, ok := s.active.Load(id)
	return ok
}

// startRunner gets a one-shot credential from GitHub and hands it to a fresh
// instance, which registers itself and runs exactly one job.
func (s *server) startRunner(ctx context.Context, p pending) error {
	owner, repo, ok := strings.Cut(p.repo, "/")
	if !ok {
		return fmt.Errorf("bad repository name %q", p.repo)
	}
	name := instanceName(p.jobID)

	searchCtx, cancelSearch := context.WithTimeout(ctx, 30*time.Second)
	bootTimeout := s.brevBootTimeout(searchCtx)
	cancelSearch()
	budget := bootTimeout * time.Duration(len(strings.Split(s.instanceType, ",")))
	// Persist the lifetime before any external launch side effect. Waiting in
	// the queue or looking up boot estimates does not use it up.
	started := time.Now()
	lifetime := s.maxLifetime
	if lifetime == 0 {
		lifetime = defaultMaxLifetime
	}
	expires := started.Add(lifetime)
	if err := s.store.beginProvision(ctx, p.jobID, budget, expires); err != nil {
		return fmt.Errorf("record provisioning budget: %w", err)
	}
	log.Printf("job %d: brev create timeout: %s per type; provisioning budget: %s", p.jobID, bootTimeout, budget)
	ctx, cancel := context.WithDeadline(ctx, started.Add(min(budget, lifetime)))
	defer cancel()

	// A JIT runner advertises the labels we give it and matches any job whose
	// runs-on is a subset of them, so passing the job's own labels guarantees
	// it can pick this job up.
	jit, _, err := s.gh.Actions.GenerateRepoJITConfig(ctx, owner, repo, &github.GenerateJITConfigRequest{
		Name:          name,
		RunnerGroupID: defaultRunnerGroup,
		Labels:        p.labels,
	})
	if err != nil {
		return fmt.Errorf("generate jit config: %w", err)
	}

	// The JIT blob is a credential, so it travels in a file (0600 by
	// CreateTemp's default) rather than on argv where ps can read it.
	f, err := os.CreateTemp("", "brev-startup-*.sh")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())

	if _, err := f.WriteString(startupScript(jit.GetEncodedJITConfig())); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}

	// Commit the exact JIT identity at the handoff. If completion won while
	// GitHub minted the config, it is still safe to revoke: no VM has seen it.
	runner := jit.GetRunner()
	if jit.GetEncodedJITConfig() == "" || runner.GetID() <= 0 || runner.GetName() != name {
		return fmt.Errorf("GitHub returned no matching runner identity for %s", name)
	}
	res, err := s.store.db.ExecContext(ctx, `UPDATE instances SET runner_id=?
        WHERE job_id=? AND NOT EXISTS (SELECT 1 FROM terminal WHERE job_id=?)`,
		runner.GetID(), p.jobID, p.jobID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if _, err := s.gh.Actions.RemoveRunner(ctx, owner, repo, runner.GetID()); err != nil {
			log.Printf("revoke unused runner %d: %v", runner.GetID(), err)
		}
		return errNoDemand
	}
	return s.brevCreate(ctx, name, f.Name(), bootTimeout)
}

// startupScript installs the runner and registers it with the JIT config. The
// base64 alphabet needs no shell escaping, so %q is safe here.
func startupScript(jitConfig string) string {
	return fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(mktemp -d "${TMPDIR:-/tmp}/brev-runner.XXXXXX")"
curl -fsSLO https://github.com/actions/runner/releases/download/v%s/actions-runner-linux-x64-%s.tar.gz
tar xzf actions-runner-linux-x64-%s.tar.gz
./run.sh --jitconfig %q
`, runnerVersion, runnerVersion, runnerVersion, jitConfig)
}

// failJob cancels the run and records why on the commit.
//
// Cancelling is the only way to clear a job that no runner will ever pick up:
// a job's status belongs to the runner, so there is no API to fail it directly.
// This cancels the whole run, sibling jobs included, which is accepted -- the
// alternative is a job that sits queued forever.
func (s *server) failJob(ctx context.Context, owner, repo string, job *github.WorkflowJob, cause error) {
	s.cancelRun(ctx, owner, repo, job)
	s.reportFailure(ctx, owner, repo, job, cause)
}

func (s *server) cancelRun(ctx context.Context, owner, repo string, job *github.WorkflowJob) {
	runID := job.GetRunID()
	if runID == 0 {
		return
	}

	if _, err := s.gh.Actions.CancelWorkflowRunByID(ctx, owner, repo, runID); err != nil {
		log.Printf("job %d: cancel run %d: %v", job.GetID(), runID, err)
		return
	}
	log.Printf("job %d: cancelled run %d", job.GetID(), runID)
}

// reportFailure surfaces provisioning failures on the commit, since there is
// no API to set a workflow job's own status -- that belongs to the runner.
func (s *server) reportFailure(ctx context.Context, owner, repo string, job *github.WorkflowJob, cause error) {
	if owner == "" || repo == "" || job.GetHeadSHA() == "" {
		return
	}

	// status "completed" requires a conclusion, and a conclusion requires
	// completed_at.
	_, _, err := s.gh.Checks.CreateCheckRun(ctx, owner, repo, github.CreateCheckRunOptions{
		Name:        "brev runner",
		HeadSHA:     job.GetHeadSHA(),
		Status:      github.Ptr("completed"),
		Conclusion:  github.Ptr("timed_out"),
		CompletedAt: &github.Timestamp{Time: time.Now()},
		Output: &github.CheckRunOutput{
			Title:   github.Ptr("Could not provision a runner"),
			Summary: github.Ptr(cause.Error()),
		},
	})
	if err != nil {
		log.Printf("job %d: check run: %v", job.GetID(), err)
	}
}

func (s *server) deleteInstance(ctx context.Context, id int64) {
	ctx, cancel := context.WithTimeout(ctx, defaultBootTimeout)
	defer cancel()
	name := instanceName(id)
	if err := s.brevDelete(ctx, name); err != nil {
		log.Printf("job %d: delete %s: %v", id, name, err)
		return
	}
	log.Printf("job %d: deleted %s", id, name)
	s.forgetJob(ctx, id)
}

// brevInstances lists our instances using structured output, not the CLI table.
func (s *server) brevInstances(ctx context.Context) ([]string, error) {
	out, err := s.brevCommand(ctx, "ls", "--json").Output()
	if err != nil {
		return nil, fmt.Errorf("brev ls: %w", err)
	}

	var result struct {
		Workspaces []struct {
			Name string `json:"name"`
		} `json:"workspaces"`
	}
	if err := json.Unmarshal(out, &result); err != nil {
		return nil, fmt.Errorf("decode brev ls: %w", err)
	}

	if result.Workspaces == nil {
		return nil, fmt.Errorf("brev ls: missing workspace inventory")
	}
	var names []string
	for _, workspace := range result.Workspaces {
		if strings.HasPrefix(workspace.Name, brevPrefix) {
			names = append(names, workspace.Name)
		}
	}
	return names, nil
}

// brevBootTimeout uses twice the slowest requested type's boot estimate.
// The CLI accepts only one timeout, shared by all fallback attempts.
func (s *server) brevBootTimeout(ctx context.Context) time.Duration {
	out, err := s.brevCommand(ctx, "search", "--json").Output()
	if err != nil {
		log.Printf("brev search: %v; using %s boot timeout", err, defaultBootTimeout)
		return defaultBootTimeout
	}
	var types []struct {
		Type            string `json:"type"`
		BootTimeSeconds int64  `json:"boot_time_seconds"`
	}
	if err := json.Unmarshal(out, &types); err != nil {
		log.Printf("decode brev search: %v; using %s boot timeout", err, defaultBootTimeout)
		return defaultBootTimeout
	}

	requestedTypes := strings.Split(s.instanceType, ",")
	// Both the fallback budget and twice that budget must fit in a duration.
	maxBootSeconds := int64((1<<63 - 1) / time.Second / 4 / time.Duration(len(requestedTypes)))
	var timeout time.Duration
	for _, requested := range requestedTypes {
		var estimate time.Duration
		for _, candidate := range types {
			if candidate.Type == strings.TrimSpace(requested) && candidate.BootTimeSeconds > 0 &&
				candidate.BootTimeSeconds <= maxBootSeconds {
				estimate = max(estimate, 2*time.Duration(candidate.BootTimeSeconds)*time.Second)
			}
		}
		if estimate == 0 {
			log.Printf("brev search: no boot estimate for %q; using %s", requested, defaultBootTimeout)
			estimate = defaultBootTimeout
		}
		timeout = max(timeout, estimate)
	}
	return timeout
}

func (s *server) brevCommand(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, s.brev, args...)
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

func (s *server) brevCreate(ctx context.Context, name, scriptPath string, bootTimeout time.Duration) error {
	cmd := s.brevCommand(ctx, "create", name,
		"--startup-script", "@"+scriptPath,
		"--type", s.instanceType,
		"--timeout", strconv.FormatInt(int64(bootTimeout/time.Second), 10),
		"--jupyter=false",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("brev create: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (s *server) brevDelete(ctx context.Context, name string) error {
	if out, err := s.brevCommand(ctx, "delete", name).CombinedOutput(); err != nil {
		return fmt.Errorf("brev delete: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func instanceName(jobID int64) string {
	return brevPrefix + strconv.FormatInt(jobID, 10)
}

func jobIDFromName(name string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimPrefix(name, brevPrefix), 10, 64)
	return id, err == nil && id > 0 && name == instanceName(id)
}
