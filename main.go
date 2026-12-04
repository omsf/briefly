// Command briefly receives GitHub workflow_job webhooks and provisions
// one Brev instance per queued job.
//
// Webhooks are the fast path, not the truth: deliveries get missed and the
// process can restart mid-provision, so a periodic sweep re-derives the real
// state from brev and GitHub. The instance name carries the job ID, which is
// the key that reconciliation runs on.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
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

	// sweepInterval is how often we reconcile against brev and GitHub.
	sweepInterval = 5 * time.Minute

	// maxInFlight caps concurrent brev CLI calls, so a burst of queued jobs
	// does not stampede the API.
	maxInFlight = 4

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

	sem chan struct{}
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	secret := flag.String("secret", os.Getenv("GITHUB_WEBHOOK_SECRET"), "webhook secret")
	token := flag.String("token", os.Getenv("GITHUB_TOKEN"), "GitHub API token")
	instanceType := flag.String("type", "g5.xlarge", "brev instance type(s), comma separated for fallback")
	label := flag.String("label", "brev", "only jobs with this label get a runner")
	// Keep the legacy filename so the rename does not orphan existing job records.
	dbPath := flag.String("db", "brev-scaleset.db", "path to the SQLite state file")
	flag.Parse()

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
		sem:          make(chan struct{}, maxInFlight),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/webhook", s.handleWebhook)

	go s.sweepLoop(context.Background())

	log.Printf("listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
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
		// no-op rather than a second instance. Only ack once it is recorded:
		// a 500 here makes GitHub redeliver, which is what we want if the
		// write failed.
		added, err := s.store.add(r.Context(), job.GetID(), jobEvent.GetRepo().GetFullName())
		if err != nil {
			log.Printf("job %d: %v", job.GetID(), err)
			http.Error(w, "could not record job", http.StatusInternalServerError)
			return
		}

		// Ack before provisioning: brev create takes minutes and GitHub times
		// out at 10s.
		if added {
			s.spawn(func(ctx context.Context) { s.provision(ctx, jobEvent) })
		}
		w.WriteHeader(http.StatusAccepted)

	case "in_progress":
		// A runner picked the job up, so provisioning worked. The pending and
		// tracked entries deliberately stay put: they cover the job's whole
		// lifetime, so a redelivered queued event still cannot start a second
		// instance while this one is running.
		log.Printf("job %d: running", job.GetID())
		w.WriteHeader(http.StatusNoContent)

	case "completed":
		s.spawn(func(ctx context.Context) { s.deleteInstance(ctx, job.GetID()) })
		w.WriteHeader(http.StatusNoContent)

	default:
		// "waiting" means protection rules are holding the job, so no runner
		// would help; anything else is not ours. Only "queued" means the job
		// can be taken right now.
		w.WriteHeader(http.StatusNoContent)
	}
}

// spawn runs fn off the request goroutine, capped by the semaphore. The
// request context is unusable here: it dies as soon as the response is
// written, which is before the CLI call even starts.
// Each operation sets its own deadline after acquiring a slot.
func (s *server) spawn(fn func(ctx context.Context)) {
	go func() {
		s.sem <- struct{}{}
		defer func() { <-s.sem }()
		fn(context.Background())
	}()
}

// forgetJob drops our record of a job once its instance is gone.
func (s *server) forgetJob(ctx context.Context, id int64) {
	if err := s.store.delete(ctx, id); err != nil {
		log.Printf("job %d: %v", id, err)
	}
}

func (s *server) provision(ctx context.Context, ev *github.WorkflowJobEvent) {
	job := ev.GetWorkflowJob()
	id := job.GetID()

	if err := s.startRunner(ctx, ev); err != nil {
		log.Printf("job %d: provisioning failed: %v", id, err)
		// The record is deliberately kept. brev create can fail after the
		// instance exists -- its --timeout expiring while the instance is
		// still booting -- and we cannot tell that apart from failing before
		// it exists. Keeping the row lets the sweep find and delete the
		// instance; pruneStaleRows drops the row if none ever appeared.
		owner, repo, _ := strings.Cut(ev.GetRepo().GetFullName(), "/")
		// A provisioning deadline must not prevent reporting the failure.
		failureCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		s.failJob(failureCtx, owner, repo, job, err)
		return
	}
	log.Printf("job %d: instance %s up, waiting for it to register", id, instanceName(id))
}

// startRunner gets a one-shot credential from GitHub and hands it to a fresh
// instance, which registers itself and runs exactly one job.
func (s *server) startRunner(ctx context.Context, ev *github.WorkflowJobEvent) error {
	job := ev.GetWorkflowJob()
	owner, repo, ok := strings.Cut(ev.GetRepo().GetFullName(), "/")
	if !ok {
		return fmt.Errorf("bad repository name %q", ev.GetRepo().GetFullName())
	}
	name := instanceName(job.GetID())

	searchCtx, cancelSearch := context.WithTimeout(ctx, 30*time.Second)
	bootTimeout := s.brevBootTimeout(searchCtx)
	cancelSearch()
	budget := bootTimeout * time.Duration(len(strings.Split(s.instanceType, ",")))
	if err := s.store.beginProvision(ctx, job.GetID(), budget); err != nil {
		return fmt.Errorf("record provisioning budget: %w", err)
	}
	log.Printf("job %d: brev create timeout: %s per type; provisioning budget: %s", job.GetID(), bootTimeout, budget)
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	// A JIT runner advertises the labels we give it and matches any job whose
	// runs-on is a subset of them, so passing the job's own labels guarantees
	// it can pick this job up.
	jit, _, err := s.gh.Actions.GenerateRepoJITConfig(ctx, owner, repo, &github.GenerateJITConfigRequest{
		Name:          name,
		RunnerGroupID: defaultRunnerGroup,
		Labels:        job.Labels,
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

// sweep is the correctness path. It deletes instances whose job is over and
// reports provisioning that never produced a runner.
func (s *server) sweep(ctx context.Context) {
	names, err := s.brevInstances(ctx)
	if err != nil {
		log.Printf("sweep: %v", err)
		return
	}

	live := make(map[int64]bool, len(names))
	for _, name := range names {
		id, ok := jobIDFromName(name)
		if !ok {
			continue
		}
		live[id] = true
		s.reconcile(ctx, name, id)
	}

	s.pruneStaleRows(ctx, live)
}

// reconcile deletes the instance behind name if its job is over.
func (s *server) reconcile(ctx context.Context, name string, id int64) {
	inst, known, err := s.store.get(ctx, id)
	if err != nil {
		log.Printf("sweep: job %d: %v", id, err)
		return
	}
	if !known {
		// Created before this database existed, or by hand. Without the repo
		// we cannot ask GitHub about the job, and guessing risks deleting a
		// live one, so make noise instead.
		log.Printf("sweep: %s has no stored repo, leaving it alone", name)
		return
	}

	owner, repo, ok := strings.Cut(inst.repo, "/")
	if !ok {
		log.Printf("sweep: job %d: bad repo %q", id, inst.repo)
		return
	}

	job, _, err := s.gh.Actions.GetWorkflowJobByID(ctx, owner, repo, id)
	if err != nil {
		log.Printf("sweep: job %d: %v", id, err)
		return
	}

	switch job.GetStatus() {
	case "in_progress":
		// Working, nothing to do.

	case "queued":
		// Either the runner has not registered yet, or it never will.
		// The launch-time budget and start time both survive a restart.
		budget := inst.budget
		if time.Since(inst.started) < budget {
			return
		}
		log.Printf("sweep: job %d still queued after %s, giving up", id, budget)
		s.failJob(ctx, owner, repo, job,
			fmt.Errorf("no runner registered within %s", budget))
		s.deleteInstance(ctx, id)

	default:
		log.Printf("sweep: job %d is %s, deleting %s", id, job.GetStatus(), name)
		s.deleteInstance(ctx, id)
	}
}

// pruneStaleRows drops records whose instance never appeared. brev create can
// fail before the instance exists or after, and the two are indistinguishable
// from here, so provisioning keeps the row and this is what eventually cleans
// up the case where nothing was created.
func (s *server) pruneStaleRows(ctx context.Context, live map[int64]bool) {
	rows, err := s.store.list(ctx)
	if err != nil {
		log.Printf("sweep: %v", err)
		return
	}

	for _, inst := range rows {
		// Allow create to finish all fallback attempts before dropping its record.
		staleRowAge := 2 * inst.budget
		if live[inst.jobID] || time.Since(inst.started) < staleRowAge {
			continue
		}
		log.Printf("sweep: job %d has had no instance for %s, dropping the record", inst.jobID, staleRowAge)
		s.forgetJob(ctx, inst.jobID)
	}
}

// brevInstances lists our instances using structured output, not the CLI table.
func (s *server) brevInstances(ctx context.Context) ([]string, error) {
	out, err := exec.CommandContext(ctx, s.brev, "ls", "--json").Output()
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
	out, err := exec.CommandContext(ctx, s.brev, "search", "--json").Output()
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

func (s *server) brevCreate(ctx context.Context, name, scriptPath string, bootTimeout time.Duration) error {
	cmd := exec.CommandContext(ctx, s.brev, "create", name,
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
	if out, err := exec.CommandContext(ctx, s.brev, "delete", name).CombinedOutput(); err != nil {
		return fmt.Errorf("brev delete: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func instanceName(jobID int64) string {
	return brevPrefix + strconv.FormatInt(jobID, 10)
}

func jobIDFromName(name string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimPrefix(name, brevPrefix), 10, 64)
	return id, err == nil
}
