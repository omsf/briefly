# Briefly

**Brev runners, just for the job.**

Provisions one [Brev](https://brev.nvidia.com) instance per queued GitHub Actions
job, and tears it down when the job finishes.

## What it does

It listens for GitHub `workflow_job` webhooks. When a job is queued on a runner
label it owns, it mints a one-shot JIT runner config, boots a Brev instance with
that config baked into its startup script, and deletes the instance once the
job **actually assigned to that runner** completes.

```
workflow_job: queued ──> generate-jitconfig ──> brev create brev-job-<id>
                                                        │
                                          runner registers, job runs
                                                        │
workflow_job: completed ──> runner_name ──> brev delete <assigned runner>
```

One instance per job. Jobs pay the full boot time, which is minutes — this is
not a warm pool. Cleanup permanently deletes the workspace and its associated
volumes; do not store anything there that needs to survive the job.

## How it works

The job ID in `brev-job-<id>` identifies the **request for capacity**, not the
job that GitHub will assign. For example, two queued jobs A and B with the same
labels can run on each other's instances. Completing A must clean up A's
assigned runner, not necessarily `brev-job-A`.

| Webhook | Behavior |
|---|---|
| `queued` | For matching labels, durably queue provisioning before returning `202`. Duplicate deliveries do not create more work. |
| `in_progress` | Record the assignment when the job runs on a managed runner; return `204`. |
| `completed` | Record completion before returning `204`. Schedule cleanup of the actual managed runner, if any. |
| `waiting` | Ignore (`204`); the job is not ready for a runner. |

Four workers take provisioning requests from SQLite. Waiting requests survive
a restart and do not consume a boot budget. Cleanup runs independently, so a
backlog of slow creates does not hold up deletion. Every five minutes a sweep
checks Brev inventory against stored launches and GitHub state to repair missed
notifications. A failed inventory is not evidence that a workspace is gone.

## Requirements

- [pixi](https://pixi.sh) for the Go toolchain (or any Go ≥ 1.27.4)
- The `brev` CLI, plus a Brev API key in the environment as `BREV_API_KEY`.
  Every `brev` invocation inherits it, so no `brev login` is needed. Without
  one, the CLI's stored login is used and a warning is logged at startup.
- A GitHub token with, at minimum:
  - **Administration: write** (repository) — to generate JIT configs and inspect runners
  - **Actions: write** — to read workflow jobs and cancel runs
  - **Checks: write** — to report provisioning failures
- A URL GitHub can reach, to deliver webhooks to

## Usage

```sh
pixi run go run . \
  -secret "$GITHUB_WEBHOOK_SECRET" \
  -token  "$GITHUB_TOKEN" \
  -label  brev \
  -type   g5.xlarge
# BREV_API_KEY is read from the environment, not passed as a flag.
```

| flag | default | meaning |
|---|---|---|
| `-addr` | `:8080` | listen address |
| `-secret` | `$GITHUB_WEBHOOK_SECRET` | webhook secret; required |
| `-token` | `$GITHUB_TOKEN` | GitHub API token |
| `-label` | `brev` | only jobs with this runner label get an instance |
| `-type` | `g5.xlarge` | Brev instance type(s), comma separated for fallback |
| `-max-lifetime` | `24h` | delete each VM after this long, even if its job is still running (e.g. `12h`; minimum `1s`) |
| `-db` | `brev-scaleset.db` | SQLite state file |

The webhook endpoint is `POST /webhook`.

Use `-db` to choose a different path. Keep that path and its contents across
restarts.

## Setup

### 1. Point a webhook at it

On the repository or organization, add a webhook:

- **Payload URL** — `https://your-host/webhook`
- **Content type** — `application/json`
- **Secret** — the same value as `-secret`
- **Events** — *Workflow jobs* only

### 2. Label your jobs

A job only gets an instance if its `runs-on` includes the configured label.
Without this filter every `ubuntu-latest` job in the repo would get one.

```yaml
jobs:
  test:
    runs-on: [self-hosted, linux, brev]
    steps:
      - uses: actions/checkout@v4
      - run: make test
```

The runner advertises the job's labels. Any eligible job in the repository can
claim it; GitHub does not reserve the runner for its namesake.

## Docker

```sh
container build -t briefly .   # or: docker build -t briefly .
```

Multi-stage, built on the [pixi image](https://github.com/prefix-dev/pixi-docker).
The build stage uses the `default` environment for the Go toolchain; the runtime
stage copies only `prod`, which holds brev alone. That split is the point: Go is
271MB of the default environment's 316MB, and `prod` is 36MB.

The runtime entrypoint is pixi's `shell-hook`, which activates `prod` so `brev`
is on `PATH` for the service to exec. The environment has to stay at
`/app/.pixi/envs/prod`, because the hook hardcodes that prefix.

`GITHUB_WEBHOOK_SECRET`, `GITHUB_TOKEN` and `BREV_API_KEY` all come from the
environment, so the default command needs no flags beyond the database path:

```sh
container run -p 8080:8080 \
  -e GITHUB_WEBHOOK_SECRET=... \
  -e GITHUB_TOKEN=... \
  -e BREV_API_KEY=... \
  -v brev-state:/data \
  briefly /app/briefly -db /data/brev-scaleset.db
```

That volume is not optional: without it the state file lives in the container's
writable layer and is lost on every deploy, which is exactly the restart case the
`prod`-less state file is meant to survive. See [Persistence](#persistence).

## Failure handling

Briefly requests cancellation only for demand GitHub still reports as queued.
It checks after a failed launch, when a known non-busy runner misses its boot
budget, or when an old launch never appeared in a complete Brev inventory.
Cancelling demand and deleting a runner are **separate decisions**: failure of
the original job is not evidence that its namesake VM can be deleted.

Immediately before each job's launch, Briefly reads `brev search --json` and
sets `brev create --timeout` to **twice `boot_time_seconds`** for the requested
instance type. For example,
`g5.xlarge` advertising 420 seconds gets an 840-second (14-minute) timeout.
Missing, invalid, or unavailable estimates fall back to 10 minutes.

For comma-separated fallback types, the CLI uses a single per-attempt timeout,
so Briefly uses twice the slowest requested type's estimate (or the 10-minute
fallback for a type without an estimate). The overall provisioning budget
allows one attempt per requested type. Before launching, Briefly saves that
budget and the provisioning start time in SQLite. Both reconciliation and
stale-record cleanup use the saved values: restarting the service or changing
Brev's estimates does not change an existing job's deadline. Waiting for a
provisioning slot or the search result does not consume the boot budget.

Cancelling is the only way to clear such a job. Its status belongs to the
runner, so there is no API to fail it directly, and no runner will ever arrive
to move it — it would sit queued forever. A `timed_out` check run on the commit
records why.

**Cancelling a run cancels its sibling jobs too.** That is accepted here: a run
with one stuck job is not going to finish on its own. If your workflows put
unrelated jobs in the same run, this is the behaviour to reconsider.

## Maximum VM lifetime

Briefly saves a deletion deadline before each launch. The clock starts after
queueing and boot-estimate lookup; changing `-max-lifetime` only affects new
launches. Normal completion can delete a VM sooner. At the deadline the cleanup
worker deletes it even if GitHub is unreachable or a job is still running.

Brev does not enforce this deadline. Briefly retries failed deletions and checks
for overdue VMs immediately at startup. Actual deletion can be delayed by cleanup
backlog, outages, or time spent with Briefly offline; the VM can still bill until
Brev deletes it.

## Persistence

The SQLite file holds pending demand separately from launched instances. It
also records actual runner assignments so redeliveries and restarts do not
reverse a completion. Keep the database on persistent storage and run a single
service process against it. One integer job ID is retained per closed request
to suppress redeliveries. A database with the pre-release schema is rejected
at startup, never silently rewritten. Account for any old workspaces before
starting with a new database.

**On fly.io this needs a volume.** Machine root filesystems are ephemeral, so
without one the database is lost on every deploy and the restart protection
does nothing. Volumes are pinned to a single machine and region, which is fine
here: a webhook receiver that provisions per delivery wants one instance
anyway, since two would each dedup deliveries independently and race to create
the same runner.

## Limitations

- **A missed `queued` webhook is not recovered.** The sweep handles finished
  jobs, not missing ones. The job sits visibly queued.
- **A `brev create` that fails after the instance exists leaves the record in
  place** until the sweep finds and deletes the instance, or drops the record
  after twice the provisioning budget if nothing was ever created. Both are
  intentional: the two cases are indistinguishable from here, and keeping the
  record is what lets the sweep clean up an orphan.
- **Ambiguous runners are left alone.** A registered idle/offline runner may
  still pick up another job. Without evidence of an actual job completing or a
  known JIT registration disappearing, Briefly leaves the VM running until
  its maximum lifetime expires.
- **Launch is not transactional across services.** After a restart, waiting
  requests resume; a launch already handed off to GitHub/Brev is reconciled,
  not blindly repeated. A run-status check and GitHub's cancellation request
  are also separate operations, not an atomic guarantee.
- **Only `linux-x64` runners.** The startup script fetches the `linux-x64`
  actions-runner build unconditionally.
- **Runner group is hardcoded** to `1` (Default), and the runner version to
  `2.338.2`.
- **No warm pool.** Every job waits for an instance to boot.

## Development

```sh
pixi run go build ./...
pixi run go vet ./...
pixi run test        # pixi task: go test ./...
pixi run go test -race ./...
```
