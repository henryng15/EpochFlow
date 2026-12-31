# Operations

## Purpose

How to run the EpochFlow binaries locally, what their flags mean, and how to
tell whether recovery is working.

## Prerequisites

A build (`cmake --preset dev && cmake --build --preset dev`; binaries in
`build/bin/`), or only Docker for the Compose deployment.

| Preset | Directory | Use |
| --- | --- | --- |
| `dev` | `build/` | Debug build for development and tests |
| `release` | `build-release/` | Optimized (`-O3 -DNDEBUG`) build; use it for every benchmark |
| `tsan` | `build-tsan/` | ThreadSanitizer unit tests |

`cmake --preset release && cmake --build --preset release`, then
`ctest --preset release` runs the full suite on the optimized binaries.

## Steps

Start PostgreSQL (the disposable test database works for local use), a
coordinator, two workers, and submit jobs (separate terminals, or background
them):

```bash
scripts/test-db.sh up
build/bin/epochflow-coordinator --lease-ms=3000 --dsn="$(scripts/test-db.sh dsn)"
build/bin/epochflow-worker --worker-id=w1 --work-ms=500
build/bin/epochflow-worker --worker-id=w2 --work-ms=500

ids=$(build/bin/epochflowctl submit --payload=hello --count=10)
build/bin/epochflowctl wait $ids
build/bin/epochflowctl get 1
```

The schema is the DSN's `search_path` (default `public`); to keep several
deployments in one database, add `options='-csearch_path=NAME'` and create the
schema first. Migrations run at every start and are no-ops when current.

To watch recovery, start a slow worker (`--work-ms=30000`), let it acquire a
job, `kill -9` it, and start another worker: within one lease plus one reclaim
interval the coordinator logs `reclaimed 1 expired lease(s)` and the job runs
again with `generation=2`.

### Process isolation

```bash
build/bin/epochflow-worker --worker-id=w1 --isolation=process
```

Each job then runs in its own `epochflow-task` process, which the worker kills
when the lease is lost. It contains crashes, leaks and hangs; it is not a
sandbox. Deploy `epochflow-worker` and `epochflow-task` from the same build, in
the same directory (or set `--task-binary`); the image ships both. No migration
and no coordinator change are needed, and both kinds of worker can run side by
side. Upgrade: install both binaries, then restart the worker. Roll back with
`--isolation=thread`. Measured, process mode adds 3 to 4 ms per job (zero-work
throughput 0.50 to 0.61 of thread mode) and recovers a task crash in 11 to 13 ms
at p95 against about 1 to 10 s. `thread` stays the default: the benchmark gate
was not met, because a frozen worker's task is reaped only after it resumes
(AC-B6); see the [Phase B report](benchmarks/phase-b/report.md).

A first `SIGINT` or `SIGTERM` lets the running job finish. A second cancels its
task (`SIGTERM`, then `SIGKILL` after the grace): the attempt is reported as a
retryable failure, or `UNKNOWN` with an unconfirmed external operation, and the
worker exits 0. A further signal while a grace is running, or a second one while
a grace from a lost lease, a task timeout, a finished task or a task that closed
its channel is running, kills the task at once.
`SIGSTOP` and `SIGCONT` do not disturb the wait for signals. A worker in thread
mode ignores further signals.

#### Task limits

Both limits are off by default and need `--isolation=process`.

- `--task-timeout-ms` starts when the task is given its job. At the deadline the
  task gets `SIGTERM`, and `SIGKILL` after `--task-kill-grace-ms`. A success
  that arrives within the grace still counts; otherwise the attempt is a
  retryable failure `task cancelled: timeout` (`UNKNOWN` with an unconfirmed
  external operation). Set it well above the longest healthy job: a timeout
  costs an attempt.
- `--task-memory-mb` limits the **address space**, not resident memory: the
  binary and libraries, thread stacks, allocator arenas and data all count. An
  allocation beyond it fails; the kernel does not kill the task. For `train`,
  allow at least **twice the state size plus 256 MiB** (a 256 MiB state: 768);
  a save and a resume of 64, 128 and 256 MiB states fit under that rule on the
  dev build. Because the failure is an ordinary allocation error, it ends as
  whatever the code does with it: a failed result (`std::bad_alloc`), `SIGABRT`
  or `SIGSEGV`. For `train`, a failure while loading checkpoints is a retryable
  failure after `--artifact-failure-backoff-ms`, and one while saving skips that
  checkpoint and continues. The worker logs the limit and the peak resident
  memory beside each task's end, without claiming the limit was the cause. The
  limit is incompatible with sanitizer builds. Descendants of a task inherit it,
  each with its own address space. A bound on resident memory needs cgroups,
  which EpochFlow does not set up.

### Docker Compose

`docker-compose.yml` runs PostgreSQL 16 (named volume `pgdata`), one
coordinator (3 s lease, published on `127.0.0.1:15051`), and three workers
(`--work-ms=150 --work-after-effect-ms=100`). The coordinator and workers share
the named volume `artifacts`, mounted at `/var/lib/epochflow/artifacts` and
passed as `--blob-dir`. The image (`Dockerfile`) is built
once from the same apt packages as local development; it also contains `psql`
and the invariant checker at `/usr/local/share/epochflow/check-invariants.sql`.

```bash
docker compose up -d --build --wait
docker compose run --rm ctl submit --payload="task=payment;account=a;amount_cents=100" --count=5
docker compose run --rm ctl get 1
docker compose logs -f coordinator
docker compose up -d --scale worker=5        # more workers
docker compose down -v                       # remove everything, including data
```

`scripts/demo-docker.sh [--jobs N] [--down]` does the above and then kills one
worker container, freezes another with `docker pause` for longer than the
lease, waits for every job, runs the invariant checker, and prints a summary
(exit status 1 on any violation). The credentials are demo values.

**Startup order.** A worker with `--blob-dir` exits unless the directory is
initialized, so the coordinator has a healthcheck for the marker file
`epochflow-blobstore` and the workers wait for it (`condition:
service_healthy`). The ordering applies when Compose starts the services;
`restart: unless-stopped` covers a worker that exits later.

**Volumes.** The marker ties `artifacts` to the database in `pgdata`. Remove
both together (`docker compose down -v`): a new `pgdata` with the old
`artifacts` makes the coordinator exit with `blob store ... belongs to ...`.
A deployment created before the `artifacts` volume keeps its `pgdata` and gets
an empty volume.

#### Resume demo

Kill the container of a worker that is running a train job; another worker
resumes it from the last checkpoint. The first job is the reference: the same
computation without interruption and without checkpoints.

```bash
docker compose up -d --build --wait
ctl() { docker compose run --rm --no-deps -T ctl "$@"; }
train="task=train;steps=2000;state_mib=16;seed=7"

ref=$(ctl submit --payload="$train")
ctl wait "$ref" --timeout-ms=300000
ctl get "$ref" | grep '^result='

id=$(ctl submit --payload="$train;checkpoint_every=50")
ctl get "$id" | grep -E '^(state|progress_step|worker_id)='   # repeat until progress_step is set
worker=$(ctl get "$id" | sed -n 's/^worker_id=//p')
docker kill "${worker%-*}"                  # worker ids are CONTAINER-PID
ctl wait "$id" --timeout-ms=300000
ctl get "$id" | grep -E '^(attempts|result)='
docker compose logs worker | grep "job=$id "
docker compose up -d                        # start the killed worker again
```

Expected: `attempts=2`, a log line `resumed from step=N` with N above 0 from a
different worker, and the reference `result`. If `worker` is empty, the job
finished before the kill; submit it again with more `steps`.

Recorded run (2026-12-27, the reference laptop, image built from this change):
the worker was killed when `progress_step` was
350 or slightly later; the second worker logged `resumed from step=400` and
completed on attempt 2; both results were
`train_digest=886d51c2b2989f378c4218581589a26b669a923473716e219099c8d12375ed9e;steps=2000`.

### Benchmark database

Benchmarks run against `docker-compose.bench.yml`: PostgreSQL 16 on a
persistent named volume with the default durability settings (`fsync`,
`synchronous_commit`, `full_page_writes` on), so every commit pays a real WAL
flush. The test database (`scripts/test-db.sh`) keeps its data in tmpfs, where
a flush costs nothing; it is right for tests and wrong for performance numbers.

```bash
scripts/bench-db.sh up         # port 15433; data survives `down`
scripts/bench-db.sh settings   # durability settings in effect
scripts/bench-db.sh fsync      # pg_test_fsync on the data volume
scripts/bench-db.sh destroy    # stop and delete the volume
```

On the reference laptop (Docker Desktop, WSL2) the volume is ext4 on a virtual
disk: `fdatasync` takes about 0.4 ms, against 0 on tmpfs
([measurements](benchmarks/stage-0/e4-diagnostic/round-trip-and-fsync.txt)).

### Benchmark

`scripts/bench.py` runs payments while killing (SIGKILL, then restart) or
freezing (SIGSTOP for 1.5 leases, then SIGCONT) a random worker on a schedule
pre-drawn from `--seed` (an event is skipped only if its worker is already
frozen, so every worker can be down at once briefly, and a one-worker run
still sees chaos), and reports throughput, recovery latency (chaos event
to the next attempt of each interrupted job) p50/p95/max, retries, stale
requests rejected, effects deduplicated, ledger entries, duplicate entries,
overcharge, and invariant violations.

With `--isolation=process` a share of the events instead SIGKILLs the task of a
worker that is running a job (skipped otherwise), and a freeze stops the worker
and its task group, resuming the group first. The instants and the workers are
those of the same seed in thread mode. A killed task's attempt is re-queued, so
it counts as a retry, not in recovery latency.

```bash
scripts/bench.py --bin build/bin --dsn "$(scripts/test-db.sh dsn)" --mode compare
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--mode` | `compare` | `epochflow`, `naive` (per-attempt operation ids), or both |
| `--jobs`, `--workers` | 200, 3 | Workload size |
| `--lease-ms`, `--reclaim-ms` | 1000, 100 | Coordinator timing |
| `--work-ms`, `--work-after-effect-ms` | 30, 30 | Simulated work before and after each effect |
| `--chaos-interval-ms`, `--kill-ratio` | 500, 0.6 | Mean time between events; share of kills |
| `--isolation`, `--task-kill-ratio` | `thread`, 0.25 | Where jobs run; share of events, 0 to 1, that kill a task (refused in thread mode) |
| `--seed` | 1 | Chaos schedule |
| `--json PATH` | none | Also write settings and results as JSON |
| `--check` | off | Exit 1 unless the EpochFlow run completed every job with no duplicate, overcharge, or violation |

Each run uses its own schema and removes it afterwards. Recovery latency uses
the host clock for chaos events and the database clock for attempt starts;
both must be the same machine's clock (true for local Docker).

### Benchmark matrix

`scripts/bench_matrix.py` repeats `bench.py` over seeds, worker counts, and job
counts. Each cell runs every seed in both modes back to back, so every pair
shares a job set and chaos schedule. `run --isolation=process` runs the whole
matrix with task processes (use a separate `--out`; `--task-kill-ratio` is
passed on, and every row records its `isolation`). `run` appends one JSON object per run to
`OUT/raw.jsonl`, records the machine, PostgreSQL version, git commit, settings,
and command in `OUT/environment.json`, and can be stopped and rerun: recorded
runs are skipped and failed runs retried. It waits while less than 1 GiB of
memory is available. `aggregate` writes `OUT/summary.md` (median, p95, minimum,
maximum per cell and mode; recovery latency pools every event).

- `--exclude W:J` removes a cell from the main grid; `--stress W:J:SEEDS` runs a
  cell with its own seeds as a stress test, reported run by run and never mixed
  into the main statistics. The coverage table lists every planned cell.
- Rerunning with a different design is allowed: completed runs are kept, and
  each design is appended to `revisions` in `environment.json`.

The Phase 2 matrix (about 1.5 hours on the reference laptop; one-worker cells
dominate):

```bash
scripts/bench_matrix.py run --bin build/bin --dsn "$(scripts/test-db.sh dsn)" \
    --out docs/benchmarks/phase-2 --seeds 1-20 --workers 1,3,6 --jobs 200,1000 \
    --exclude 1:1000 --stress 1:1000:1-3
scripts/bench_matrix.py aggregate --out docs/benchmarks/phase-2
```

Do not build or run other heavy work meanwhile: it changes the numbers.

### Phase A benchmark

`scripts/bench_phase_a.py` runs the experiments of the
[Phase A methodology](benchmarks/phase-a/methodology.md). Each run uses a fresh
schema and artifact directory, waits for a quiet host, and appends one row to
`OUT/<experiment>/raw.jsonl`; rerunning a command runs only what has no
completed row (errored runs are retried). After each experiment it writes
`OUT/<experiment>/summary.md` and `OUT/summary.md`, whose first table holds the
acceptance criteria. It stops with exit status 1 at a blocking result (digest
mismatch, invariant violation, duplicate effect, dangling reference).

Prepare once: the benchmark database, the Release build, and for E-A0 the
baseline build of commit `e077807` in its own worktree (amendment 1 of the
methodology):

```bash
scripts/bench-db.sh up
cmake --preset release && cmake --build --preset release -j6
git worktree add ../epochflow-baseline e077807
(cd ../epochflow-baseline && cmake --preset release && cmake --build --preset release -j6)
```

Then one command per experiment:

```bash
# E-A0: capacity without checkpointing, against the baseline
scripts/bench_phase_a.py run --experiment e-a0 --bin build-release/bin --baseline-bin ../epochflow-baseline/build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-a
# E-A1: overhead against checkpoint interval and state size
scripts/bench_phase_a.py run --experiment e-a1 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-a
# E-A2: recovery after one SIGKILL
scripts/bench_phase_a.py run --experiment e-a2 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-a
# E-A3: goodput under periodic SIGKILL
scripts/bench_phase_a.py run --experiment e-a3 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-a
# E-A4: correctness under faults
scripts/bench_phase_a.py run --experiment e-a4 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-a
```

- `--artifact-root` (default `bench-artifacts` in the build tree) holds the
  per-run artifact directories; it must not be on tmpfs.
- `--pg-container` leaves PostgreSQL's CPU out of the host-busy flag; without
  it the database counts as another process and runs are over-flagged.
- `--reps` overrides the repetitions; `--smoke` shrinks every experiment to
  seconds to check the harness (its numbers mean nothing).
- A result directory only accepts runs with the same parameters, seed, build
  type, and database. Change any of them with a new `--out`.
- Calibration (`calibration.json`, step time per state size) and reference
  digests (`references.json`) are measured once per directory. Delete the whole
  directory, not these files, to start over after changing binaries.
- `aggregate --out docs/benchmarks/phase-a` rewrites the summaries from the raw
  rows.

Do not build or run other heavy work meanwhile. E-A1 to E-A3 take hours.
Results are in the [Phase A summary](benchmarks/phase-a/summary.md).

### Phase B benchmark

`scripts/bench_phase_b.py` runs the experiments of the
[Phase B methodology](benchmarks/phase-b/methodology.md). It behaves like the
Phase A harness: fresh schema per run, quiet-host wait, one row per run in
`OUT/<experiment>/raw.jsonl`, resume by rerunning, and summaries whose first
table holds AC-B1 to AC-B12, each `met`, `not met`, or `inconclusive`, followed
by the default-mode gate. It stops with exit status 1 at a blocking result
(invariant violation, duplicate effect, extra charge, wrong result, dangling
reference, surviving task process).

See the size of a run first; this starts nothing:

```bash
scripts/bench_phase_b.py plan
```

Prepare once. E-B0 needs a build of `763a000`, the last commit of `main` before Phase B code,
in its own worktree:

```bash
scripts/bench-db.sh up
cmake --preset release && cmake --build --preset release -j6
git worktree add ../epochflow-baseline 763a000
(cd ../epochflow-baseline && cmake --preset release && cmake --build --preset release -j6)
```

`docs/benchmarks/phase-b/run-phase-b.sh` runs every experiment in order. Or one
command per experiment:

```bash
# E-B0: thread mode against the pre-Phase-B build
scripts/bench_phase_b.py run --experiment e-b0 --bin build-release/bin --baseline-bin ../epochflow-baseline/build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B1: crash recovery latency
scripts/bench_phase_b.py run --experiment e-b1 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B2a: per-job cost, zero work
scripts/bench_phase_b.py run --experiment e-b2a --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B2b: per-job cost, 100 ms of work
scripts/bench_phase_b.py run --experiment e-b2b --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B2c: cost for train
scripts/bench_phase_b.py run --experiment e-b2c --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B3: resource use and leaks
scripts/bench_phase_b.py run --experiment e-b3 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B4: cancellation latency
scripts/bench_phase_b.py run --experiment e-b4 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B5: limit enforcement
scripts/bench_phase_b.py run --experiment e-b5 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B6: fault matrix
scripts/bench_phase_b.py run --experiment e-b6 --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
# E-B6: chaos matrix in both isolation modes
scripts/bench_phase_b.py run --experiment e-b6-chaos --bin build-release/bin --dsn "$(scripts/bench-db.sh dsn)" --pg-container epochflow-bench-postgres-1 --out docs/benchmarks/phase-b
```

- E-B4 to E-B6 also need `epochflow_fixture_task` from the same build
  (`--fixture-task`, default `tests/` beside `--bin`).
- `--artifact-root`, `--pg-container`, `--smoke`, and `aggregate` are as for
  the Phase A benchmark. Without `--pg-container` the CPU per job is not
  reported.
- `--reps` and `--order-seed` are accepted only with `--smoke`. A resume is
  refused if the commit, binaries, PostgreSQL version, durability, or settings
  differ from `environment.json`, which keeps what was first recorded.
- A run that misses an outcome (a timeout, say) is recorded as failed and is not
  retried. A run that fails in the harness or its infrastructure is retried on
  the next resume. Every such attempt, and a line of `raw.jsonl` torn by a crash,
  is listed with an id in the summaries, and its experiment meets no criterion
  until `OUT/<experiment>/explanations.json` explains it:
  `{"<id>": "what happened"}`, then `aggregate`. The torn line is moved to
  `raw.jsonl.torn`.
- Do not build or run other heavy work meanwhile.

### Configuration

| Binary | Flag | Default | Meaning |
| --- | --- | --- | --- |
| coordinator | `--listen` | `127.0.0.1:50051` | Serve address; port 0 picks a free port |
| coordinator | `--lease-ms` | 10000 | Lease granted per acquire/renewal |
| coordinator | `--reclaim-interval-ms` | 1000 | Expired-lease recovery period |
| coordinator | `--dsn` | none | PostgreSQL connection string; migrates at startup. Without it, state is in memory only |
| coordinator | `--db-pool-size` | 4 | PostgreSQL connections |
| coordinator | `--blob-dir` | none | Existing artifact directory; enables `CommitCheckpoint` (without it, `UNIMPLEMENTED`). With `--dsn` it requires the artifact lock |
| coordinator | `--blob-gc-interval-ms` | 60000 | Artifact garbage collection period. This and the two flags below need `--blob-dir`; without it the coordinator exits 2 |
| coordinator | `--blob-gc-grace-ms` | 120000 | Minimum age of a deletable artifact file; below 30000 the coordinator refuses to start (exit 2) |
| coordinator | `--test-only-allow-short-gc-grace` | off | Permits a shorter grace, for race tests; unsafe otherwise |
| worker | `--coordinator` | `127.0.0.1:50051` | Coordinator address |
| worker | `--worker-id` | `HOST-PID` | Identity in job records and logs |
| worker | `--isolation` | `thread` | `thread` runs tasks in the worker; `process` runs each in an `epochflow-task` process (see "Process isolation") |
| worker | `--task-binary` | `epochflow-task` next to the worker | Task executable. This and the other `--task-*` flags need `--isolation=process` |
| worker | `--task-kill-grace-ms` | 1000 | `SIGTERM` (or the task's result) to `SIGKILL` of its process group |
| worker | `--task-reap-timeout-ms` | 60000 | A killed task not reaped by then: the worker exits without reporting |
| worker | `--task-timeout-ms` | 0 (none) | Wall clock from `TaskStart`; a task still running then is cancelled like on a second signal, and reported as `task cancelled: timeout` |
| worker | `--task-memory-mb` | 0 (none) | `RLIMIT_AS` of each task in MiB, at least 256; see "Task limits" |
| worker | `--work-ms` | 0 | Simulated processing time per job, before its side effect |
| worker | `--work-after-effect-ms` | 0 | Simulated processing after a side effect, before reporting |
| worker | `--provider-log` | none | File acting as the external provider; required for `task=external` jobs |
| worker | `--log-steps` | off | Log a line after every `task=train` step; used by the Phase A benchmark |
| worker | `--fault` | none | Test only: inject one failure (see `epochflow-worker --help` and the table below) |
| worker | `--fault-skip` | 0 | Test only: saves (commits, for the `*-commit` faults) left untouched before a checkpoint fault, or renewals before `lose-lease` and `drop-renewals` |
| worker | `--fault-count` | 1 | Test only: length of the `disk-full` and `reserve-reached` window, in saves |
| worker | `--blob-dir` | none | Artifact directory shared with the coordinator; `task=train` saves and loads checkpoints there; checked at startup. Without it nothing is saved, and a job that has checkpoints fails |
| worker | `--blob-reserve-bytes` | 1073741824 | Free space a checkpoint write must leave on that filesystem |
| worker | `--artifact-failure-backoff-ms` | 5000 | Pause after checkpoints could not be loaded, before reporting and again before the next job. With `--isolation=process` the same wait precedes the report of a worker-local fault, after which the worker exits; there it also caps the failure backoff a task asks for |
| worker | `--rpc-timeout-ms` | 5000 | Deadline per RPC. With `--isolation=process` `RenewLease` gets at most a third of the lease, and a slower renewal counts as lost |
| worker | `--idle-backoff-ms` | 200 | Wait when no job is available |
| epochflowctl | `--coordinator` | `127.0.0.1:50051` | Coordinator address |
| `epochflowctl submit` | `--max-attempts` | 0 | Attempts allowed; 0 = coordinator default (3) |
| `epochflowctl submit` | `--stall-limit` | 0 | Attempts in a row that may end without new checkpoint progress; 0 = `max_attempts` |

With `--isolation=process` the faults around a task's effect, save or commit
(`crash-after-effect`, `pause-before-effect`, `external-timeout`,
`crash-mid-put`, `crash-before-commit`, `crash-after-commit`,
`pause-before-commit`, `disk-full`, `reserve-reached`) act in the task process:
a crash kills the task, not the worker, and a pause stops both (resume the task
first). Only the worker's first task carries the fault, so `--fault-skip` and
`--fault-count` count within it. The other faults act in the worker as before.

Lease and process faults of the worker (test and benchmark only). The renewals
that `lose-lease` and `drop-renewals` skip are counted across all jobs of the
worker process:

| `--fault` | Effect |
| --- | --- |
| `lose-lease` | After `--fault-skip` renewals, one `RenewLease` is answered stale without being sent; the job and generation are logged |
| `drop-renewals` | The same, but the renewal fails as a transport error would. Either way the worker renews that job no more, so the coordinator really reclaims it |
| `worker-crash-after-effect` | Needs `--isolation=process`: after its side effect the task SIGKILLs the worker, then itself |

Checkpoint faults of the worker (test and benchmark only). All need
`--blob-dir`; the worker refuses to start without it. Saves and commits are
counted per process. Each crash or pause fires once.

| `--fault` | Effect |
| --- | --- |
| `crash-mid-put` | SIGKILL after the first 1 MiB of a blob is written; only blobs over 1 MiB (`state_mib` 1 or more) reach the point |
| `crash-before-commit` | SIGKILL with the blob durable, before `CommitCheckpoint` is sent |
| `crash-after-commit` | SIGKILL right after a commit is accepted |
| `pause-before-commit` | SIGSTOP before `CommitCheckpoint` is sent; resume with SIGCONT |
| `disk-full` | `--fault-count` saves fail with an injected `ENOSPC` |
| `reserve-reached` | `--fault-count` saves see no free space and write nothing |
| `checkpoint-over-charge` | As `lose-confirm` for an external job, and also tries to commit a checkpoint while the charge is unresolved (I13); ignores `--fault-skip` |

All binaries take `--help`. Exit status: 0 success, 1 runtime failure, 2 usage
error.

**Choosing timings:** a crashed worker's job restarts after at most
`lease + reclaim-interval`. A worker waits `lease / 3` between renewals and a
renewal can take up to `rpc-timeout`, so it lands in time only if
`lease / 3 + rpc-timeout < lease`, that is `--rpc-timeout-ms` below two thirds
of `--lease-ms` (the defaults, 5000 and 10000, satisfy this). Leave headroom
for slow networks.

### Why a job stopped

`epochflowctl get JOB_ID` prints `attempts`, `max_attempts`, `stall_limit`,
`stalled_attempts`, and `progress_step` (empty if nothing was checkpointed). A
job stopped by the stall limit while it still had attempts says `stall limit
reached, attempts without progress: N` in `error`, after the failure reason or
`lease expired`.
To give long jobs room for interruptions, submit a larger `--max-attempts` with
a small `--stall-limit`. Only `task=train` with `checkpoint_every > 0` commits
checkpoints, so for every other task each interrupted attempt counts as stalled.

### Artifact free-space reserve

The artifact store refuses a write that would leave less than its reserve free,
1 GiB by default, and reports it as no space. The reserve is checked per writer,
so it must also cover concurrent writes. Keep the artifact directory on a
filesystem separate from PostgreSQL's: a full shared disk can make PostgreSQL
PANIC on WAL `ENOSPC`. In the Compose demo the `artifacts` and `pgdata` volumes
share one Docker disk.

If the marker file `epochflow-blobstore` is lost while blobs remain,
initialization refuses the directory. Restore the marker (it holds the store
identity, byte for byte) or empty the directory; emptying it discards the
checkpoints.

The coordinator initializes the directory (`--blob-dir`); workers given the same
directory write checkpoint blobs into it, each leaving `--blob-reserve-bytes`
free. Only the coordinator deletes them
([garbage collection](#artifact-garbage-collection)).

Before its first job a worker with `--blob-dir` checks that the directory holds
the marker, that its shards are on one device with `tmp/`, and that it can
create and remove a file in `tmp/`; otherwise it exits with status 1 and
`error: --blob-dir: ...`. It does not check the store identity. The coordinator
must therefore have initialized the directory first.

### Artifact garbage collection

With `--blob-dir`, the coordinator runs a cycle every `--blob-gc-interval-ms`,
the first one interval after start. It removes the checkpoint rows of
`COMPLETED` and `FAILED` jobs, then the blobs that are older than the grace and
named by no row, then temp files (`tmp/put-*`) older than the grace. Other files
are left alone.

**File age** is the coordinator's `CLOCK_REALTIME` minus the file's mtime, which
the kernel (or NFS server) that stored the writer's bytes stamped. Keep those
clocks synchronized: a writer's clock running behind the coordinator's comes out
of the grace, and a file dated in the future is not collected until that time
plus the grace. Files dated more than the grace ahead are logged.

- **The grace is a safety margin.** A commit whose outcome was ambiguous
  (database connection lost during `COMMIT`, coordinator crash) can reach the
  database after the gate is gone; only the blob's age protects it then. A
  commit delayed beyond the grace can leave a row without a blob, which
  verification on load catches. It also bounds how long a `Put` may take: a
  slower one loses its temp file and fails at rename with `ENOENT`, so keep the
  grace well above the longest write.
- **One coordinator, one directory per database schema.** Only the holder of the
  artifact lock collects. Two schemas, or a physical copy of the cluster,
  sharing a directory would delete each other's blobs.
- **GC goes first, for a bounded time.** A cycle with something to delete makes
  new commits wait while it waits for those in flight, at most 10 s; if they do
  not finish it keeps the blobs until the next cycle and lets the queued commits
  go on. The 10 s are measured on `CLOCK_REALTIME`, so setting the clock back
  during the wait lengthens it by as much.
- **Commits wait while it collects**, so that part is capped: the reference query
  fails after 5 s (`statement_timeout`; the cycle deletes nothing), and unlinking
  stops after 1 s, leaving the rest to the next cycle. A single file system call
  that hangs is not bounded.
- **A lost lock session** stops deletion: a cycle without the lock, or whose
  session changed during the reference query, deletes no blob, and the session is
  checked again every 32 unlinks. The cycle also checks it on an idle
  coordinator.

Each cycle logs `blob gc: pruned=N deleted_blobs=N deleted_temps=N skipped=N
deferred=N`, where `skipped` counts old files that changed or vanished before
their unlink or could not be removed, and `deferred` the blob candidates left
for the next cycle by the 1 s cap; `stopped short: <reason>` follows when it
gave up. Other lines: `blob gc: listing incomplete: ...`, `blob gc: unlink ...`,
`blob gc: N file(s) dated more than the grace in the future ...`, `blob gc
failed: ...` (retried next cycle).

### Artifact lock and store identity

With `--dsn` and `--blob-dir`, the coordinator takes the session advisory lock
`(1162234945, hashtext(current_schema()))` on its own connection, outside the
pool (so it needs one connection more than `--db-pool-size`). One coordinator per
schema can hold it: a second one with `--blob-dir` exits with status 1 and
`cannot take the artifact lock`. Coordinators without `--blob-dir` need no lock.
To see the holder:

```sql
SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted AND classid = 1162234945;
```

The marker is created with a hard link, so the artifact directory's filesystem
must support hard links.

The marker of the directory holds
`system_identifier=... database=... schema=...`. The first start writes it; later
starts refuse a directory with another identity (`belongs to`). Without `--dsn`
the identity is random per process, so every start needs a new directory.

**Connection requirements.** The DSN must reach PostgreSQL directly or through
a session-mode pooler. PgBouncer transaction or statement pooling does not keep
a session, so the advisory lock would not stay with the coordinator. Neither
`idle_session_timeout` nor a NAT or firewall idle timeout may end the lock
session: it is idle between commits and collection cycles, the only times the
lock is checked, so meanwhile another coordinator could take it.

**Lock connection limits.** The coordinator appends these to the DSN for the
lock connection only; they override the same settings in the DSN.

| Setting | Value |
| --- | --- |
| `connect_timeout` | 5 s |
| `keepalives`, `keepalives_idle`, `keepalives_interval`, `keepalives_count` | on, 5 s, 2 s, 3 |
| `tcp_user_timeout` | 10000 ms |

A commit also waits at most 3 s for another commit's lock check, then answers
`UNAVAILABLE`, so one hung check does not stall the rest. The keepalive and
`tcp_user_timeout` limits do not apply to Unix-domain sockets, and none of them
ends a check against a server that still acknowledges TCP but never answers:
that one call hangs, commits stay `UNAVAILABLE`, and restarting the coordinator
clears it.

**Lost lock session** (server restart, terminated backend, network loss). The
coordinator checks the session with a round trip before every
`CommitCheckpoint` and in every collection cycle. A commit that finds it lost is
answered `UNAVAILABLE`; each later commit or cycle reconnects and tries the lock
again, and commits stay `UNAVAILABLE` and nothing is deleted until that
succeeds.

**Residual risks.**

- A worker pointed at another coordinator's correctly marked directory is not
  detected. Its commits get `ABORTED`; checkpoints are wasted, results stay
  correct.
- A physical copy of a database cluster (restored base backup, promoted replica)
  keeps the same identity, so a copy pointed at the original's directory is not
  detected. Garbage collection of one can delete the other's blobs
  (recomputation, not wrong results).
- The lock key is a 32-bit hash of the schema name. Two schemas of one database
  whose names collide (about 1 in 2^32 per pair) share a lock, so the second
  coordinator is refused although the directories differ. Rename one schema.
- The lock can be lost between the check and the end of a commit. Another
  coordinator could then take it; only the collection grace period protects the
  blob in that window. The collector has the same gap between two of its checks
  (invariant I11).

### Job payloads

| Payload | Effect |
| --- | --- |
| `task=payment;account=A;amount_cents=N[;op=ID]` | One ledger entry per `op` (default `job-<id>`) |
| `...;idempotency=off` | Benchmark baseline only: a fresh operation id per attempt, so retries duplicate the effect |
| `task=external;account=A;amount_cents=N[;op=ID]` | At most one provider charge per `op` |
| `task=train;steps=N;state_mib=M;seed=S[;checkpoint_every=K]` | Deterministic training-like computation, no side effect: result `train_digest=<sha256>;steps=N` |
| anything else | Echo: result `processed:<payload>` |

Use a stable `op` for anything a client might submit twice (for example an
order number): every job with that `op` and content shares one effect.

#### Train task

| Key | Valid values | Meaning |
| --- | --- | --- |
| `steps` | 1 or more, required | Number of steps |
| `state_mib` | 1 to 1024, required | Size of the weights and momentum together; the worker holds it in memory, and peaks at about twice that while saving or loading a checkpoint |
| `seed` | unsigned 64-bit, required | Seed of the random generator |
| `checkpoint_every` | 0 or more, default 0 | Steps between checkpoints; 0 saves none |

A missing or invalid value fails the job without retry. The digest is the
SHA-256 of the encoded final state and depends only on `steps`, `state_mib` and
`seed`, for the same build and CPU architecture. A worker that loses the lease
stops before the next step.

A worker with `--blob-dir` saves after every `checkpoint_every`th step except
the last. A save never fails the job: a failed write, a conflict, a coordinator
without `--blob-dir` or an unreachable coordinator (after 3 tries) is logged as
`skipped checkpoint step=N: ...`, and the total as `skipped_checkpoints=N` when
the attempt ends. A stale assignment stops the task. Without `--blob-dir` the
worker logs `running without saving checkpoints` once and runs the job.

A later attempt resumes from the newest saved checkpoint that reads back and
matches the job (`resumed from step=N`), else the older one, else step 0
(`no valid checkpoint; starting from step 0`). The result is the same as for an
uninterrupted run.

**Codec upgrade rule.** The encoded state carries a format version (currently
1). A change of that version requires upgrading all workers together, before
jobs run on the new one. A new worker reads every older version; an old worker
rejects a newer one, and once checkpoints exist it would skip such a blob and
then supersede it. A version change also changes the digest of the same
payload.

### Resolving UNKNOWN jobs

A job is `UNKNOWN` when the worker could not tell whether the external charge
happened. It stays that way until resolved:

1. Find it: `epochflowctl get JOB_ID` shows `state=UNKNOWN` and the reason in
   `error`; `SELECT job_id, error FROM jobs WHERE state = 'UNKNOWN'` lists all.
2. Check the provider's own record for the operation id (with the file
   provider: `awk -F'\t' '$1 == "OPERATION_ID"' PROVIDER_LOG`; the third
   column is the confirmation).
3. Record the decision for the job and its operation together (the operation
   id is named in the job's `error`):
   - charged: `epochflowctl reconcile JOB_ID --operation=OPERATION_ID --outcome=completed --detail=CONFIRMATION`
   - not charged: `epochflowctl reconcile JOB_ID --operation=OPERATION_ID --outcome=failed --detail="no charge at provider"`

   Both records change in one transaction. After a `completed` decision, a
   later job with the same operation id reuses `CONFIRMATION` instead of
   becoming `UNKNOWN` again. A `failed` decision is final for that id: later
   jobs reusing it fail without calling the provider, so submit a retry with a
   new `op=`. Without `--operation`, reconciliation is refused while the job
   still has an unconfirmed external operation (ADR 0006); it remains for jobs
   that have none, such as a job that was in doubt about another job's
   operation.

Do not resubmit the job to "try again" without checking: that is exactly the
double charge `UNKNOWN` exists to prevent.

### Checking invariants

```bash
psql "$DSN" -X -q -tA -F '|' -f scripts/check-invariants.sql
```

No output means every safety check passed. It is a single read-only
statement, so it sees one consistent snapshot and is safe on a live system. A
`recovery stalled` row means a `RUNNING` job's lease expired over a minute ago
and no coordinator is reclaiming.

### Logs

Each process logs one line per event to stderr, prefixed with a UTC timestamp.
Coordinator: `coordinator started store=postgres|memory`, `assigned`,
`reclaimed`, `rejected completion`, `deduplicated operation`, `rejected
operation`, `in doubt operation`, `unknown job`, `reconciled job`, store errors.
Worker: `acquired`, `reported success|failure|unknown ... status=`, `lease
lost`, `report attempt failed`, `gave up reporting`, `fault=... firing`.

A `task=train` worker also logs, each prefixed `train job=J generation=G` (the
Phase A benchmark parses them):

```text
resumed from step=S load_ms=T
no valid checkpoint; starting from step 0 load_ms=T
saved step=S bytes=B serialize_ms=T hash_ms=T put_ms=T commit_ms=T
skipped checkpoint step=S: REASON
step=S                      (only with --log-steps)
```

`load_ms` covers reading, verifying, and decoding. `put_ms` excludes
`hash_ms`, the time spent hashing while writing; `commit_ms` includes retries.

With `--isolation=process` the worker also logs, each prefixed `worker=ID`
(`N` is the task's pid). The task's own lines go to the same stream.

| Line | Meaning |
| --- | --- |
| `task pid=N started job=J generation=G` | `TaskStart` queued |
| `task pid=N: external operation started` | `BeginExternal` answered `START` |
| `task pid=N: cancelling (CAUSE); SIGTERM` | `lease lost`, `timeout` or `worker shutdown` |
| `task pid=N: still running after the grace; SIGKILL` | The grace expired (also after a result or a closed channel) |
| `task pid=N: shutdown requested again; SIGKILL` | A further signal ended the grace |
| `task pid=N: CALL not forwarded after cancellation` | `ApplyLedger` or `BeginExternal` refused as stale |
| `task pid=N: CommitCheckpoint not forwarded after lease loss` | Same, for a checkpoint |
| `task pid=N: failure backoff of X ms clamped to Y ms` | See `--artifact-failure-backoff-ms` |
| `task pid=N sent a frame after its result; ignored` | A frame after `Result` |
| `task pid=N: confirmation retry failed...` | A retried `ConfirmExternal` threw |
| `task pid=N: the supervisor failed with an external intent open` | Reported `UNKNOWN` |
| `task pid=N job=J generation=G: REASON (peak RSS M MiB, CPU T ms)` | How every attempt ended; see "Troubleshooting" |
| `task pid=N: ... not reaped in X ms; exiting` | The reap deadline passed |
| `task pid=N: a leftover process still running outside its group`, `reaped leftover process pid=P` | A descendant left the group |

## Verification

```bash
ctest --preset dev -L e2e --output-on-failure
```

runs the same scenario automatically, including the SIGKILL recovery. With
`EPOCHFLOW_DSN` set it also runs the checkpoint resume after a SIGKILL
(`e2e.checkpoint_resume`, local processes rather than Compose).

## Troubleshooting

- **`checkpoint step=N unusable: ...`**: the blob is missing or damaged, or does
  not match the job; the worker falls back to the older checkpoint or step 0.
  Check that workers and coordinator use the same directory.
- **A `train` job fails with `cannot load checkpoints: ...`**: the job has
  checkpoints but the worker has no `--blob-dir`, the directory no longer opens
  (marker, permissions, mount), a read failed (for example `EIO` or
  `EACCES`), or loading threw (for example out of memory). The data may be fine, so no step is run and the failure is
  retryable; each one counts as an attempt (and towards the stall limit). Fix
  that worker. It holds the job for `--artifact-failure-backoff-ms` before
  reporting and then waits as long again, so an idle healthy worker takes the
  next attempt; if all others stay busy, the same worker can take it again.
- **Worker exits with `error: --blob-dir: ...`**: the directory is not
  initialized (start the coordinator with `--blob-dir` first), is another path or
  mount than intended, or `tmp/` is not writable for the worker's user.
- **`cannot take the artifact lock`**: another coordinator with `--blob-dir`
  serves this schema (or a session of a dead one has not timed out in
  PostgreSQL yet). See "Artifact lock and store identity".
- **`blob store ... belongs to ...`**: the directory was initialized for another
  database or schema, or by a coordinator without `--dsn`. Use its own
  directory, or empty it to discard its checkpoints.
- **With `--isolation=process`, a worker logs
  `cannot run tasks, stopping: worker-local fault: ...` and exits non-zero**:
  it could not spawn the task, got no valid `Hello` within 5 s, the task speaks
  another protocol version, or `prlimit` failed. The job lost one attempt,
  reported after `--artifact-failure-backoff-ms`. Check that the task binary
  exists, is executable and comes from the same build as the worker, and that
  the host has free descriptors and process slots; then restart the worker.
- **`task self-check: ...` at startup**: as above, found before
  any job was acquired, so no attempt was spent. `pidfd_open`, `prlimit` or
  `PR_SET_CHILD_SUBREAPER` being refused points at the kernel or a container
  seccomp profile.
- **`--task-... needs --isolation=process` at startup**: a task flag was given
  to a thread-mode worker; nothing was acquired.
- **A job re-runs with a failed attempt while the worker stayed up**: its task
  process ended without a result, or was cancelled. The worker takes the next
  job as usual and logs how every task ended, with its peak resident memory and
  CPU time:
  `task pid=N job=J generation=G: task killed by signal 9 (SIGKILL) (peak RSS 41 MiB, CPU 12 ms)`.
  With an open external intent the reason is followed by
  `(reported UNKNOWN: open external intent)`.
  The peak is an upper bound: it includes what the new process shared with the
  worker before `exec`. The job's `error=` in `epochflowctl get <id>` holds the
  reason:

  | Reason | Meaning |
  | --- | --- |
  | `task killed by signal N (NAME)` | Crash (`SIGSEGV`, `SIGABRT`) or kill; `SIGKILL` from outside is also how a kernel OOM kill looks |
  | `task exited with status N without a result` | The task ended early, with any status, 0 included |
  | `task protocol violation: ...` | The task sent a frame the supervisor does not accept |
  | `task cancelled: timeout` | `--task-timeout-ms` passed |
  | `task cancelled: worker shutdown` or `lease lost` | The supervisor stopped it; the latter is discarded, not reported |
  | anything else | The handler's own failure, as in thread mode |

  Without an open external intent these are retried at once, up to
  `max_attempts` and the stall limit; with one the job is `UNKNOWN` and the
  reason follows `external operation started and not confirmed:`. A task
  stopped by a timeout or shutdown keeps its handler's `retryable` flag. The coordinator
  logs nothing for an accepted failure report, and the worker's
  `reported failure` line carries no reason.
- **Jobs fail with `std::bad_alloc`, `SIGABRT` or `SIGSEGV` under
  `--task-memory-mb`**: compare the logged peak with the limit and apply the
  sizing rule under "Task limits". A limit that is too low for the binary itself
  shows as a worker-local fault or as every job failing.
- **`task pid=N: ... not reaped in N ms; exiting`**: a task process could not be
  reaped (typically stuck in uninterruptible I/O). The worker exits without
  reporting and lease recovery takes over.
- **`a leftover process still running outside its group`**: a task started a
  process that left its process group. It is not killed. Once it has exited, the
  worker reaps it while reaping a later task, not before: on an idle worker it
  stays a zombie until the next job.
- **`cannot listen on ...`**: the port is taken; choose another or use port 0.
- **Worker logs `acquire failed: rpc failed (14)`**: coordinator unreachable;
  the worker keeps retrying every idle backoff.
- **Jobs re-run though workers are healthy (`lease lost`)**: renewals are not
  arriving in time; raise `--lease-ms` or lower `--rpc-timeout-ms`.
- **A job is `UNKNOWN`**: see "Resolving UNKNOWN jobs" above.
- **A payment job `FAILED` with `conflicts with an earlier request`**: its `op`
  was already used with different content; choose a new `op` if it is really a
  different payment.
- **All jobs vanished after a restart**: the coordinator ran without `--dsn`
  (its log says `store=memory`).
- **`database schema is at version N, expected M`**: a newer binary needs a
  migration that failed or an older binary met a newer schema; check the
  coordinator log for the migration error.
- **RPCs fail with `rpc failed (14)` and the coordinator logs `store error`**:
  PostgreSQL is unreachable. No state changes until it returns; the pool
  reconnects automatically.
- **`ports are not available` from `scripts/test-db.sh up` on WSL**: Windows
  reserves port ranges above 49152 (see ADR 0001); the test database uses 15432.

## Related documents

- [Protocol](protocol.md)
- [Storage](storage.md)
- [Architecture](architecture.md)
- [Testing](testing.md)
