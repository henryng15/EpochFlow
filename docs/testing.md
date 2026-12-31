# Testing

## Purpose

How EpochFlow is tested, how to run each test layer, and which failure cases
each layer must cover.

## Context and terminology

- **Unit tests** (CTest label `unit`): in-process, no external services.
- **Database tests** (CTest label `db`): need PostgreSQL through the
  `EPOCHFLOW_DSN` environment variable. They call `GTEST_SKIP()` when it is
  unset, so a plain local run never needs Docker.
- **gRPC tests** (CTest label `grpc`): coordinator, client, and workers over a
  loopback connection in one process. No external services.
- **End-to-end tests** (CTest label `e2e`): real `epochflow-coordinator`,
  `epochflow-worker`, and `epochflowctl` processes driven by a shell script.
- **Benchmark smoke test** (CTest labels `bench` and `db`): `scripts/bench.py
  --mode compare --jobs 60 --check`; fails unless the EpochFlow run has every
  job completed with no duplicate effect or invariant violation.
  `bench.matrix_logic` (label `bench` only) unit-tests the matrix plan, resume,
  and aggregation, the chaos schedule, and that a pause stops a worker with its
  task group; `bench.matrix_smoke` and `bench.matrix_smoke_process` run a
  one-seed matrix end to end in each isolation mode.
- **Phase A harness** (label `bench`): `bench.phase_a_logic` unit-tests the
  seeded plan, resume, exclusion and blocking rules, log parsing, and the
  acceptance verdicts. `bench.phase_a_smoke` (also label `db`; skipped without
  `EPOCHFLOW_DSN`) runs `bench_phase_a.py --smoke` over E-A0 to E-A4, every
  fault cell included, and fails unless every planned run completes without
  error and every E-A4 check passes. E-A0 compares the build with itself there.
  The harness writes its per-run artifact directories under
  `build/bench-artifacts`.
- **Phase B harness** (label `bench`): `bench.phase_b_logic` unit-tests the
  plan and its run counts, resume, exclusions, log parsing, aggregation, the
  acceptance verdicts, and the default-mode gate on synthetic rows; also the
  recording of missed outcomes and errored attempts, the refusal of drifted
  settings, torn-line recovery, the FIFO provider log, and leftover-process
  cleanup. It also covers what AC-B9 counts in the chaos matrix: a job FAILED
  with every attempt ended by an injected fault is reported apart (methodology
  amendment 2, item 32); any other failed job counts.
  `bench.phase_b_smoke` (also label `db`; skipped without `EPOCHFLOW_DSN`) runs
  `bench_phase_b.py --smoke` over every experiment, every E-B5 fixture and E-B6
  fault included, and fails unless every planned run completes without error,
  no blocking result occurs, and no run misses an outcome or fails a check (a
  job failed by a chaos run is a result). E-B0
  compares the build with itself there, and the numbers and verdicts mean
  nothing. `bench.capacity_logic` covers counting the CPU of reaped children.
- **Docker demo** (CI job `docker-demo`): builds the image and runs
  `scripts/demo-docker.sh`, which kills and freezes worker containers and runs
  the invariant checker.
- **Fault-injection tests** (CTest labels `faults` and `db`): real processes
  and PostgreSQL; one failure injected per scenario, then the SQL invariant
  checker.

## Design

Tests are written before the behavior they specify (see `AGENTS.md`). Every
distributed behavior needs its safety or recovery case, not only the happy path:
lease expiry, stale generation, duplicate request, crash, or timeout.

Lease behavior is tested with an injected clock in unit tests and with the
database clock in `db` tests; tests must not rely on wall-clock sleeps to make
a lease expire.

### JobStore contract suite

`tests/contract/` holds the behavioral specification of `JobStore` as a
parameterized GoogleTest suite (`JobStoreContractTest`). Each store provides a
`StoreHarness` (a fresh store plus `AdvanceTime`) and instantiates the suite;
the in-memory store does so in `tests/unit/in_memory_job_store_test.cpp` and
the PostgreSQL store in `tests/integration/pg_job_store_test.cpp`. Contract
tests observe only the interface and relative time, never absolute timestamps.
Checks that depend on an exact clock belong next to the specific store.

A factory may return `nullptr` to skip (the PostgreSQL one does without
`EPOCHFLOW_DSN`).

**PostgreSQL time:** the store uses the database clock, so the PostgreSQL
harness implements `AdvanceTime(d)` by moving every `lease_until` back by `d`.
Lease expiry is the only time-dependent rule, so the store observes exactly
what a clock jump would produce, and production SQL needs no test hook.

**Isolation:** every PostgreSQL test runs in its own schema
(`tests/support/pg_test_schema.h`) selected through the DSN's `search_path`,
with a unique `application_name`, so parallel CTest processes never share rows
and a test can terminate exactly its own connections.

**Atomicity under failure:** `FailedReconciliationLeavesJobAndOperationUnchanged`
installs a trigger in its schema that raises on `UPDATE jobs`, so
`ReconcileExternal` fails after it has updated the operation row; the test
then checks that the operation is still `STARTED` and the job `UNKNOWN`.

The suite covers: acquire ordering, exclusivity, and liveness (8 threads racing
for 200 jobs; no acquire may come back empty while a job is unclaimed), stale generation on renew/complete/fail, reassignment after
expiry, the window between deadline and reclaim, duplicate and conflicting
completions, retry limits, and reclaim selectivity.

### gRPC and processes

`tests/grpc/coordinator_grpc_test.cpp` keeps a `ManualClock` behind the
coordinator, so lease expiry over the wire is still test-driven; it checks every
`CommitStatus` to status-code mapping and transport-error behavior.
`tests/grpc/distributed_test.cpp` uses the system clock with a 300 ms lease to
run workers against the coordinator and recover a "crashed" assignment (one
that acquires and never renews).

`tests/e2e/restart_test.sh` (labels `e2e` and `db`) kills the coordinator and
the worker holding a lease with SIGKILL, restarts the coordinator on the same
PostgreSQL schema, checks that every job kept its state and generation, and
expects the interrupted job to finish on attempt 2. It exits 77 (skipped)
without `EPOCHFLOW_DSN` or `psql`.

`tests/e2e/checkpoint_resume_test.sh` (labels `e2e` and `db`) runs a train job
uninterrupted for the reference digest, submits the same payload again, kills
its worker with SIGKILL once `progress_step` is set, and expects a second worker
to log a resume step of at least that value and to finish with the reference
digest on attempt 2. It skips like the restart test. The Compose path is checked
by hand ([resume demo](operations.md#resume-demo)).

`tests/e2e/smoke_test.sh` starts the coordinator on a free port, runs a batch
through two workers, stops them with SIGTERM (must exit 0), then kills a slow
worker with SIGKILL mid-job and expects another worker to finish the job with
`attempts=2` and `generation=2`.

### Task supervisor

`tests/unit/supervisor_test.cpp` runs the supervisor against the real
`epochflow-task`, and against `epochflow_fixture_task`
(`tests/support/fixture_task.cpp`), a stand-in that misbehaves according to the
name it is started as (no `Hello`, wrong version, a grandchild that ignores
`SIGTERM`, a descendant that leaves the group, and so on). System calls that
cannot be made to fail for real (`pidfd_open`, `prlimit`, a process that cannot
be reaped) are failed through `ProcessApi` (`src/worker/task_spawn.h`). The
proxied calls go to an in-memory store that records them and can fail them; the
safety cases are a stale generation, a second request before the reply, a task
that dies with an external intent open or a confirmation still buffered, and a
pause fault that stops both processes. The train log lines of the task are
matched with the pattern read from `scripts/bench_phase_a.py`.
The lease-loss cases cover a task that stops on `SIGTERM` mid-effect, one that
ignores it along with two grandchildren, a loss during the handshake, and
dropped renewals until the coordinator reclaims the job;
`Client.RenewDeadlineIsClampedToThirdOfLease` checks the deadline on a real
RPC.
Cancellation and limits add: no new effect after a cancel (a confirmation and,
with the lease held, a checkpoint commit still go), a provider call that outlasts
the grace and is never repeated, a further shutdown during a grace, one case per
row of the classification table with and without an open intent, the task
timeout, and the memory limit (a large allocation, and `train` loading and
saving under it). The memory-limit tests skip in sanitizer builds, whose shadow
memory does not fit under `RLIMIT_AS`; `LimitsAreSetBeforeTaskStart` then
checks only `RLIMIT_CORE`. The load and save tests assume the task's baseline
address space is below about 140 MiB (a 160 MiB state under a 300 MiB limit);
different glibc arena settings could change that.

One property has no test, because there is no seam: the supervisor reads the
count of shutdown requests once per loop turn, so a request that arrives during
a turn counts as a further one, not also as the cause or as older than a grace
started in that turn. The window lies between two reads of an atomic inside one
turn, and a hook there would exist only for the test. It is verified by review
of `Watch` in `src/worker/supervisor.cpp`; `ShutdownDuringAGraceKillsAtOnce`,
`CancelKeepsNonRetryable` and `e2e.second_signal` cover the same rules for
requests that arrive between turns.

End to end, `e2e.smoke_process` and `e2e.restart_process` run the thread-mode
scripts with `--isolation=process`; the smoke run also checks that a task dies
with its worker, that task flags in thread mode and a failed self-check acquire
nothing, and that a second signal cancels the running job.
`e2e.task_binary_replaced_with_incompatible_version` replaces the task binary
under a running process-mode worker.
`e2e.second_signal` covers one signal, two, a third during the grace, `SIGSTOP`
and `SIGCONT` during the wait, and thread mode ignoring further signals.

### Fault injection

`tests/faults/test_faults.py` (Python standard library `unittest`, no
dependencies) gives every scenario a fresh schema, a coordinator with a 1.5 s
lease, workers, and a provider log. Failures come from the worker's `--fault`
flag, which fires once per process at a precise point (`raise()` on the
calling thread, so the process stops before running another line), from
SIGCONT by the harness, from SIGKILL of the coordinator, and from changes to
the artifact directory. The hooks on effects, saves and commits are in
`src/worker/faults.*`. The flags work in every build, so the benchmark drives
the same faults ([flags](operations.md#configuration)).

| Scenario | Expected outcome |
| --- | --- |
| Crash right after acquire | Reassigned; attempt trace `LEASE_EXPIRED`, `COMPLETED` |
| Crash right after the ledger effect | Re-run deduplicates; one entry |
| Pause before the effect, resume after reassignment | Stale effect rejected; entry belongs to generation 2 |
| Pause before reporting, resume after reassignment | Stale completion rejected; result from generation 2 |
| Report acknowledgement lost | Retried, accepted as duplicate; one attempt |
| Same request twice, plus a conflicting reuse | One entry; conflict fails without retry |
| Coordinator SIGKILL mid-run (60 jobs, 3 workers) | All complete; 60 distinct entries with the right total |
| Provider times out after charging | `UNKNOWN`, not retried; job-only reconcile refused; `reconcile --operation` resolves job and operation together |
| Crash after the provider charged, before confirming | Next attempt `UNKNOWN`; provider charged once |
| Provider charged, but no confirmation reaches the coordinator | `UNKNOWN`, not `COMPLETED` (I8); after `reconcile --operation`, a new job with the same id reuses the confirmation; provider charged once |
| Renewals dropped (`drop-renewals`) | Result discarded; `LEASE_EXPIRED`, then `COMPLETED` by a second worker; one entry |

The checkpoint scenarios run `task=train` with 2 MiB of state and a save every
10 of 60 steps, against a coordinator with `--blob-dir`. Besides the outcome
below, a completed job must report the digest of an uninterrupted run, and
every digest left in `checkpoints` must exist on disk with its recorded size and
hash (SQL cannot check that).

| Phase A fault | How injected | Expected outcome |
| --- | --- | --- |
| Torn temp write | `crash-mid-put`, `--fault-skip=1` | Partial file only under `tmp/`; next attempt resumes from step 10 |
| Crash before a commit | `crash-before-commit`, `--fault-skip=1` | Resumes from step 10 |
| Crash after a commit | `crash-after-commit`, `--fault-skip=1` | Resumes from step 20 |
| Commit by a stale worker | `pause-before-commit`, SIGCONT after another worker finished | `STALE`, no row from generation 1; the stale task stops |
| Corrupt newest blob | Worker killed after two saves; one byte flipped | Resumes from the older checkpoint |
| Both blobs corrupt, or deleted | Same, on both | Starts from step 0, logged |
| Disk full for a window | `disk-full`, `--fault-skip=1 --fault-count=2` | Saves 2 and 3 skipped and counted; completes on attempt 1 |
| Reserve reached for a window | `reserve-reached`, same window | Same, and nothing written |
| Second coordinator | Started on the same schema and directory | Refuses to start; the first keeps working |
| Unusable worker directory | Marker renamed away | Worker exits 1; job stays `PENDING` with 0 attempts |
| Coordinator SIGKILL (3 jobs, 2 workers) | After the first checkpoint | All complete after restart |
| GC racing a commit | Collector with `--test-only-allow-short-gc-grace`, grace 100 ms, interval 10 ms, a save every 5 of 300 steps; `pause-before-commit` holds one commit until its blob is collected | That commit is refused (`ABORTED`), the blob written again and committed; no referenced blob is ever missing |
| Checkpoint over an unresolved charge | `checkpoint-over-charge` on an external job | Commit rejected as conflict (I13); `UNKNOWN`; 1 charge |

Every scenario, and every PostgreSQL contract test (through
`StoreHarness::VerifyInvariants`), ends by running
`scripts/check-invariants.sql`; any reported row fails the test. On failure the
harness prints every process log.

`faults.process` (the `Process*` classes) runs every scenario again with
`--isolation=process`. Where the fault acts in the task, the outcome differs:

| Scenario | Expected outcome in process mode |
| --- | --- |
| Crash right after the ledger effect | The task dies; the same worker retries and deduplicates (`REQUEUED`, `COMPLETED`); its next job is not faulted |
| Crash after the provider charged | `UNKNOWN` at once, on attempt 1; charged once |
| `crash-mid-put`, `crash-before-commit`, `crash-after-commit` | The task dies; the attempt is re-queued and the same worker resumes from the same step |
| Pause before an effect or commit | Task and worker stop; the task is resumed first. The coordinator, or the supervisor after the lease loss, rejects the stale request |
| Corrupt or missing blobs | The worker is frozen before its third commit and then killed |

Only process mode can lose a task and keep its worker, so these run there alone.
Both processes are frozen at `pause-before-commit`, the task is killed from
outside, and the worker is resumed once the task has exited:

| Scenario | Expected outcome |
| --- | --- |
| Task killed after its first commit | `REQUEUED`, not `LEASE_EXPIRED`; the next task resumes from step 10 and gets the thread-mode digest |
| Commit of step 20 sent while the worker is frozen, task killed before it is read | The supervisor forwards it from the dead task; the next attempt resumes from step 20 |
| `--stall-limit=2`: a task killed with no commit, then one killed after a commit | `stalled_attempts` is 1, then 0; the third attempt completes |

The thread-mode reference digest of the checkpoint scenarios is computed with
`--isolation=thread` in both classes. `Supervisor.TrainMatchesThreadDigest`
compares the two modes with a real task, and
`Supervisor.StaleCheckpointStopsTheTask` checks that a refused commit leaves no
row and ends the task before its next step.

The process-level fault scenarios of Phase B map to these tests. Every test in
`test_faults.py` also ends by requiring that no process carrying a worker's
`--parent-pid` argument remains.

| Scenario | Test (`ProcessFaultScenarios` unless noted) | Expected outcome |
| --- | --- | --- |
| Task crash after a ledger effect | `test_crash_after_effect_is_deduplicated` | `REQUEUED`, `COMPLETED`; one entry |
| Task crash after a charge | `test_crash_during_external_call_is_never_charged_twice`, `test_task_crash_with_open_intent_is_unknown` | `UNKNOWN`; charged once |
| Worker SIGKILL mid-task | `test_worker_sigkill_leaves_no_task` | Task (group leader) dies with the worker; `LEASE_EXPIRED`, `COMPLETED`; one entry |
| Worker killed by its task after the effect (`worker-crash-after-effect`) | `test_worker_crash_after_effect_is_deduplicated`, `test_worker_crash_during_external_call_is_never_charged_twice` | As the two thread-mode crash scenarios |
| Frozen worker reassigned and resumed | `test_paused_worker_cannot_apply_effect_after_reassignment`, `test_paused_worker_cannot_commit_after_reassignment`, `ProcessCheckpointFaultScenarios.test_stale_checkpoint_after_reassignment` | Stale request rejected |
| Lease lost during a provider call that outlasts the grace (`lose-lease`) | `test_lease_lost_mid_charge` | Task killed, nothing reported; `UNKNOWN`; charged once |
| The same, confirmed within the grace | `Supervisor.ConfirmIsForwardedAfterLeaseLost` | Confirmation recorded |
| Grandchildren ignoring SIGTERM | `test_grandchild_ignoring_sigterm` | Whole group killed; job completes elsewhere |
| Duplicate jobs with one operation id | `test_duplicate_requests_create_one_effect` | One entry |
| Coordinator SIGKILL during proxied calls | `test_coordinator_killed_during_a_proxied_call`, `test_coordinator_crash_mid_run_loses_and_duplicates_nothing` | `UNKNOWN` with the charge unrecorded, charged once; ledger jobs all complete |
| Task binary replaced mid-run | `test_task_binary_replaced_mid_run`, `e2e.task_binary_replaced_with_incompatible_version` | One attempt lost; the worker exits 1; another completes the job |
| Dropped renewals | `test_dropped_renewals` | See above |

A SIGKILL of the worker reaches the group leader only (I18): a grandchild of a
task whose worker dies that way survives. No shipped task forks.

In the Phase B measured run all 420 fault runs of E-B6 passed, and its chaos
matrix had 0 failed results and 0 surviving tasks. AC-B6 was not met: chaos
reclaim-to-reaped, which includes the pause of a frozen worker, reached
9549.1 ms against 1200 ms, so `thread` stays the default
([report](benchmarks/phase-b/report.md)).

Repeated runs of the Phase A faults by the benchmark harness passed 300 of 300
([E-A4 results](benchmarks/phase-a/e-a4/summary.md)).

```bash
EPOCHFLOW_DSN="$(scripts/test-db.sh dsn)" ctest --preset dev -L faults --output-on-failure
# one scenario:
EPOCHFLOW_BIN=build/bin EPOCHFLOW_DSN=... python3 tests/faults/test_faults.py \
  FaultScenarios.test_crash_after_effect_is_deduplicated
```

### Artifact store faults

`tests/unit/fs_blob_store_test.cpp` injects failures through `BlobStoreHooks`,
which production leaves empty.

| Injected | Expected outcome |
| --- | --- |
| Two forked initializers of one empty directory, both past the marker check | One creates the marker; the other reports an identity mismatch |
| SIGKILL of a forked writer after temp creation, mid-write, before rename, after rename | The blob is absent, or complete after rename |
| `ENOSPC` on write | Put reports no-space; no temp or final file |
| `EIO` on the temp file's `fsync` | Put fails after one sync; no temp or final file |
| Shard directory `fsync` failure | Put fails after one sync; no temp file |
| Another `st_dev` for one shard | Open fails |
| `statvfs` free space below the reserve | Put reports no-space and writes nothing |

A flipped byte and truncation are made directly on the file. Power loss is not
simulated.

### Artifact lock

`tests/integration/coordinator_artifacts_test.cpp` covers refusal, lost and
retaken sessions, identity mismatch, and a hung lock check (blocked through
`PgArtifactLockHooks`). Deferred: a real network failure that ends a round trip
by the TCP limits, which needs packet filtering with privileges the tests do not
have; the appended settings are checked as strings instead. Planned
verification, not done yet: drop the database's traffic with a firewall rule
once, by hand.

### Artifact garbage collection

`tests/grpc/blob_gc_test.cpp` runs the collector against commits with the
in-memory store: a commit paused between its blob check and its store call, and
1000 commits racing a continuous collector, half of the blobs aged with
`utimensat` so that they are deletable before their row exists; also a commit
queued behind a collector that gives up, and the unlink time cap.
`tests/integration/blob_gc_pg_test.cpp` terminates the lock session before a
cycle, between the reference query and the unlinks, and between two unlinks
(`BlobGcHooks`). TSan: build and run the gRPC and integration binaries with
`TSAN_OPTIONS=ignore_noninstrumented_modules=1`; the preset covers only the
unit tests.

### Mutation checks

Key guarantees were verified by breaking them on purpose and confirming the
suite fails: removing the generation check from completion or from
`ApplyLedger`, mapping stale to `OK` on the wire, disabling report retries,
removing `SKIP LOCKED`, treating every external intent as the same attempt,
and skipping the attempt trace. Removing the collector's exclusive gate makes
both parts of `BlobGc.RacingCommitNeverLeavesDanglingRef` fail (the paused
commit loses its blob; the random run reports dangling references). Repeat this
after changing enforcement code.

### Threaded components

GCC 13's ThreadSanitizer does not intercept `pthread_mutex_clocklock` or
`pthread_cond_clockwait` (`std::timed_mutex::try_lock_for`,
`condition_variable::wait_for`), so it reports false errors and misses races
around them; bounded waits on shared state use `try_lock` polling or
`pthread_rwlock_timedwrlock`, which it sees.


`LeaseKeeper` and `LocalRunner` tests run real threads with short intervals and
long timeouts (`tests/support/wait.h`), asserting outcomes, never timing. Lost
leases are simulated with a store decorator that rejects renewals, not with
sleeps.

## Operating and testing

Prerequisites: the apt packages listed in
[ADR 0001](decisions/0001-cpp-toolchain-and-dependencies.md) and Docker.

```bash
cmake --preset dev                 # configure into build/
cmake --build --preset dev         # build, 2 parallel jobs
ctest --preset unit                # unit tests only

scripts/test-db.sh up              # start disposable PostgreSQL on :15432
EPOCHFLOW_DSN="$(scripts/test-db.sh dsn)" ctest --preset dev   # all tests
scripts/test-db.sh down            # stop and discard data
```

ThreadSanitizer build of the unit tests (separate `build-tsan/` directory):

```bash
cmake --preset tsan && cmake --build --preset tsan
setarch -R ctest --preset tsan     # -R disables ASLR, see Troubleshooting
```

Run it after changing anything that shares state between threads.

CI (`.github/workflows/ci.yml`) runs all tests against a PostgreSQL service
container and **fails if any test is skipped**, so a broken database setup
cannot pass silently.

## Implementation map

| Path | Contents |
| --- | --- |
| `tests/unit/` | Unit tests, binary `epochflow_unit_tests` |
| `tests/contract/` | `JobStore` contract suite and `StoreHarness` |
| `tests/support/` | `ManualClock`, `WaitUntil`, `PgTestSchema` |
| `tests/grpc/` | gRPC tests, binary `epochflow_grpc_tests` |
| `tests/e2e/` | Process-level tests (`e2e.smoke`, `e2e.restart`, `e2e.checkpoint_resume`, `e2e.task_binary_replaced_with_incompatible_version`, `e2e.second_signal`) |
| `tests/faults/` | Fault-injection scenarios (`faults`) |
| `scripts/epochflow_cluster.py` | Process control shared by the fault scenarios and the benchmark |
| `scripts/bench.py`, `scripts/demo-docker.sh` | Benchmark (`bench.smoke`) and Docker demo |
| `scripts/bench_matrix.py`, `tests/bench/` | Benchmark matrix and its tests (`bench.matrix_*`) |
| `scripts/bench_phase_a.py`, `tests/bench/test_bench_phase_a.py` | Phase A experiments and their tests (`bench.phase_a_*`) |
| `scripts/bench_phase_b.py`, `tests/bench/test_bench_phase_b.py` | Phase B experiments and their tests (`bench.phase_b_*`) |
| `tests/support/fixture_task.cpp` | Misbehaving task binary (`epochflow_fixture_task`) of the supervisor tests, fault scenarios, and E-B4 to E-B6 |
| `scripts/check-invariants.sql` | Invariant checker used by tests and operators |
| `tests/integration/` | Database tests (contract on PostgreSQL, storage, coordinator artifact lock and identity), binary `epochflow_integration_tests` |
| `docker-compose.test.yml`, `scripts/test-db.sh` | Disposable test database (tmpfs data) |

## Troubleshooting

- `FATAL: ThreadSanitizer: unexpected memory mapping`: recent kernels randomize
  memory layout beyond what GCC 13's TSan supports. Run under `setarch -R`, as
  above. CTest discovers tests at run time (`DISCOVERY_MODE PRE_TEST`) so the
  wrapper also covers discovery.

## Trade-offs and limitations

- Database tests need Docker locally; CI provides a service container.
- Fault scenarios inject one failure each at a fixed point; randomized
  multi-failure runs are the benchmark's job, which checks outcomes and
  invariants but not individual interleavings.
- Timing-based scenarios use a 1.5 s lease; a heavily loaded machine could slow
  them but not change their assertions.
- The ThreadSanitizer preset builds unit tests only; gRPC's own libraries are
  not instrumented, which would produce false reports.

## Related documents

- [Architecture](architecture.md)
- [Invariants](invariants.md)
- [ADR 0001: toolchain and dependencies](decisions/0001-cpp-toolchain-and-dependencies.md)
- [ADR 0002: job state model and fencing rules](decisions/0002-job-state-model-and-fencing-rules.md)
- [Protocol](protocol.md)
- [ADR 0005: idempotent operations and UNKNOWN outcomes](decisions/0005-idempotent-operations-and-unknown-outcomes.md)
