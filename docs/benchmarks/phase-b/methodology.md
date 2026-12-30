# Phase B benchmark methodology

## Purpose

Defines, before any measured run, how Phase B measures the cost and benefit of
running tasks in separate processes and checks correctness under faults, fixes
the acceptance criteria, and fixes the gate that decides the default isolation
mode. Results will go in `summary.md`; after the first measured run this page
changes only through a dated amendment at the end. Status: **frozen
2026-12-28** (thresholds accepted 2026-12-27, committed before any Phase B
run). Nothing has been measured.

## Context and terminology

Conventions follow the [Stage 0 methodology](../stage-0/methodology.md),
including its amendments.

- **Thread / process:** `--isolation=thread` / `process`, same binary.
- **Kill time:** harness wall-clock time just before it sends the signal.
- **Task start:** log line written immediately before the handler runs, in both
  modes (same host clock, millisecond resolution).
- **Recovery latency:** kill time to task start of the next attempt of the job.
- **Lease-lost time:** log line written when the worker observes the lost lease.
- **Cancellation latency:** lease-lost time to the log line written after the
  group is reaped.
- **Reclaim-to-reaped:** time the coordinator reclaimed the job (its log line in
  E-B4, one job; `job_attempts.finished_at` with `LEASE_EXPIRED` in E-B6) to the
  group-reaped log line, same host clock. Negative means dead before reclaim.
- **Pause** (chaos): everything executing the job is stopped, as in thread mode
  today: thread mode `SIGSTOP`s the worker; process mode stops the worker, then
  its task group (pgid from the task-start log line), and resumes the group
  first, then the worker.

## Design

### Environment

One host, the Stage 0 machine; CPU, memory and kernel recorded in
`environment.json`, plus `/proc/sys/kernel/core_pattern`. Release build (a
Debug build is refused without `--allow-debug`). PostgreSQL 16 on the
persistent volume with default durability (`docker-compose.bench.yml`). No
builds or tests run during an experiment. Task limits are off except where an
experiment sets them.

### Experiments

| ID | Question | Configurations | Repetitions |
| --- | --- | --- | --- |
| E-B0 | Does thread mode cost more than before Phase B? | Stage 0 capacity run, echo and payment, W 1 and 16, P 16; baseline (the main commit at which Phase B implementation starts, recorded in `environment.json`) vs Phase B thread, paired | 5 |
| E-B1 | Crash recovery latency | 2 workers, one job of long simulated work; `SIGKILL`, `SIGSEGV`, `SIGABRT` at a seeded random time; process mode kills the task, thread mode the worker (restarted at once); lease 1 s and 10 s (reclaim 100 ms and 1 s); idle backoff 20 ms | 20 kills per cell |
| E-B2a | Per-job cost, worst case | Capacity run, zero work, echo and payment, W 1 and 16, P 16; thread vs process paired | 5 |
| E-B2b | Cost with real work | As E-B2a with 100 ms simulated work | 5 |
| E-B2c | Cost for `train` | One worker; `state_mib` 16, checkpointing off and on with an interval below the job length (`job_s`/4); a short job (about 1 s of compute) and a long one (about 60 s), backlog for short jobs; paired | 5 |
| E-B3 | Resource use and leaks | 10,000 echo jobs on one worker, each mode; sample worker fds, RSS, child processes and zombies; task peak RSS and CPU from the worker log | 3 |
| E-B4 | Cancellation latency | Lease loss by `--fault=lose-lease`, and by `--fault=drop-renewals` (a real reclaim; lease 1 s); tasks: cooperating; ignoring `SIGTERM`; ignoring with 3 grandchildren also ignoring; a proxied call in flight (coordinator stopped) | 20 per cell |
| E-B5 | Limit enforcement | Fixtures: allocate past `--task-memory-mb` (256, 1024); spin past `--task-timeout-ms`; a success just after the timeout | 20 per fixture |
| E-B6 | Correctness under faults | Fault matrix below, and the Phase 2 chaos matrix (`bench_matrix.py`, same cells and seeds 1-20) in both modes, process mode with task kills added to worker kills and pauses (pause as defined above); reclaim-to-reaped recorded for every reclaimed process-mode attempt | 20 seeds |

E-B2c sizes its jobs with `calibrate`, `sizing` and `train_payload` from
`scripts/bench_phase_a.py`. Per Phase A E-A1, checkpoint cost is paid inside the
task (serialize, hash, put; serialization dominates at large states) and the
commit is about 3.5 ms. So E-B2c measures process startup plus one IPC hop per
commit against that commit.

E-B1 compares different failures by necessity: today a task crash **is** a
worker crash. Both are reported; the comparison says so.

E-B6 fault matrix:

| Fault | Expected |
| --- | --- |
| Task `SIGKILL`/`SIGSEGV`/abort before an effect | Retried; one effect |
| Task crash after a ledger effect | Deduplicated |
| Task crash after a charge, before confirm | `UNKNOWN`; one charge |
| Worker `SIGKILL` mid-task | No task left; recovered by lease |
| Worker and task group frozen past the lease, then resumed | Stale requests rejected and logged |
| Lease lost during a provider call, shorter and longer than the grace | Confirmed and reused; or `UNKNOWN`; one charge |
| Task ignoring `SIGTERM` with grandchildren | All killed |
| Coordinator `SIGKILL` during proxied calls | Jobs finish or `UNKNOWN` |
| Garbage or oversize frame | Task killed; retryable |
| Task crash at `crash-mid-put`, `crash-before-commit` or `crash-after-commit` | Attempt `REQUEUED`, not `LEASE_EXPIRED`; the same worker resumes from step skip x every (`(skip + 1)` x every after the commit); 0 dangling references |
| `disk-full`, `reserve-reached` | Saves in the window skipped; job completes; one attempt, unchanged |
| `checkpoint-over-charge` | I13: commit refused; `UNKNOWN`; one charge |
| Stale commit (`pause-before-commit`; harness resumes the task before the worker) | Either the coordinator logs `STALE` or the supervisor refuses; no row from the stale attempt |
| Task binary replaced by an incompatible one mid-run | One attempt lost per running worker; workers exit |

The Phase A harness helper `crash()` cannot be reused for the task-crash rows:
it waits for the worker to exit.

### Metrics

| Metric | Definition |
| --- | --- |
| Throughput | As Stage 0 |
| Added time per job | Median acquired-to-reported, process minus thread, W = 1 |
| CPU per job | CPU of coordinator, workers **including reaped children**, and PostgreSQL, divided by completed jobs |
| Recovery, cancellation, reclaim-to-reaped | As defined above; n, median, p95, maximum |
| Resources | Worker `VmRSS`, open descriptors, processes with the worker as ancestor, zombies; task peak RSS (`ru_maxrss`) |
| Orphans | Task processes alive 1 s after a scenario ends, found by `/proc/<pid>/cmdline`: the marker is `--parent-pid=<worker pid>` in argv (forked fixtures share it). `environ`, `fd` and `maps` of a non-dumpable task are unreadable |
| Correctness | Invariant checker; duplicate effects; provider charges per operation; result equality across modes |

Each cell reports n, median, minimum and maximum, plus p95 for latencies. No
significance test is claimed. Raw rows go to `raw.jsonl`; `summary.md` is
generated from them.

### Hypotheses (stated before the data)

- **HB1:** Thread mode is not measurably slower than before Phase B.
- **HB2:** A task crash is recovered in tens of milliseconds in process mode,
  against at least the remaining lease in thread mode.
- **HB3:** Process mode adds a roughly constant cost per job, mostly process
  startup; it is large relative to zero-work jobs and small relative to jobs of
  100 ms or more.
- **HB4:** Cancellation of a cooperating task takes milliseconds; of a
  non-cooperating one, about the grace.
- **HB5:** No fault produces a duplicate effect, an invariant violation, or a
  surviving task process.

A hypothesis the data contradict is reported as contradicted.

## Invariants and failure semantics

- **Blocking:** an invariant violation, duplicate effect, unexpected second
  charge, wrong result, or surviving process (outside the documented scope:
  descendants that left the group, or descendants after a worker `SIGKILL`)
  stops Phase B until explained and fixed.
- In no-fault experiments a run with retries, lease expirations or rejected
  reports is excluded from throughput statistics, listed, and explained; if
  process mode itself caused it, it stays in and is counted.
- No completed run is discarded or rerun to improve a number.

## Acceptance criteria

Thresholds are pre-registered criteria, not predictions.

| ID | Criterion | Requirement | Experiment | Blocking | Gate |
| --- | --- | --- | --- | --- | --- |
| AC-B1 | Release, persistent PostgreSQL, settings recorded for every run | protocol | all | yes | |
| AC-B2 | Thread / pre-Phase-B capacity, paired median >= 0.95 in each cell | NFR-B1 | E-B0 | no | |
| AC-B3 | Process / thread throughput at 100 ms work, paired median >= 0.95 in each cell | NFR-B2 | E-B2b | no | yes |
| AC-B4 | Added time per job at W = 1, zero work, <= 10 ms (echo and payment) | NFR-B3 | E-B2a | no | yes |
| AC-B5 | Process-mode recovery latency p95 <= 250 ms in every cell; thread mode reported beside it | NFR-B4 | E-B1 | no | yes |
| AC-B6 | Cancellation, no call in flight: cooperating p95 <= 200 ms; ignoring maximum <= grace + 200 ms; reclaim-to-reaped maximum <= grace + 200 ms. With one call in flight: maximum <= RPC timeout + grace + 200 ms, where RPC timeout is the harness value min(5000, lease/2) ms | NFR-B5 | E-B4, E-B6 | no | yes |
| AC-B7 | Every fixture stopped and classified as specified; timeout overshoot <= grace + 200 ms | NFR-B6 | E-B5 | no | yes |
| AC-B8 | Over 10,000 jobs: no fd growth trend; final count within 4 of the count after job 1; process-mode change equals thread-mode change within 4; 0 zombies or leftovers; worker RSS growth <= 20 MiB | NFR-B7 | E-B3 | no | yes |
| AC-B9 | 0 duplicate effects, invariant violations, or wrong results | NFR-B8 | E-B1 to E-B6 | yes | yes |
| AC-B10 | 0 surviving task processes, within the documented scope | NFR-B9 | E-B1, E-B4, E-B6 | yes | yes |
| AC-B11 | Every planned run accounted for; hypotheses and unmet criteria reported | protocol | all | yes | |
| AC-B12 | Each experiment reproduces from one documented command | protocol | all | yes | |

### Default-mode gate

`--isolation=process` becomes the default only if **every** criterion marked
"Gate" is met: cost (AC-B3, B4, B8), correctness (AC-B9, B10) and benefit
(AC-B5, B6, B7). Otherwise the default stays `thread` and process mode stays
available. The zero-work throughput ratios of E-B2a and E-B2c are reported
without a threshold and do not gate: a zero-work job measures process startup
against almost nothing. The summary states them next to the gate result.

### Run protocol

- **Quiet-host gate:** a run starts only when other processes use at most 1
  core over 2 s. Load during the window is recorded and flagged, not used to
  exclude; a sensitivity table shows medians with and without flagged runs.
- **Order:** all runs of an experiment are interleaved in a seeded random order
  (seed 1); paired runs run back to back in random order.
- Each run uses a fresh schema (and artifact directory for `train`); `ANALYZE`
  before checks.
- Capacity parameters (warm-up, window, backlog) are those of the Stage 0
  harness as committed when this page is frozen, and are recorded.

### Reporting negative results

Unmet criteria appear in the summary's first table as "not met", with data.
Thresholds are not edited after data exist. Unfavourable cells are not omitted.
A missed target may start a follow-up (for example the task pool trigger); that
is a separate decision.

## Implementation map

| Piece | File (planned changes) |
| --- | --- |
| Harness | `scripts/bench_phase_b.py`, `tests/bench/test_bench_phase_b.py` |
| Capacity runs | `scripts/bench_capacity.py`: worker arguments, work time, child CPU |
| Process control | `scripts/epochflow_cluster.py` |
| Chaos matrix | `scripts/bench.py`, `scripts/bench_matrix.py`: isolation mode, task kills |
| Faults and fixtures | worker `--fault`, `--test-only-fixtures` |
| Results | `docs/benchmarks/phase-b/` |

## Operating and testing

Commands will be listed in `summary.md` next to each result. Harness logic is
unit-tested and smoke-tested before measured runs.

## Trade-offs and limitations

- One host: load generator, PostgreSQL and workers share CPU and disk.
- WSL2: process creation, signal and timer behaviour differ from bare metal.
- Synthetic tasks; a real task binary with large libraries would start slower.
- Log timestamps limit latency resolution to about 1 ms.
- Small repetition counts; only ranges are reported.

## Related documents

- [Phase B PRD](../../../_bmad-output/planning-artifacts/phase-b/prd.md), [architecture](../../../_bmad-output/planning-artifacts/phase-b/architecture.md)
- [Stage 0 methodology](../stage-0/methodology.md), [Phase A methodology](../phase-a/methodology.md)

## Amendments

2026-12-27, pre-freeze revision (no Phase B run exists; edited in place):

- E-B0: the baseline is defined as the main commit at which Phase B
  implementation starts, recorded in `environment.json`.
- E-B2c: the checkpoint interval is below the job length (`job_s`/4) instead of
  about 5 s, which a 1 s job never reaches; sizing reuses the Phase A helpers;
  what the experiment measures is stated.
- E-B6: the checkpoint-crash row now states the expected attempt outcome and
  resume step; rows added for `disk-full`/`reserve-reached`,
  `checkpoint-over-charge` and the stale commit; harness note on `crash()`.
- AC-B6: "RPC timeout" defined. No threshold changed.

2026-12-28, amendment 1 (made before any Phase B run): misbehaving and limit
fixtures, including the E-B5 memory and spin fixtures, are a separate test
binary, `epochflow_fixture_task`, selected through the task-binary path
(`--task-binary`), not a mode of `epochflow-task`. Where this document names the
worker flag `--test-only-fixtures`, this applies instead. No threshold changed.

## Amendment 2

**Approved by the owner 2026-12-29, before any measured Phase B run.** Proposed
2026-12-28. It lists the choices the harness (`scripts/bench_phase_b.py`) makes
where the frozen text above is silent, and, in item 32, what AC-B9 counts in the
chaos matrix. It changes no threshold and no experiment.

1. Task start is the worker's `acquired` line in thread mode and the
   supervisor's `task pid=N started` line in process mode.
2. AC-B8, "no fd growth trend": a result otherwise met is inconclusive if the
   median descriptor count of the last quarter of the samples exceeds that of
   the first quarter by more than 1, the descriptor a running task holds.
3. "Stays in if process mode caused it" is not decided per run: every
   process-arm anomaly of a no-fault experiment stays in and is listed.
4. Reclaim-to-reaped of a frozen worker includes the freeze, and AC-B6 reads it.
   E-B6 resumes the worker as soon as the job is reassigned; chaos pauses last
   1.5 leases.
5. A matrix row that names several faults is one cell per fault, 20 runs each
   (21 cells).
6. The chaos matrix includes the single-worker stress cell with its seeds 1-3,
   and both bench modes; the naive mode's duplicates, overcharges and failed
   jobs count against nothing.
7. E-B1: a payment job with 5 s of work and `max_attempts` 5, killed at a
   uniform time 0.5 to 2.5 s after task start, the same for both arms.
8. Verdicts: missing runs make a criterion inconclusive, but one violation of a
   maximum or a count decides it; AC-B6 reclaim-to-reaped skips the in-flight
   cells; AC-B12 is always inconclusive (a reviewer's check); HB2 to HB4 are
   judged by the reader.
9. E-B6 lease loss during a provider call stops the coordinator. The short case
   holds the charge in a FIFO provider log; the long case uses a fixture that
   charges and never answers.
10. Capacity runs take worker arguments and work time from the harness;
    `bench_capacity.py` changes only in counting children's CPU.
11. A run that fails in the harness or its infrastructure is retried on resume
    and may be replaced. While an errored attempt or a torn line of
    `raw.jsonl` has no explanation in `explanations.json`, no criterion of that
    experiment is met.
12. An outcome that never comes (a timeout, every worker gone, a missing cancel
    or fault) is a completed, failed run, not an error; its latency is the time
    waited.
13. E-B1 excludes a run whose job finished before the kill.
14. E-B4, in flight: the lease is lost between 150 ms (the work before the call)
    and 150 ms + the RPC timeout + 50 ms after task start. A run outside that
    window is kept and its p95 held to 200 ms. An excluded E-B4 run makes AC-B6
    inconclusive.
15. E-B4 lease-lost time is the `fault=... firing` line of the injected fault.
16. AC-B4 is the median over pairs of (process p50 - thread p50).
17. `lease_lost` is a no-fault anomaly, beside retries, lease expirations and
    rejected reports.
18. AC-B9 also counts failed checks of E-B5 and E-B6, missed outcomes, and, for
    every epochflow chaos run in both modes, the `bench.py --check` checks: no
    failed job, no overcharge, every job completed. Exhaustion failures
    (item 32) are the one exception to the first and last of these.
19. E-B6 parameters: lease 1 s, reclaim 100 ms, grace 1 s; train jobs of about
    3 s with 2 MiB of state saved every 0.3 s; `max_attempts` 20 except where a
    row needs fewer; work of 0.8 to 1.5 s where a task must be caught running;
    signal, delay and skipped saves seeded by seed, cell and repetition.
20. The grandchildren row cancels with `--task-timeout-ms=500`.
21. E-B5: timeout 2 s, grace 1 s, `max_attempts` 2. A retryable end gives
    `REQUEUED` then `FAILED`; a spin ends by timeout; an allocation ends with
    "allocation failed" or `SIGABRT`; the success is one `COMPLETED` attempt.
    Overshoot is the worst attempt's time from task start, less the timeout.
22. E-B3: descriptors and RSS after job 1 and at the end, both idle, and every
    0.2 s between; zombies and leftovers at the end. A dead sampler or fewer
    than 8 samples is inconclusive.
23. Dangling references are sampled every second and at the end in E-B6, and
    checked only at the end elsewhere.
24. An excluded thread or baseline run drops its whole pair.
25. Result equality across modes is checked only through train digests (E-B2c,
    E-B6); other jobs are checked against the expected form of their result.
26. Scope: chaos uses the `bench.py` defaults (lease 1 s, 30 ms of work before
    and after the effect, an event every 500 ms, kill ratio 0.6, `max_attempts`
    3), so attempt exhaustion occurs; item 32 says how it counts. AC-B1 requires Release,
    port 15433, PostgreSQL 16, durable commits, order seed 1 and the E-B0
    baseline `763a000` (the last commit of main before Phase B code). A resume
    is refused if the commit, binaries, durability, server version or settings
    changed; `--reps` and `--order-seed` need `--smoke`. AC-B11 compares with
    this document's run counts.
27. Chaos task kills **replace** a share of the worker kills and pauses (0.25 of
    events, `bench.py`'s default); they are not added to them, unlike the
    wording of E-B6.
28. E-B2c: the short cell is a backlog of 30 jobs, throughput from the first
    acquire to the last report; the long cell is one job.
29. E-B4: lease 1 s, reclaim 100 ms, grace 1 s for both faults, one attempt per
    job.
30. Reported beside AC-B6 and read by no criterion: chaos reclaim-to-reaped
    with the worker's pause subtracted.
31. That reported line is compared with the ADR 0012 bound for a proxied call in
    flight, grace + 200 ms + two RPC timeouts of 500 ms (2200 ms). AC-B6 keeps
    its frozen limit and reads the unadjusted values.
32. A chaos job that ended `FAILED` counts against AC-B9 unless it is an
    exhaustion failure: its attempts equal its `max_attempts`, every attempt
    ended by an injected fault, and no external operation is left unconfirmed.
    `LEASE_EXPIRED` is explained by a worker kill or pause, and `REQUEUED` or a
    final `FAILED` ("task killed by signal 9") by a task kill, on the attempt's
    worker, before the attempt ended and at most one lease before it started.
    A job whose history cannot be read counts. Exhaustion failures are reported
    in the summary per arm and cell (count, jobs, rate) and count against
    neither AC-B9 nor HB5. Jobs neither completed nor terminal, overcharges,
    duplicate effects and invariant violations still count. The naive mode is
    as in item 6.
