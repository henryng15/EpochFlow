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
