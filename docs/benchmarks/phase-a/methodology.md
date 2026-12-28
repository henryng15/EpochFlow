# Phase A benchmark methodology

## Purpose

Defines, before any measured run, how Phase A measures the cost and benefit of
checkpointing and checks correctness under faults, and fixes the acceptance
criteria. Results will go in `summary.md`; after the first measured run this
page changes only through a dated amendment at the end. Status: **frozen
2026-12-27** (thresholds accepted and committed before any Phase A run).
Nothing has been measured.

## Context and terminology

Conventions follow the [Stage 0 methodology](../stage-0/methodology.md),
including its amendments.

- **Off:** `checkpoint_every=0`. **On:** `checkpoint_every=K > 0`.
- **Interval:** `K` times the step time, in seconds of compute. `K` is derived
  per state size from a calibration run and recorded; calibration data are not
  results.
- **Useful steps:** `steps` of each completed job. **Executed steps:** every
  step run by any attempt, counted from worker logs. All steps executed for a
  job that ends `FAILED` are wasted: they count as executed, never as useful.
- **Recomputed steps:** steps run by an attempt that a later attempt of the job
  runs again.
- **Reference digest:** result of an uninterrupted run of the same payload with
  the same binary.

## Design

### Environment

One host, the Stage 0 machine; CPU, memory, and kernel are recorded in
`environment.json`. Release build (`--preset release`; a Debug build is refused
without `--allow-debug`). PostgreSQL 16 on the persistent volume with default
durability (`docker-compose.bench.yml`). The artifact directory is on a
persistent ext4 filesystem, never tmpfs; its `fdatasync` latency and free space
are recorded, as is `--blob-reserve-bytes`. No builds or tests run during an
experiment.

### Experiments

| ID | Question | Configurations | Repetitions |
| --- | --- | --- | --- |
| E-A0 | Do jobs without checkpointing cost more than before Phase A? | Stage 0 capacity run, echo jobs, W in {1, 16}, P=16; baseline = the `main` commit after the I5 fix and before the first Phase A change, vs the Phase A build, paired | 5 |
| E-A1 | Overhead against interval and state size | One worker, one `train` job; `state_mib` 1, 16, 64, 256; interval off (baseline), about 1, 5, 20 s; job about 60 s of compute uninterrupted | 5 |
| E-A2 | Recovery efficiency | `state_mib` 16 and 64, interval about 5 s; one SIGKILL of the running worker at a seeded random time between 10% and 90% of the job; off and on | 20 kills per cell |
| E-A3 | Goodput under periodic chaos | 4 workers, 16 jobs of about 60 s, `state_mib` 16, lease 1 s, reclaim 100 ms, GC grace 30 s, GC interval 10 s; SIGKILL of a seeded random busy worker on a fixed period, restarted at once; `max_attempts` 50; arms: **off** (default `stall_limit`), **on** (interval about 5 s, default `stall_limit`), **on-stall3** (as on, `stall_limit` 3) | 10 seeds, paired |
| E-A4 | Correctness under faults | Fault matrix below | 20 seeds per fault |

E-A3 kill period: fixed at 10 s. Sixteen 60 s jobs on 4 workers take about
240 s without failures, so about 24 kills, 1.5 per job on average. A second,
harsher period of 3 s is also run and reported without a threshold.

The default `stall_limit` equals `max_attempts`, so **off** behaves as before
Phase A. A job without checkpoints never raises progress, so a smaller limit
would decide the comparison by itself. **on-stall3** is reported separately and
has no threshold. Each E-A3 run lasts longer than the 30 s grace, so GC deletes
files during the run; an **on** run with no deletion makes the artifact-bytes
part of AC-A9 inconclusive.

E-A4 faults:

| Fault | How injected | Expected |
| --- | --- | --- |
| Torn temp write | `--fault=crash-mid-put` | No partial blob; resume from previous |
| Crash around commit | `crash-before-commit`, `crash-after-commit` | Resume from previous or new |
| Corrupt blob | Flip bytes of the newest referenced blob, then kill the worker | Fall back to older; corrupt both: from scratch |
| Missing blob | Delete the newest, or both | Same |
| Stale-generation commit | `pause-before-commit` past the lease, then SIGCONT | Rejected; no row |
| GC racing commit | Grace 0 to 100 ms with `--test-only-allow-short-gc-grace`, interval 10 ms, commits every few steps | No dangling ref; re-puts counted |
| Disk full | Injected ENOSPC in `Put` for a window | Job completes; saves skipped |
| Free-space reserve reached | Reserve set above free space for a window | No write; job completes |
| Second coordinator | Start another with `--blob-dir` | Refuses to start |
| Unusable worker directory | Remove the marker, or make `tmp/` unwritable | Worker exits non-zero; acquires nothing |
| Coordinator killed | SIGKILL and restart | Jobs complete |
| Unresolved external operation | External job with a checkpoint attempt after a lost confirmation | Rejected; `UNKNOWN`; 1 charge |

A grace below the 30 s floor is used only to provoke the race; it is not a
supported setting. A dangling reference found under a sub-floor grace is
classified and reported separately from a failure under a production setting.
It is still investigated; it does not by itself fail AC-A8 if it is shown to
depend on the short grace (for example an ambiguous commit).

### Metrics

| Metric | Definition |
| --- | --- |
| Run time | First acquire to accepted completion |
| Overhead ratio | Run time on / run time off, same repetition |
| Save time | Serialize, hash, put, and commit, each timed, per checkpoint |
| Recomputed steps | Per kill, from the worker logs |
| Time to resume | Kill to first step of the next attempt, split into detection (to acquire) and load-and-verify (warm page cache) |
| Goodput | Useful steps / executed steps per run, always printed next to the completed-job count; also useful steps per wall second |
| Skipped saves, deleted files | From worker and GC logs |
| Artifact bytes | Directory size sampled every second; bytes written |
| Worker peak RSS | `VmHWM` |
| Correctness | Digest equals reference; invariant checker; every referenced digest present and valid on disk; duplicate effects |

Each cell reports n, median, minimum, and maximum; E-A2 also reports p95. No
significance test is claimed. Raw rows go to `raw.jsonl`; `summary.md` is
generated from them.

### Hypotheses (stated before the data)

- **HA1:** Jobs without checkpointing are not measurably slower.
- **HA2:** Save cost grows about linearly with state size, so overhead at a
  fixed interval grows with it and falls as the interval grows. At 256 MiB and
  1 s it is expected to exceed 10%.
- **HA3:** With valid checkpoints, recomputed steps per kill are at most `K`
  and about `K/2` on average; time to resume is dominated by lease detection,
  not by loading.
- **HA4:** Under the E-A3 schedule, with the same retry limits, goodput is higher
  with checkpointing; at the harsher period some jobs without it do not
  complete.
- **HA5:** No fault produces a wrong result or a dangling reference.

A hypothesis the data contradict is reported as contradicted.

## Invariants and failure semantics

- **Blocking:** a digest mismatch, invariant violation, duplicate effect, or a
  dangling reference not caused by the injected deletion stops Phase A until
  explained and fixed.
- In **on** cells, retries and lease expirations caused by checkpointing (large
  synchronous saves, commits waiting during GC) are results: they stay in the
  data and are counted. In **off** cells of no-fault experiments, and for
  causes unrelated to checkpointing in any cell, such a run is excluded,
  listed, and explained. A run whose cause cannot be determined is kept.
  Errored runs are listed with their error.
- No completed run is discarded or rerun to improve a number.

## Acceptance criteria

Thresholds are pre-registered criteria, not predictions.

| ID | Criterion | Requirement | Experiment | Blocking |
| --- | --- | --- | --- | --- |
| AC-A1 | Release build, persistent PostgreSQL and artifact directory, settings and `fdatasync` latency recorded for every run | protocol | all | yes |
| AC-A2 | Paired capacity ratio (Phase A / before), median >= 0.95 in each cell | NFR-A1 | E-A0 | no |
| AC-A3 | Overhead ratio at 64 MiB and about 5 s interval, median <= 1.10; the full curve reported | NFR-A2 | E-A1 | no |
| AC-A4 | Recomputed steps <= `K` in every kill with a valid newest checkpoint | NFR-A3 | E-A2 | no |
| AC-A5 | p95 load-and-verify, warm page cache, <= 1 s at 64 MiB | NFR-A3 | E-A2 | no |
| AC-A6 | Median goodput of **on** >= 0.8 and >= 1.5 x **off** | NFR-A4 | E-A3 (main period) | no |
| AC-A7 | Every completed job equals its reference digest; 0 invariant violations; 0 duplicate effects | NFR-A5 | E-A1 to E-A4 | yes |
| AC-A8 | 0 dangling or invalid references under production settings, except those injected | NFR-A6 | E-A2 to E-A4 | yes |
| AC-A9 | <= 2 rows per job; peak RSS <= 2 x state + 100 MiB; artifact bytes within the NFR-A7 bound | NFR-A7 | E-A1, E-A3 | no |
| AC-A10 | Every planned run accounted for; results against the hypotheses and unmet criteria reported | protocol | all | yes |
| AC-A11 | Each experiment reproduces from one documented command | protocol | all | yes |

### Run protocol

- **Quiet-host gate:** a run starts only when other processes use at most 1
  core over 2 s. Host load during the window is recorded and flagged, not used
  to exclude; a sensitivity table shows medians with and without flagged runs.
- **Order:** all runs of an experiment are interleaved in a seeded random order
  (seed 1); paired runs run back to back.
- Each run uses a fresh schema and a fresh artifact directory; `ANALYZE` before
  checks.
- The GC grace is the default (2 min) except in E-A3 (30 s) and E-A4.

### Reporting negative results

Unmet criteria appear in the summary's first table as "not met", with data.
Thresholds are not edited after data exist. Unfavourable cells are not
omitted. A missed target may start a follow-up (for example the asynchronous
checkpointing trigger in the PRD); it is a separate decision.

## Implementation map

| Piece | File |
| --- | --- |
| Harness | `scripts/bench_phase_a.py`, `tests/bench/test_bench_phase_a.py` |
| E-A0 | `scripts/bench_phase_a.py`, one `scripts/bench_capacity.py` run per cell |
| Database | `docker-compose.bench.yml`, `scripts/bench-db.sh` |
| Results | `docs/benchmarks/phase-a/` |

Choices the method leaves open, fixed in the harness before any measured run:

- E-A1 and E-A2 use the coordinator's default lease (10 s) and reclaim interval
  (1 s); E-A4 uses 1 s and 100 ms. The workers' RPC deadline is 5 s, or 0.5 s
  under a 1 s lease.
- `steps` and `K` come from one calibration run per state size: 60 s and the
  interval divided by the measured step time.
- E-A2's kill time is the first step plus the seeded fraction of the
  uninterrupted run time, the same for both arms of a pair.
- "Time to resume" ends when the next attempt logs its first completed step.
- E-A3 jobs have distinct seeds, so their blobs are not shared.
- E-A4 state is 4 MiB and a job about 8 s; corrupt and missing blobs are two
  cells each (newest, both), so 20 repetitions apply to each.

## Operating and testing

Commands will be listed in `summary.md` next to each result. Harness logic is
unit-tested and smoke-tested before measured runs.

## Trade-offs and limitations

- One host: load generator, PostgreSQL, and workers share CPU and disk.
- A WSL2 virtual disk; flush and throughput differ on other storage.
- One synthetic workload with uniform step time and incompressible state.
- SIGKILL does not exercise power loss.
- Loads are measured with a warm page cache only. Dropping caches needs root,
  and a per-file `posix_fadvise` in the WSL guest does not empty the host's
  cache of the virtual disk, so no cold figure could be claimed.
- Small repetition counts; only ranges are reported.

## Related documents

- [Phase A PRD](../../../_bmad-output/planning-artifacts/phase-a/prd.md), [architecture](../../../_bmad-output/planning-artifacts/phase-a/architecture.md)
- [Stage 0 methodology](../stage-0/methodology.md)

## Amendments

1. **2026-12-27, before any measured run: E-A0 baseline.** No commit on `main`
   is both after the I5 fix and before the first Phase A change: the first one
   (`cf4faa2`, a SHA-256 helper library) precedes the fix (`ab6fea7`). The
   baseline is `e077807`, the last commit before the first Phase A change to a
   binary's behaviour (`946b7e8`). It contains the helper, which no job path
   uses.
2. **2026-12-28, after the measured run: marker bytes in AC-A9.** The sampler
   counted the store's identity file (`epochflow-blobstore`, 82 to 84 bytes of
   `system_identifier=... database=... schema=...`) as artifact bytes. As
   pre-registered, AC-A9 was therefore **not met** in 107 of 140 E-A1 and E-A3
   runs, every one by exactly the marker size, including **off** runs that write
   no blob. The marker is store metadata, not artifact bytes as NFR-A7 means
   them, so the sampler now leaves it out, and rows from this run have it
   subtracted at aggregation: in each, the first sample holds the marker alone
   (82 to 84 bytes, nothing referenced). With it subtracted, no run exceeds the
   bound. The raw rows are unchanged; the threshold is unchanged.
