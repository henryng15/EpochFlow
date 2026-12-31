# Phase B benchmark report

## Purpose

States what the Phase B run measured against the hypotheses and acceptance
criteria of the [methodology](methodology.md), including unfavourable results
and the events that affected the run. The numbers come from the generated
[summary](summary.md) and each experiment's `summary.md` and `raw.jsonl`; this
page adds interpretation only. They describe one machine and do not transfer to
others.

**Outcome:** `--isolation=thread` stays the default. AC-B6, one of the gate
criteria, is not met.

## Setup

- Commit `122da3c`, Release build, PostgreSQL 16.15 on port 15433 with `fsync`
  and `synchronous_commit` on, order seed 1; E-B0 baseline `763a000`.
- Host: WSL2, Intel Core Ultra 7 255H, 16 logical CPUs, 20001 MiB, ext4. It is
  shared with other projects' workloads; the harness waited for a quiet host
  before each run.
- From [`run-phase-b.sh`](run-phase-b.sh), 2026-12-29 23:47 to 2026-12-31
  04:16 including the waits and one outage
  ([log](run-phase-b.log)).
- 1478 runs planned, 1478 completed, 0 excluded, 0 errored or missing in the
  final data. Replaced and moved attempts are listed under
  [Incidents](#incidents-and-excluded-data).
- **Thread**, **process**: `--isolation=thread` or `process`, same binary.
  **Flagged** run: more than 1 core went to other processes during the run.

## Results by criterion

| Criterion | Result | Evidence |
| --- | --- | --- |
| AC-B1 | met | settings in each `environment.json` |
| AC-B2 | met | thread / baseline, paired median 0.955 to 1.036 |
| AC-B3 | met | process / thread at 100 ms of work, 0.962 to 0.986 |
| AC-B4 | met | 3.000 ms (echo) and 4.000 ms (payment) added per job at W = 1 |
| AC-B5 | met | p95 recovery 11.1 to 13.1 ms in process mode |
| AC-B6 | **not met** | chaos reclaim-to-reaped maximum 9549.1 ms (limit 1200); see below |
| AC-B7 | met | 0 of 80 fixtures not stopped or misclassified; overshoot at most 3.0 ms |
| AC-B8 | met | fd change 0, 0 zombies or leftovers, RSS growth 0.0 MiB |
| AC-B9 | met | 0 failed results in 1438 completed runs; 10 exhausted chaos jobs reported apart |
| AC-B10 | met | 0 surviving task processes in 1232 completed runs |
| AC-B11 | met | 10 of 10 experiments, every run accounted for |
| AC-B12 | met by the author's check; independent reviewer confirmation pending | the summary says "inconclusive" because it is a reviewer's check; each `environment.json` `command` matches the command in [operations](../../operations.md) (DSN redacted as `$DSN`) |

**Recovery (AC-B5, [E-B1](e-b1/summary.md)).** p95 in ms:

| Signal | Lease 1 s: process | thread | Lease 10 s: process | thread |
| --- | --- | --- | --- | --- |
| SIGKILL | 11.6 | 1005.5 | 13.1 | 10227.7 |
| SIGSEGV | 12.2 | 1058.2 | 11.9 | 10249.6 |
| SIGABRT | 11.1 | 1123.8 | 12.8 | 10257.0 |

The arms kill different things: process mode kills the task, thread mode the
worker, which is restarted at once, because there a task crash is a worker
crash.

**Cost per job ([E-B2a](e-b2a/summary.md), [E-B2b](e-b2b/summary.md),
[E-B2c](e-b2c/summary.md)).** Process / thread throughput, paired median:

| Cell | Zero work | 100 ms of work |
| --- | --- | --- |
| echo, 1 worker | 0.497 | 0.973 |
| echo, 16 workers | 0.558 | 0.962 |
| payment, 1 worker | 0.542 | 0.973 |
| payment, 16 workers | 0.612 | 0.986 |

For `train` (E-B2c) the ratios are 1.003 and 0.992 (long job, checkpoints off
and on) and 0.995 and 0.988 (short job).

**Cancellation (AC-B6, [E-B4](e-b4/summary.md), [E-B6](e-b6/summary.md),
[chaos](e-b6-chaos/summary.md)).** Every component but one is within its limit:

| Component | Measured | Limit |
| --- | --- | --- |
| Cooperating task, `lose-lease` / `drop-renewals` | 5.0 / 4.0 ms | 200 ms |
| Ignoring `SIGTERM`, with or without grandchildren | 1002.0 to 1003.0 ms | 1200 ms |
| One call in flight | 324.0 ms | 1700 ms |
| Reclaim-to-reaped, E-B4 and E-B6, 239 values | max 595.2 ms | 1200 ms |
| Reclaim-to-reaped, chaos, 1142 values | **max 9549.1 ms** | 1200 ms |

The 1142 chaos values come from the 206 process-arm runs (both bench modes):
median 821.0 ms, p95 2707.4 ms, maximum 9549.1 ms; 156 exceed 1200 ms and 138
exceed 2200 ms.

The cause is the freeze. A chaos pause `SIGSTOP`s the worker and its task group
for at least 1.5 leases, and the methodology fixed before any measurement that
reclaim-to-reaped of a frozen worker includes the freeze and that AC-B6 reads it
([amendment 2](methodology.md#amendment-2), item 4). The supervisor lives inside
the worker, so a frozen worker cannot enforce cancellation until it is resumed,
while the coordinator reclaims the job during the freeze. With the worker's
pause subtracted (items 30 and 31: reported, judged by no criterion) the median
is about 0.5 ms and the maximum 36.1 ms, against the 2200 ms bound of
[ADR 0012](../../decisions/0012-task-cancellation-and-classification.md).

Some values are several times one 1.5-lease pause. The harness
(`scripts/bench.py`, `Chaos`) resumes a worker only at its next chaos event,
and that event can pause the same worker again at once, so successive pauses
may chain. This is read from the code: the raw rows keep only event counts, so
it is not checked event by event.

This is a limit on timeliness of in-worker supervision, not a correctness
failure. The task group is frozen too, so it does no work during the freeze; its
proxied calls pass through the frozen supervisor, and a stale generation is
fenced on resume. HB5 is not contradicted: 0 failed results, 0 surviving tasks,
0 duplicate effects and 0 extra charges. AC-B6 is a gate criterion but not a
blocking one.

**Negative reclaim-to-reaped.** The value is the time of the task's
group-reaped log line minus the time the coordinator reclaimed the attempt
(`job_attempts.finished_at` with `LEASE_EXPIRED` in E-B6, the `reclaimed` log
line in E-B4). Negative means the worker had killed and reaped the task before
the coordinator reclaimed the job: the supervisor cancels as soon as a renewal
fails or is refused, which can be well before the lease expires. The medians of
`coordinator_kill` (-842.9 ms) and `lease_lost_short` (-202.8 ms), and of the
cooperating E-B4 cells (-740.0 and -735.5 ms), are of this kind. In the two E-B6
cells the harness had killed or stopped the coordinator, which could not reclaim
meanwhile, so these values do not show how much earlier than the lease expiry
the task died.

## Gate decision

`--isolation=process` becomes the default only if every gate criterion (AC-B3,
B4, B5, B6, B7, B8, B9, B10) is met
([gate](methodology.md#default-mode-gate)). AC-B6 is not met, so the default
stays `thread`, and process mode is opt-in with `--isolation=process`. The gate
was not relaxed after seeing the results, and the frozen-worker reading was
fixed before measuring (amendment 2, items 4 and 31).

## Results against the hypotheses

**HB1, thread mode not measurably slower than before: not contradicted.** The
paired medians are 0.955 to 1.036. The spread is wide: single pairs range from
0.389 to 1.396, and 20 of 40 runs are flagged.

**HB2, process recovery in tens of ms, thread at least the remaining lease:
supported.** p95 is 11.1 to 13.1 ms in process mode, and about 1.0 to 1.1 s
(lease 1 s) and 10.2 to 10.3 s (lease 10 s) in thread mode.

**HB3, roughly constant cost per job: supported.** 3 to 4 ms added at W = 1.
It halves throughput at zero work and costs 1 to 4% at 100 ms. The share of
process startup in it was not measured separately.

**HB4, cooperating cancellation in ms, non-cooperating about the grace:
supported.** 4 to 5 ms and about 1002 ms with a 1 s grace.

**HB5, no duplicate effect, invariant violation or surviving task: not
contradicted.** All 420 E-B6 fault runs passed, and no run of the epochflow
bench mode failed a check.

## Negative and unfavourable results

- **AC-B6 is not met** (above).
- **Zero-work throughput drops to 0.497 to 0.612** of thread mode. No threshold
  applies, but it is a real cost for very short jobs. CPU per job also rises: at
  1 worker 4.577 against 1.575 ms (echo) and 5.987 against 2.414 ms (payment).
  At 100 ms of work and 16 workers it is 5.131 against 2.729 ms and 6.028
  against 3.748 ms.
- **Attempt exhaustion in chaos.** 6 of 55000 jobs in thread mode and 4 of
  55000 in process mode ended `FAILED` because injected faults ended every
  attempt. They are reported apart and not counted against AC-B9
  (amendment 2, item 32).
- **Naive bench mode** had 2511 duplicates in chaos. It runs without
  idempotency to show what fencing and operation ids prevent, and counts against
  no criterion.

## Trade-offs and limitations

- **Frozen workers.** Stale code of a frozen worker is not killed until the
  worker resumes. Fencing, not the supervisor, protects state during the freeze.
- **Grandchildren after a worker `SIGKILL` survive**
  ([invariant I18](../../invariants.md)), and descendants that leave the process
  group are not contained. This is outside what AC-B10 counts.
- **Per-job process cost** is large relative to very short jobs.
- One shared WSL2 host: 225 of 1478 runs are flagged and included; each
  experiment's summary has a sensitivity table. Small repetition counts and no
  confidence intervals; log timestamps limit latency resolution to about 1 ms;
  tasks are synthetic.

**Possible future work, not decided:** a reaper outside the worker, or a
redefinition of AC-B6 for frozen workers. Either needs a new amendment
registered in advance and a new run; this run's verdict does not change.

## Incidents and excluded data

- **Docker outage.** At about 23:51 on 2026-12-30, with the host overloaded by
  other projects (15-minute load average about 17 to 19), Docker Desktop's WSL
  engine stopped. 12 E-B2b attempts errored and were replaced on resume, each
  explained in [`e-b2b/explanations.json`](e-b2b/explanations.json) and listed in
  the summary.
- **E-B2c and E-B3 rerun.** Their 40 and 6 attempts had all errored in the
  outage and recorded empty durability settings, so the resume refused them
  ("durability differs"). The folders were moved, not deleted, to
  [E-B2c](aborted/e-b2c-docker-outage-2026-12-31/summary.md) and
  [E-B3](aborted/e-b3-docker-outage-2026-12-31/summary.md) under `aborted/`, and
  both experiments ran again from the start at the same commit, after Docker was
  restarted (about 02:31) and the database settings were checked.
- **Duration.** Measurement spans 2026-12-29 23:47 to 2026-12-31 04:16 because
  of waits for a quiet host and the outage.

## Reproduction

`run-phase-b.sh` runs every experiment in order.
[Operations](../../operations.md) lists one command per experiment.

## Related documents

- [Methodology](methodology.md), including the amendments
- [Generated summary](summary.md)
- [Phase A report](../phase-a/report.md)
- [ADR 0010](../../decisions/0010-process-per-task-supervisor.md),
  [ADR 0012](../../decisions/0012-task-cancellation-and-classification.md)
- [Testing](../../testing.md)
