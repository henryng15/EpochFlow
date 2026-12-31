# EpochFlow

**A fault-tolerant distributed job execution engine for C++ workloads.**

EpochFlow assigns background jobs to independent workers, persists execution
state, and recovers safely when workers crash, pause, or lose network access.
It is a learning-focused systems project: the goal is to make distributed-systems
failure semantics explicit and verifiable, rather than to clone a production
cloud platform.

## Why it exists

A timeout or lost acknowledgement does not prove a job failed. A worker may have
already performed an external side effect before the coordinator retries it.
EpochFlow explores how a job engine can recover from those ambiguous failures
without letting stale workers overwrite newer work or blindly duplicating an
operation.

## Core guarantees

- **Durable job state:** job lifecycle information survives coordinator restarts.
- **Leased execution:** a worker owns a job only until its lease expires; it must
  renew while working.
- **Fencing:** every assignment has a monotonically increasing generation. A
  stale worker cannot commit a result after a newer assignment exists.
- **Idempotent operations:** retryable logical side effects use an operation ID
  so a retry returns the existing outcome instead of creating another one.
- **Resumable execution:** a long task can save checkpoints, committed under
  its generation, so a later attempt resumes instead of starting over
  (`task=train`).
- **Explicit uncertainty:** an unconfirmed external request is not automatically
  treated as failed. It may be marked `UNKNOWN` until reconciliation is possible.

These guarantees do not provide magical exactly-once execution. Duplicate
*attempts* remain possible after failures; EpochFlow prevents or deduplicates the
effects it owns and makes unsupported external guarantees visible.

## Scope

One C++20 coordinator, independent C++20 workers, gRPC/Protobuf between them,
and PostgreSQL for durable jobs, leases, generations, and operations. Job
states: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `UNKNOWN`. Fault-injection
tests cover crashes, pauses, duplicate delivery, coordinator restarts, lost
acknowledgements, and damaged or missing checkpoints.

Out of scope: multi-region consensus, autoscaling, Kubernetes scheduling,
custom storage engines, and exactly-once guarantees for third-party APIs.

## Architecture

EpochFlow has **one coordinator**, multiple independent worker processes and
PostgreSQL. Workers pull jobs over gRPC; the database holds the durable state.
The provider is a file-backed simulator for testing external effects. With
`--blob-dir`, a shared artifact directory holds checkpoint blobs.

![Distributed deployment: client, coordinator, PostgreSQL, independent workers and the artifact directory](docs/diagrams/architecture.svg)

### What happens to one job?

For example, submit a payment for Alice. EpochFlow saves job `#42`, then a
worker claims and executes it:

![Concrete execution of payment job #42](docs/diagrams/job-execution-example.svg)

### Two workers, one job

Both workers can ask for work at once. PostgreSQL atomically claims a pending
job for one assignment; the other worker can claim a different job or wait.

![Two workers competing for one job through the coordinator and PostgreSQL](docs/diagrams/concurrent-claim.svg)

### Inside a worker

The lease is a time-limited assignment, not a permanent lock. While a task
runs, the worker periodically renews it over gRPC.

![Worker polls, executes a task, renews its lease and reports](docs/diagrams/worker-flow.svg)

### What if a worker crashes?

After the lease expires, another worker can retry. Its new generation protects
the job from a late result from `w1`.

![Lease recovery: worker w1 is replaced by worker w2](docs/diagrams/recovery-flow.svg)

The old assignment is fenced after reclaim changes the job's state. A result
that arrives after the deadline but *before* reclaim may still be accepted.
If no attempts remain, the job becomes `FAILED` instead of being retried.

### What if the worker loses its lease mid-task?

By default the task is only asked to stop. With `--isolation=process` the worker
kills the task's process group, then classifies how the attempt ended; an
unconfirmed external operation becomes `UNKNOWN` (after a lost lease, through
reclaim).

![Cancelling and classifying an isolated task](docs/diagrams/phase-b-cancellation.svg)

### What if the coordinator stops?

With PostgreSQL, committed jobs and lease deadlines survive a coordinator
restart. After restart, the reclaimer checks for expired leases.

![Coordinator restart preserves job and lease state in PostgreSQL](docs/diagrams/coordinator-restart.svg)

There is one coordinator, so requests are unavailable while it is down. Without
`--dsn`, the in-memory store is lost on restart.

### Which task runs?

Job `#42` takes the payment path. Other payloads can use the echo or external
path instead.

![Worker task choices: echo, payment or simulated external provider](docs/diagrams/task-paths.svg)

A further task, `task=train`, runs a deterministic training-like computation
(not shown above; [payload](docs/operations.md#job-payloads)). With `--blob-dir`
on the coordinator and workers, pointing at one directory, it saves checkpoints
and a later attempt resumes from the newest valid one. The Compose demo shares
that directory as a volume. Upgrade all workers together before using a build
that changes its codec version.

### What if an external payment is uncertain?

EpochFlow holds the job for an operator instead of blindly charging again.

![External effect: intent, provider, confirmation or operator review](docs/diagrams/external-summary.svg)

The [diagram walkthrough](docs/architecture.md#diagram-walkthrough) expands
the worker, coordinator, recovery and side-effect paths. Use
[Quick start](#quick-start) to run the payment example.

## Status

| Status | What it means |
| --- | --- |
| **Done** | The job engine, PostgreSQL storage, lease recovery and fault-injection demo work. |
| **Done** | Phase A: checkpoints, resumable execution, artifact garbage collection and the stall limit. |
| **Done** | Uncertain external payments are held for review; an operator can record the confirmed outcome. |
| **Done** | [Phase B](docs/architecture.md#phase-b-process-isolation): `--isolation=process` runs each job in its own process and kills it on lease loss; it can also limit a task's time and memory. |
| **Done** | [Phase B measurements](docs/benchmarks/phase-b/report.md): the default-mode gate was not met (AC-B6, a frozen worker's task is reaped only after it resumes), so `thread` stays the default and `process` is opt-in. |
| **Deferred** | A decision trace and an AI document-processing example. |

See [Phase 2](docs/phase-2.md) for the detailed plan and evidence.

## Results

All numbers come from one WSL2 laptop (16 vCPU) with PostgreSQL 16 in Docker on
the same host. They are not production numbers.

### Capacity (Stage 0)

Release build, persistent PostgreSQL, zero simulated work, no faults: about 360
echo jobs/s with one worker, about 3,200 with 16 workers and a database pool of
16, and at best about 4,000 echo / 2,800 payment jobs/s (32 workers, pool 32).
The limit is per-job round-trip latency at low concurrency, then the database
pool and WAL commit flushing. See the
[Stage 0 summary](docs/benchmarks/stage-0/summary.md) and its
[methodology](docs/benchmarks/stage-0/methodology.md).

### Correctness under faults (Phase 2)

[Phase 2 benchmark matrix](docs/benchmarks/phase-2/summary.md). Conditions:
**Debug build, PostgreSQL on tmpfs (no durable flush), 30 + 30 ms simulated work
per job, 1 s lease**, and a random worker killed (SIGKILL) or frozen past its
lease (SIGSTOP) every 0.5 s. Each seed runs both modes on the same jobs and
chaos schedule; **naive** differs only in sending a fresh operation id per
attempt, like a client without idempotency keys.

- **Coverage:** 5 cells x 20 seeds x 2 modes = 200 runs, plus a single-worker
  stress test (1 worker, 1000 jobs, seeds 1-3, 6 runs) reported separately.
  No run failed.
- **Correctness:** EpochFlow had **0 duplicate effects, $0 overcharge, and 0
  invariant violations in all 103 of its runs** (206 runs counting both modes).
  Naive duplicated effects in 97 of 100 main-grid runs (1,010 duplicate ledger
  entries).
- **Throughput ratio:** the median paired ratio (EpochFlow / naive, same seed)
  is 1.00 to 1.09 per cell. It compares a stable with a fresh operation id on
  the same code path; it does **not** measure what EpochFlow's guarantees cost.
  The jobs/s below are dominated by the simulated work and the chaos, not by
  dispatch capacity.
- **Recovery:** pooled median 1.0 s with 3 or 6 workers (about one lease);
  1.8 s with a single worker, which must itself restart or resume.
- **Reproduced:** Stage 0 reran the 200 main-grid runs with a Release build and
  persistent PostgreSQL ([E5](docs/benchmarks/stage-0/summary.md#e5-phase-2-chaos-workload-under-release-and-persistent-storage)):
  EpochFlow had 0 duplicate effects, $0 overcharge, and 0 invariant violations
  in 100 runs; naive duplicated effects in 100 of 100 (1,037 duplicate
  entries). The median paired ratio was 1.00 in every cell.

The table below is Phase 2's:

| Workers x jobs (20 seeds) | Runs with duplicates, EpochFlow / naive | Naive overcharge, median (max) | Throughput median, EpochFlow / naive (jobs/s) | Paired throughput ratio, median (range) |
| --- | --- | --- | --- | --- |
| 1 x 200 | 0 / 20 | $13.50 ($19.00) | 4.6 / 4.7 | 1.00 (0.70 to 1.41) |
| 3 x 200 | 0 / 20 | $4.00 ($8.00) | 26.3 / 28.2 | 1.00 (0.60 to 1.30) |
| 3 x 1000 | 0 / 20 | $21.00 ($29.00) | 30.4 / 29.8 | 1.01 (0.91 to 1.12) |
| 6 x 200 | 0 / 17 | $2.00 ($4.00) | 60.9 / 61.0 | 1.00 (0.39 to 1.18) |
| 6 x 1000 | 0 / 20 | $10.50 ($14.00) | 74.9 / 72.8 | 1.09 (0.80 to 1.19) |

In the stress test, naive duplicated 70 to 75 effects per run and EpochFlow
none, at 3.7 to 4.3 jobs/s in both modes. A few runs in both modes end with one
job `FAILED` after its three attempts were all interrupted. See the summary for
p95, spread, and limitations.

### Checkpoints (Phase A)

Same laptop, Release build, persistent PostgreSQL
([methodology](docs/benchmarks/phase-a/methodology.md)). Many runs were flagged
as having other CPU load on the host.

- **Faults:** 300 of 300 fault-injection runs passed
  ([E-A4](docs/benchmarks/phase-a/e-a4/summary.md); 73 flagged).
- **No checkpointing:** echo throughput relative to the pre-Phase-A build
  (`e077807`) had a median paired ratio of 1.006 with 1 worker and 0.995 with 16
  (5 repetitions each; 10 of 20 runs flagged, including every 16-worker run;
  [E-A0](docs/benchmarks/phase-a/e-a0/summary.md)).
- **Overhead:** a 64 MiB state saved every 5 s made a 60 s job 3.2% slower
  (median; target <= 10%). At 256 MiB every 1 s it was 50% slower, with
  serialization the largest part of a save
  ([E-A1](docs/benchmarks/phase-a/e-a1/summary.md)).
- **Recovery:** after a kill, at most one save interval of steps was recomputed
  (at most `K`). Resume still took about 9 s, nearly all of it lease-expiry
  detection; loading a 64 MiB checkpoint took 107 ms
  ([E-A2](docs/benchmarks/phase-a/e-a2/summary.md)).
- **Goodput under repeated kills:** with a kill every 10 s, 0.91 with
  checkpoints and 0.22 without. With a kill every 3 s, 0.61 with and 0.00
  without; there, one job per run never finished even with checkpoints
  ([E-A3](docs/benchmarks/phase-a/e-a3/summary.md)).
- All acceptance criteria were met; AC-A9 only after correcting how artifact
  bytes were measured. Hypotheses, negative results and run events are in the
  [Phase A report](docs/benchmarks/phase-a/report.md).

### Process isolation (Phase B)

`thread` stays the default: the pre-registered gate was not met, because
reclaim-to-reaped of a frozen worker includes the freeze (AC-B6, up to 9549.1 ms
against 1200 ms). `--isolation=process` is opt-in.

- **Recovery:** p95 after a task crash was 11 to 13 ms, against about 1 s
  (1 s lease) and 10 s (10 s lease) in thread mode
  ([E-B1](docs/benchmarks/phase-b/e-b1/summary.md)).
- **Cost:** 3 to 4 ms added per job. With zero work, throughput was 0.50 to
  0.61 of thread mode; with 100 ms of work, 0.96 to 0.99.
- Criteria, negative results and incidents are in the
  [Phase B report](docs/benchmarks/phase-b/report.md)
  ([methodology](docs/benchmarks/phase-b/methodology.md)).

## Quick start

Requires Ubuntu 24.04 (or WSL2), Docker, and the apt packages listed in
[ADR 0001](docs/decisions/0001-cpp-toolchain-and-dependencies.md).

**Docker only** (no local build needed):

```bash
scripts/demo-docker.sh --down     # build, run, kill and freeze workers, check invariants
```

To kill a worker in the middle of a training job and watch another resume from
its checkpoint, follow the [resume demo](docs/operations.md#resume-demo).

**Local build and tests:**

```bash
cmake --preset dev && cmake --build --preset dev
scripts/test-db.sh up
EPOCHFLOW_DSN="$(scripts/test-db.sh dsn)" ctest --preset dev     # all 200+ tests
scripts/bench.py --bin build/bin --dsn "$(scripts/test-db.sh dsn)" --mode compare
```

**Run it by hand:**

```bash
build/bin/epochflow-coordinator --dsn="$(scripts/test-db.sh dsn)" &
build/bin/epochflow-worker --worker-id=w1 --work-ms=200 &
build/bin/epochflow-worker --worker-id=w2 --work-ms=200 &
build/bin/epochflowctl wait $(build/bin/epochflowctl submit \
  --payload="task=payment;account=alice;amount_cents=500" --count=10)
```

Add `--isolation=process` to a worker to run each job in its own
`epochflow-task` process, killed if the worker loses the lease (default:
`thread`; [details](docs/operations.md#process-isolation)).

See [operations](docs/operations.md) for flags, payloads, the `UNKNOWN`
runbook, and the benchmark.

## Documentation

- [Architecture](docs/architecture.md): components and data/control flows
- [Invariants](docs/invariants.md): safety properties and their enforcement
- [Protocol](docs/protocol.md): gRPC API semantics, errors, retry safety
- [Storage](docs/storage.md): PostgreSQL schema, transactions, migrations
- [Operations](docs/operations.md): running the binaries, configuration, logs
- [Testing](docs/testing.md): test layers, fault-injection scenarios, invariant checks
- [Phase 2](docs/phase-2.md): confirmation and reconciliation fixes, benchmark matrix
- [Benchmark results](docs/benchmarks/phase-2/summary.md): Phase 2 matrix, raw runs, environment
- [Stage 0 capacity](docs/benchmarks/stage-0/summary.md): dispatch capacity and bottleneck
- [Phase A results](docs/benchmarks/phase-a/summary.md): acceptance criteria, faults, capacity
- [Phase A report](docs/benchmarks/phase-a/report.md): hypotheses, negative results, run events
- [Phase B results](docs/benchmarks/phase-b/summary.md): acceptance criteria, default-mode gate
- [Phase B report](docs/benchmarks/phase-b/report.md): hypotheses, negative results, run events
- [Decisions](docs/decisions/): ADRs
- [Diagrams](docs/diagrams/README.md): D2 sources and how to re-render them

Contribution and agent working rules are in [`AGENTS.md`](AGENTS.md).
