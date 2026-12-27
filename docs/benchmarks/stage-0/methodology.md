# Stage 0 benchmark methodology

## Purpose

Defines, before any measured run, how Stage 0 measures EpochFlow's capacity,
compares it with the naive baseline, and looks for the bottleneck. It also
fixes the acceptance criteria. Results go in [summary.md](summary.md); this
page changes only through a dated amendment at the end, never by editing a
criterion after the data exist.

## Context and terminology

The [Phase 2 matrix](../phase-2/summary.md) answered a correctness question
(does a stable operation id prevent duplicate effects under chaos?). Three
properties of its setup keep it from saying anything about capacity:

| Phase 2 condition | Consequence |
| --- | --- |
| Debug build (`build/`, `CMAKE_BUILD_TYPE=Debug`, no optimization) | CPU costs are inflated by an unknown factor |
| PostgreSQL data in tmpfs (`docker-compose.test.yml`) | `fdatasync` is a no-op (measured 0 µs vs about 0.4 ms on the persistent volume), so no commit paid for durability |
| `work_ms = 30` and `work_after_effect_ms = 30` per job, 1 to 6 workers | At most about 100 jobs/s of sleep before the engine does anything; throughput measured the sleep |

The naive mode also does the same database work as EpochFlow mode; it only
sends a fresh operation id per attempt. A paired throughput ratio near 1.00 is
therefore expected by construction and shows that a stable id is free. It does
not show that leases, fencing, or durable state are free.

Terms used below:

- **Configuration:** a build (Release or Debug) plus a store (PostgreSQL on the
  persistent volume, PostgreSQL on tmpfs, or the in-memory store).
- **W:** number of worker processes. **P:** coordinator PostgreSQL connection
  pool size (`--db-pool-size`).
- **Capacity:** jobs completed per second with a backlog that never runs out
  and zero simulated work, so every second is spent in EpochFlow, gRPC, and
  PostgreSQL.
- **Echo job:** `AcquireJob` and `CompleteJob`, two RPCs and two
  transactions. **Payment job:** echo plus `ApplyLedgerOperation`, three RPCs
  and three transactions. **Naive payment:** payment with a fresh operation id
  per attempt (`idempotency=off`).

## Design

### Environment

One machine: Intel Core Ultra 7 255H (16 logical CPUs), about 20 GB RAM,
Windows with WSL2 (Ubuntu 24.04), Docker Desktop. PostgreSQL 16 runs in a
container on the same host. Every process (PostgreSQL, the coordinator, all
workers, and the load harness) shares the same 16 CPUs, so at high W the
workers compete with the system they load. That limitation applies to every
number in Stage 0.

| Store | How | Durability |
| --- | --- | --- |
| `persistent` | `docker-compose.bench.yml`, named volume (ext4 on a virtual disk) | defaults: `fsync`, `synchronous_commit`, `full_page_writes` on; `fdatasync` about 0.4 ms (`scripts/bench-db.sh fsync`) |
| `tmpfs` | `docker-compose.test.yml` | same settings, but the flush does nothing |
| `memory` | coordinator without `--dsn` | none (reference point only) |

Builds come from `cmake --preset release` (`-O3 -DNDEBUG`, `build-release/`)
and `cmake --preset dev` (Debug, `build/`). The harnesses read
`CMAKE_BUILD_TYPE` from the build tree, record it with every run, and refuse
a non-Release build unless `--allow-debug` is given, which only the Debug
ablation uses.

No build, test suite, or other heavy work runs during a measured experiment.

### Capacity run (`scripts/bench_capacity.py`)

Each run uses a fresh schema and a fresh coordinator (lease 10 s, reclaim
1 s, the defaults):

1. Insert a backlog of 60,000 PENDING jobs (40,000 before amendment 1) of one task type with SQL (the
   in-memory store uses `epochflowctl submit` from 8 parallel clients), then
   `ANALYZE` and `CHECKPOINT`, so every run starts with the same table
   statistics and no dirty-page backlog. Setup is not measured.
2. Start W workers with zero simulated work. Ignore a 2 s warm-up, then
   measure for 8 s.
3. Throughput = reports of success accepted by the coordinator inside the
   window (worker log timestamps, same host clock) divided by 8 s.
4. During the window, record the CPU time of the coordinator, the workers,
   and the PostgreSQL container (cgroup `cpu.stat`), plus the WAL and commit
   counters (`pg_stat_wal`, `pg_stat_database`).
5. Stop workers with SIGTERM (each finishes its current job), then check
   correctness: no retries, lease expirations, or rejected reports; no
   duplicate ledger entry in payment mode; the SQL invariant checker reports
   nothing.

Runs are interleaved in a seeded random order (seed 1), so slow drift in the
host (thermal state, background load) spreads over all cells instead of
biasing one. Paired tasks (payment and naive payment for the same cell and
repetition) run back to back.

A pilot of five drain runs (3,000 echo jobs, Release, persistent) calibrated
these parameters. They are reported here and nowhere else:

| W | P | Drain throughput (jobs/s) |
| --- | --- | --- |
| 1 | 4 | 212 |
| 4 | 4 | 1,050 |
| 16 | 4 | 1,152 |
| 16 | 16 | 2,575 |
| 64 | 16 | 2,612 |

At 2,600 jobs/s a fixed-count drain lasts about a second, so the runs are
time-boxed instead. The backlog of 40,000 covers 15 s at that rate. A run that
empties its backlog before the window ends is invalid.

### Experiments

| ID | Question | Configurations | Tasks | W | P | Repetitions |
| --- | --- | --- | --- | --- | --- | --- |
| E1 | Capacity as a function of W and P | Release, persistent | echo, payment | 1, 2, 4, 8, 16, 32, 64 | 1, 2, 4, 8, 16, 32 | 3 |
| E2 | EpochFlow against the naive baseline with no chaos, at saturation | Release, persistent | payment, naive payment (paired) | 1, 4, 16, 64 | 4, 16 | 5 |
| E3 | How much do build type and storage change the result? | Release and Debug, each with persistent, tmpfs, memory | echo, payment | 1, 16 | 16 | 5 |
| E4 | Where is the time spent? (diagnostic) | Release, persistent; and Release, persistent with `synchronous_commit=off` | echo, payment | 1, 16, 64 | 4, 16 | 1 |
| E5 | Does Phase 2's correctness result hold under Release and persistent storage, and what is the paired throughput ratio there? | Release, persistent | Phase 2 chaos workload, both modes | Phase 2 grid | default (4) | 20 seeds |

- **E4 is diagnostic only.** It enables `pg_stat_statements`,
  `track_wal_io_timing`, and server-side sampling of `pg_stat_activity` wait
  events every 100 ms. That instrumentation can slow the system, so E4 is
  never used for a throughput figure. `synchronous_commit=off` can lose
  recently acknowledged commits on a PostgreSQL crash. That breaks invariant
  I6, so it is never a supported setting. It appears only as a measurement
  probe: if throughput rises a lot without it, commit flush latency is on the
  critical path.
- **E5** reruns the Phase 2 design exactly (`bench_matrix.py`: cells 1x200,
  3x200, 3x1000, 6x200, 6x1000; seeds 1-20; lease 1 s; reclaim 100 ms; work
  30 ms + 30 ms; chaos every 0.5 s, 60% kills), changing only the build and the
  storage. Phase 2's one-worker 1,000-job stress cell is not repeated. It
  measured chaos rather than EpochFlow, and it took about 4.5 minutes per run.
- **E3 Debug + tmpfs** reproduces Phase 2's conditions, so the size of the
  correction is itself measured.

### Metrics

| Metric | Definition |
| --- | --- |
| Throughput | Accepted success reports in the 8 s window / 8 s |
| Acquired-to-reported latency | Worker log time from `acquired` to `reported success`, for reports in the window: task execution plus the remaining RPCs, excluding the acquire RPC itself; p50, p95, p99 |
| CPU cores | CPU-seconds used in the window / 8 s, per component |
| Commits per WAL flush | `xact_commit` delta / `wal_sync` delta: above 1 means group commit is batching flushes |
| Wait-event share (E4) | Share of 100 ms samples of active client backends in each (state, wait event); `CPU` means running with no wait event |
| Paired ratio (E2, E5) | EpochFlow throughput / naive throughput for the same cell and repetition or seed |

Each cell reports n, the median, the minimum, and the maximum. With 3 to 5
repetitions no percentile or significance test is claimed. Raw rows go to
`raw.jsonl`; `summary.md` is generated from them by the harness.

### Hypotheses (stated before the data)

- **H1:** With one worker, throughput is limited by the latency of sequential
  round trips and commits, not by CPU. This is falsified if one worker uses
  close to a full core in some component.
- **H2:** With many workers, throughput is capped near P / (transaction
  time), because each RPC holds one pooled connection for a whole
  transaction, including its commit flush. This is falsified if throughput at
  fixed W stops rising with P well before CPU or flush limits are visible.
- **H3:** Once the pool is large enough, the limit moves to WAL flushing or to
  CPU (PostgreSQL or the coordinator). E4 and E3 decide which, or show that
  neither does.

A hypothesis that the data contradict is reported as contradicted.

## Invariants and failure semantics

Benchmarks never relax a guarantee. In E1 to E3 and E5, correctness is checked
after every run:

- **Blocking:** any EpochFlow-mode run with a duplicate ledger entry, an
  overcharge, or an invariant violation stops Stage 0. The cause is
  investigated and fixed before any capacity claim.
- **Excluded but listed:** a run with retries, lease expirations, or rejected
  reports in a no-chaos experiment means the system was overloaded past its
  lease. It is excluded from the throughput statistics, listed, and
  explained. A run that exhausted its backlog, or errored, is excluded and
  listed the same way.
- No completed run is discarded or rerun to improve a number. A design change
  is recorded as a revision in `environment.json`, as in Phase 2.

## Acceptance criteria

| ID | Criterion |
| --- | --- |
| AC0.1 | A Release preset exists. Every Stage 0 run records its build type, and the harnesses refuse a Debug build without `--allow-debug`. |
| AC0.2 | Benchmarks run on PostgreSQL with a persistent volume and default durability. Its settings and `fdatasync` latency are recorded. |
| AC0.3 | E1 to E5 complete with raw rows, `environment.json`, and a generated summary. Every planned run is accounted for: complete, excluded with a reason, or failed with its error. |
| AC0.4 | No EpochFlow-mode run in E1 to E3 or E5 has a duplicate effect, an overcharge, or an invariant violation (blocking). |
| AC0.5 | The bottleneck is named with at least two independent kinds of evidence, for example an ablation and wait events or CPU accounting, with H1 to H3 each marked supported, contradicted, or inconclusive. |
| AC0.6 | The capacity and baseline comparisons are reported with n, median, and range, including results that are unfavourable to EpochFlow. |
| AC0.7 | Unsupported or misleading performance statements in `README.md`, `docs/phase-2.md`, and the Phase 2 summary are corrected. Phase 2 data stay published, labelled with their conditions. |
| AC0.8 | Each experiment reproduces from one documented command against the committed harness. |

## Implementation map

| Piece | File |
| --- | --- |
| Release preset | `CMakePresets.json` (`release`) |
| Persistent database | `docker-compose.bench.yml`, `scripts/bench-db.sh` |
| Capacity harness (E1 to E4) | `scripts/bench_capacity.py`, `tests/bench/test_bench_capacity.py` |
| Chaos matrix (E5) | `scripts/bench_matrix.py`, `scripts/bench.py` |
| Results | `docs/benchmarks/stage-0/` (`e1-capacity/`, `e2-paired/`, `e3-ablation/`, `e4-diagnostic/`, `e5-chaos/`) |

## Operating and testing

Commands are listed in [summary.md](summary.md) next to each result, and in
[operations](../../operations.md#benchmark-database). The harness logic is
unit-tested (`bench.capacity_logic`) and smoke-tested end to end
(`bench.capacity_smoke`).

## Trade-offs and limitations

- A single host: the load generator, PostgreSQL, and EpochFlow share CPUs, and
  there is no network between them. Results describe this laptop, not a
  deployment.
- A virtual disk under WSL2 has its own flush behaviour; a bare-metal NVMe or a
  cloud volume would differ.
- Zero-work jobs isolate engine overhead. Real jobs that run for seconds make
  per-job overhead negligible, which is what Phase 2's 60 ms jobs showed.
- With 3 to 5 repetitions per cell, small differences (about 5%) are within
  noise; only the range is reported.

## Related documents

- [Phase 2 benchmark matrix](../phase-2/summary.md)
- [Operations: benchmark database](../../operations.md#benchmark-database)
- [Architecture](../../architecture.md)
- [Storage](../../storage.md)

## Amendments

### 1. 2026-12-26, before any E1 to E5 run

Calibration and exploratory probes (none of them reported as results)
changed five things:

1. **Backlog 40,000 to 60,000.** With its acquire fixed (item 2), the
   in-memory store ran at about 2,850 echo jobs/s. A 12 s window at that rate
   leaves too little margin under 40,000.
2. **In-memory acquire made O(log n)** (commit `a163b45`). It scanned every
   job, finished ones included, under the store mutex, so its throughput fell
   as each run progressed. As a no-durability reference it would have measured
   that scan.
3. **Quiet-host gate and contamination check.** Other sessions on this
   machine were running race-detector test suites (load average about 11)
   during the probes. Each run now waits until other processes use at most
   1 core (measured over 2 s with no benchmark process running) and records
   host CPU in the window. A run where other processes averaged more than
   1 core is excluded as "host busy". Probe numbers taken under that load are
   discarded.
4. **Wait events cover all client backends, idle included.** An idle
   connection waiting in `Client:ClientRead` is PostgreSQL waiting for the
   coordinator, which is part of the answer. The wait-event share is therefore
   over every sampled client backend, not only active ones.
5. **New hypothesis H4 and two E4 additions.** A probe of the coordinator
   showed fewer than 30 threads and no churn with 1 worker. With 32 workers it
   showed thousands of threads created per second (a lower bound from polling
   `/proc/<pid>/task`), with both stores, while the coordinator used only about
   1.2 of 16 cores and throughput stopped rising with W.
   - **H4:** the gRPC synchronous server's default thread management (it
     keeps 1 to 2 polling threads and creates and retires a handler thread per
     burst of requests) limits throughput at high W.
   - E4 records coordinator thread churn in every diagnostic run.
   - E4 adds a diagnostic configuration: a coordinator built from a scratch
     worktree (not committed) that raises the gRPC sync-server poller limits
     (`MIN_POLLERS`, `MAX_POLLERS`, `NUM_CQS`). If churn disappears and
     throughput rises, H4 is supported causally. Any product change that
     follows is a separate, later decision.
   - E4 also records the PostgreSQL round-trip latency (`pgbench`, `SELECT 1`,
     one client): about 0.17 ms from the WSL host through Docker Desktop's
     forwarded port, against 0.06 ms inside the container. Each job makes
     roughly 8 to 10 round trips, so this host-specific cost is part of H1.

### 2. 2026-12-27, after E1 and part of E2 and E3 (post hoc)

This amendment was written after data existed. Each change below says what
was found, what changes, and which rows it touches. No row was dropped for
its value. Rows set aside are kept in a separate file with the reason.

1. **"Host busy" became a flag, not an exclusion.** The pre-run gate
   (amendment 1, item 3) stays: a run starts only when other processes use at
   most 1 core. The in-window rule did not work. Its "other" CPU also contains
   the benchmark's own network softirq and Docker port-forward proxy, which
   grow with throughput: about 1.1 cores below 300 jobs/s and about 2.0 above
   1,500. Nearly every fast E1 run tripped it.
   - Before changing the rule, its effect was checked on the existing data.
     Dropping flagged runs moved cell medians by 1% (21% at most) in E1 and by
     0% (7.5% at most) in E3.
   - The correlation between idle load before a run and that run's deviation
     from its cell median was -0.14 in E1 and 0.08 in E3.
   - Each report now counts flagged runs and lists, for every cell that has
     any, the median with and without them ("Sensitivity: host-busy flag").
2. **Stale Release binary for the in-memory store.** `build-release` was
   built before commit `a163b45` (the O(log n) in-memory acquire of
   amendment 1, item 2) and was not rebuilt until after E1. Every `rel-memory`
   run therefore measured the old O(n) scan.
   - Those rows are moved to `e3-ablation/invalid-memory-rows.jsonl`, each
     with its reason.
   - The PostgreSQL rows are unaffected. `a163b45` changed only the in-memory
     store (`src/store/in_memory_job_store.*`), and no other C++ source has
     changed since the binary was built.
   - The Release build was rebuilt from `d4311cb` and passed the full suite
     (234 tests) before any further run.
3. **The in-memory store needs a larger backlog.** Once fixed, the store runs
   at about 15,000 to 20,000 jobs/s with 16 workers (Debug, per-second counts
   from worker logs). It empties a 60,000-job backlog in 3 to 4 s, before most
   of the 2 s + 8 s window. All `dbg-memory` runs with 16 workers were
   correctly flagged "backlog exhausted". Their window throughput (about
   2,000 to 3,900 jobs/s) is the tail of a drain and means nothing; payment
   looked faster than echo only because its drain ended later.
   - Every in-memory cell now runs with a 500,000-job backlog, in its own
     output directory. The harness refuses to mix backlogs in one directory.
     E3's memory cells move to `e3-ablation-memory/`. E4's memory cells
     (`rel-memory`, `probe-memory`) move to `e4-memory/`.
   - The `dbg-memory` runs with 1 worker did not exhaust the backlog. They
     are set aside with the others, so that one backlog covers every
     in-memory cell.
   - A side result: with no database, the coordinator and its gRPC server
     handled at least 15,000 jobs/s with 16 workers. That bounds H4 and is
     reported with it.
4. **Correctness checks refresh planner statistics first.** The backlog is
   analyzed while `job_attempts` is empty. With those statistics the SQL
   checker took 43.5 s on 40,000 attempts; after `ANALYZE` it took 0.64 s
   on the same data. Before the fix, 13 E1 runs and 10 E3 runs failed with a
   30 s checker timeout, and one cleanup timeout stopped the E3 harness at
   run 93 of 120.
   - The harness now runs `ANALYZE` before the checks.
   - The checker runs under a server-side `statement_timeout` of 600 s.
   - A cleanup failure is recorded on the row and no longer stops the harness.
   - Failed runs are retried on resume, as before. No measured value was
     involved.
