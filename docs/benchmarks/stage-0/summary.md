# Stage 0 capacity results

## Purpose

How many jobs per second EpochFlow dispatches on one machine, what limits it,
and how that differs from the Phase 2 throughput numbers. The design,
hypotheses, and acceptance criteria were fixed in the
[methodology](methodology.md) before the measured runs; two dated amendments
there record what changed afterwards.

**Status:** E1 to E5 are complete and accounted for. AC0.1 to AC0.8 are met,
with the caveats in [Acceptance criteria](#acceptance-criteria).

## Context and terminology

- **Capacity:** jobs completed per second with a backlog that does not run out
  and zero simulated work (2 s warm-up, 8 s window). **W** is the number of
  worker processes, **P** the coordinator's database pool size.
- **Echo job:** acquire and complete. **Payment job:** echo plus one ledger
  operation. **Naive payment:** payment with a fresh operation id per attempt.
- Tables show the median (minimum-maximum) in jobs/s. Per-cell detail
  (latency, CPU, counters) is in each experiment's `summary.md`.

### Conditions

| Item | Value |
| --- | --- |
| Machine | Intel Core Ultra 7 255H (16 logical CPUs), 20,001 MiB, WSL2 (kernel 6.18), Docker Desktop |
| PostgreSQL | 16.15 in a container on the same host; `fsync`, `synchronous_commit`, `full_page_writes` on; persistent named volume (`pg_test_fsync`: `fdatasync` 304 µs per 8 kB write) unless a table says otherwise |
| Build | Release (`-O3 -DNDEBUG`) unless a table says Debug |
| Coordinator | lease 10 s, reclaim 1 s |
| Sharing | PostgreSQL, coordinator, workers, and harness share the 16 CPUs; no network between them |
| Other load | Other sessions on the host ran Go race tests. Each run waited for a quiet host; load during the window is flagged, not excluded (amendment 2) |

## Answer in one paragraph

On this laptop, with Release binaries and durable PostgreSQL, one worker
completes about 360 echo or 235 payment jobs/s at any pool size. At 16 workers
and a pool of 16 it is about 3,200 echo and 2,300 payment jobs/s; the best
measured cells are about 4,000 echo and 2,800 payment jobs/s (32 workers, pool
32). At low concurrency the limit is the latency of each job's sequential round
trips and commits. At high concurrency it is first the database pool and then
WAL commit flushing. The coordinator's CPU, the gRPC threading model, and the
build type did not set the limit. These figures describe this machine only.

## Design: results per experiment

Coverage: E1 252 of 252 runs, E2 80 of 80, E3 80 PostgreSQL and 40 in-memory,
E4a 24, E4 in-memory 12, E4b 12, E5 200. No saturated run was overloaded or
exhausted its backlog, and no EpochFlow-mode correctness check failed. Errored attempts are listed under
[Limitations](#trade-offs-and-limitations).

### E1: capacity against workers and pool

Release, persistent PostgreSQL, n = 3 per cell. Data:
[`e1-capacity/`](e1-capacity/summary.md), which also has P = 2.

![E1: median jobs/s by worker count and pool size, echo and payment](figures/e1-throughput.svg)

**Echo**

| W | P=1 | P=4 | P=8 | P=16 | P=32 |
| --- | --- | --- | --- | --- | --- |
| 1 | 367 (361-368) | 357 (357-361) | 366 (365-373) | 361 (335-368) | 369 (356-374) |
| 8 | 409 (380-440) | 1,406 (1,392-1,414) | 2,185 (2,156-2,206) | 2,049 (1,930-2,181) | 2,090 (2,057-2,203) |
| 16 | 379 (190-408) | 1,364 (1,129-1,407) | 2,401 (2,364-2,445) | 3,163 (709-3,304) | 3,258 (3,055-3,320) |
| 32 | 412 (410-414) | 1,392 (1,145-1,396) | 2,391 (2,105-2,445) | 3,263 (3,260-3,399) | 4,044 (3,878-4,148) |
| 64 | 319 (269-392) | 1,194 (1,081-1,394) | 2,210 (2,151-2,386) | 3,471 (3,451-3,515) | 4,008 (3,992-4,139) |

**Payment**

| W | P=1 | P=4 | P=8 | P=16 | P=32 |
| --- | --- | --- | --- | --- | --- |
| 1 | 229 (228-242) | 230 (186-232) | 228 (210-238) | 237 (225-241) | 236 (169-238) |
| 8 | 277 (253-279) | 842 (834-879) | 1,431 (1,418-1,453) | 1,403 (1,396-1,409) | 1,401 (1,393-1,416) |
| 16 | 254 (252-255) | 873 (846-893) | 1,523 (1,436-1,572) | 2,292 (2,232-2,302) | 2,255 (1,978-2,297) |
| 32 | 250 (244-272) | 851 (830-892) | 1,523 (1,289-1,539) | 2,297 (1,949-2,322) | 2,785 (2,760-2,825) |
| 64 | 253 (244-264) | 851 (834-916) | 1,494 (1,445-1,520) | 2,268 (1,963-2,363) | 2,758 (2,750-2,788) |

- With P = 1, echo stays at about 320 to 410 jobs/s whatever W is.
- At W = 16, echo rises from 379 (P = 1) to 2,401 (P = 8): about 6 times the
  throughput for 8 times the connections. Beyond 8 the gains are smaller.
- Small pools turn extra workers into queueing: echo W = 64, P = 1 has a
  median acquired-to-reported p50 of 88 ms, against 1 ms with one worker.
- From W = 32 to 64 at P = 32, throughput no longer rises (echo 4,044 to
  4,008). At P = 16 it still rises a little (3,263 to 3,471).
- Commits per WAL flush rise from 1.0 (W = 1) to about 3.5 (P = 16, W = 16)
  and 5 (P = 32, W = 32): PostgreSQL group commit.
- Some minima are far below their median (for example 709 at echo W = 16,
  P = 16). With n = 3 they are reported, not explained.

![E1: CPU cores by component at pool 16](figures/e1-cpu.svg)

At P = 16 total busy CPU is about 8 of 16 cores from W = 16 upward. At echo
W = 32: PostgreSQL 3.1 cores, "other" 2.8 (none of the measured components:
network softirq, Docker's port-forward proxy, the harness, host load),
coordinator 1.5, workers 1.1.

### E2: EpochFlow against the naive mode, no chaos

Release, persistent PostgreSQL, 5 back-to-back pairs per cell. The ratio is
payment / naive payment throughput. Data: [`e2-paired/`](e2-paired/summary.md).

![E2: paired throughput ratio per worker count and pool](figures/e2-paired.svg)

| W | P | Pairs | Ratio median | Min-max |
| --- | --- | --- | --- | --- |
| 1 | 4 | 5 | 1.03 | 0.97-1.08 |
| 1 | 16 | 5 | 0.98 | 0.96-1.27 |
| 4 | 4 | 5 | 0.97 | 0.93-1.04 |
| 4 | 16 | 5 | 1.02 | 1.00-1.06 |
| 16 | 4 | 5 | 1.00 | 0.99-1.05 |
| 16 | 16 | 5 | 1.08 | 0.87-1.56 |
| 64 | 4 | 5 | 0.99 | 0.97-1.00 |
| 64 | 16 | 5 | 0.98 | 0.91-1.02 |

**What this ratio measures.** Naive mode runs the same code path and database
work; it differs only by a fresh operation id per attempt (`scripts/bench.py`).
With no faults there is one attempt per job, so a ratio near 1.00 is expected
by construction. It shows that a stable operation id costs nothing measurable
compared with a fresh one. It does **not** measure what leases, fencing,
idempotency records, or durable state cost compared with a system without them.
The two modes differ in correctness only under faults (Phase 2, and E5).

The widest ranges are partly host noise. The 1.27 maxima come from pairs with
a run at 3.7 to 4.9 "other" cores (about 2 is normal at that speed). The 1.56
pair (W = 16, P = 16, repetition 1) was split across a restart of the run
queue, its naive half running before the stop. The 0.87 minimum has ordinary
host load and is unexplained.

### E3: build type and storage

P = 16, n = 5. Data: [`e3-ablation/`](e3-ablation/summary.md) (PostgreSQL) and
[`e3-ablation-memory/`](e3-ablation-memory/summary.md) (in-memory store, no
pool, backlog 500,000).

![E3: throughput by build type and storage](figures/e3-ablation.svg)

| Configuration | Echo W=1 | Echo W=16 | Payment W=1 | Payment W=16 |
| --- | --- | --- | --- | --- |
| Release, persistent | 347 (314-374) | 3,223 (3,070-3,405) | 228 (225-241) | 2,193 (2,065-2,254) |
| Debug, persistent | 338 (317-372) | 3,159 (3,073-3,334) | 222 (206-229) | 2,154 (2,123-2,194) |
| Release, tmpfs | 537 (473-552) | 4,677 (4,583-4,710) | 357 (329-367) | 2,977 (2,919-3,053) |
| Debug, tmpfs | 505 (461-521) | 4,366 (4,104-4,422) | 323 (284-338) | 2,836 (2,722-2,997) |
| Release, in-memory | 3,305 (3,118-3,465) | 23,565 (21,889-25,190) | 2,341 (2,265-2,428) | 16,012 (15,723-16,507) |
| Debug, in-memory | 2,308 (1,923-2,742) | 20,269 (19,522-20,606) | 1,841 (1,680-1,854) | 13,619 (13,467-13,955) |

- **Build type:** on persistent PostgreSQL, Release and Debug medians differ by
  3% or less. On tmpfs Release is 5 to 11% faster; in memory, 16 to 43%.
- **Storage:** tmpfs (`fdatasync` costs nothing) is 36 to 57% faster than the
  persistent volume. Commits per WAL flush stay near 1.0 on tmpfs.
- **Durability and database:** the in-memory store is about 7 times faster at
  W = 16 (23,565 against 3,223 echo). It has no durability and no database, so
  it is a reference point, not an alternative and not a comparison with another
  system.

### E4a: diagnosis on PostgreSQL

One repetition per cell with `pg_stat_statements`, WAL timing, and wait
sampling. The instrumentation perturbs throughput, so **no figure here is a
capacity figure**. Data: [`e4-diagnostic/`](e4-diagnostic/summary.md).

Share of sampled client backends at P = 16:

| State and wait | Echo W=1 | Payment W=1 | Echo W=16 | Payment W=16 |
| --- | --- | --- | --- | --- |
| idle, `Client:ClientRead` | 60.1% | 60.8% | 21.7% | 23.4% |
| idle in transaction, `Client:ClientRead` | 10.1% | 12.0% | 18.3% | 19.7% |
| active, `LWLock:WALWrite` | not in top 6 | not in top 6 | 32.4% | 28.7% |
| active, `IO:WALSync` | 16.5% | 11.4% | 5.1% | 6.0% |

At W = 1 the listed statements average about 0.02 to 0.07 ms.

`synchronous_commit=off` probe at P = 16. **It breaks invariant I6 (an
acknowledged change can be lost if PostgreSQL crashes) and is never a
supported setting**; it only shows whether commit flushing is on the critical
path.

| Task, W | Default | `synchronous_commit=off` | Change |
| --- | --- | --- | --- |
| echo, 1 | 359 | 514 | +43% |
| payment, 1 | 239 | 328 | +37% |
| echo, 16 | 3,081 | 4,524 | +47% |
| payment, 16 | 1,910 | 2,939 | +54% |
| echo, 64 | 3,418 | 4,395 | +29% |
| payment, 64 | 2,227 | 2,951 | +33% |

### E4: gRPC poller probe, in-memory store

One repetition, diagnostic. The probe is a coordinator built with
`NUM_CQS=4`, `MIN_POLLERS=8`, `MAX_POLLERS=64`; it is not committed. Data:
[`e4-memory/`](e4-memory/summary.md).

| Echo, W | Default: jobs/s, coordinator cores, threads created/s | Probe: the same |
| --- | --- | --- |
| 16 | 24,718, 0.94, about 1,400 | 19,153, 2.56, 0 |
| 64 | 20,143, 1.09, about 1,300 | 11,393, 2.17, 8 |

The default server does create about 1,400 threads per second (a lower bound).
Removing that churn made the coordinator slower and use more CPU.

### E4b: poller probe on PostgreSQL

The same probe against persistent PostgreSQL, one diagnostic repetition per
cell, compared with E4a's product build under the same instrumentation. Single
repetitions: read the direction only. Data: [`e4-pollers/`](e4-pollers/summary.md);
the probe build is reproducible from [its patch](e4-pollers/README.md).

| Task, W, P | Product: jobs/s, threads created/s | Probe: jobs/s, threads created/s |
| --- | --- | --- |
| echo, 1, 4 | 330, 0 | 363, 0 |
| echo, 1, 16 | 359, 0 | 283, 0 |
| echo, 16, 4 | 1,326, 590 | 1,081, 0 |
| echo, 16, 16 | 3,081, 3,598 | 2,517, 0 |
| echo, 64, 4 | 1,369, 594 | 1,339, 0 |
| echo, 64, 16 | 3,418, 3,812 | 3,109, 0 |
| payment, 1, 4 | 201, 0 | 116, 0 |
| payment, 1, 16 | 239, 0 | 156, 0 |
| payment, 16, 4 | 880, 540 | 807, 0 |
| payment, 16, 16 | 1,910, 3,260 | 2,218, 0 |
| payment, 64, 4 | 702, 466 | 731, 0 |
| payment, 64, 16 | 2,227, 3,670 | 2,322, 1 |

The churn is gone, and throughput did not improve: the probe is lower in 8 of 12
cells and higher in 4 (echo W=1 P=4; payment W=16 P=16, W=64 P=4 and P=16).

### E5: Phase 2 chaos workload under Release and persistent storage

Phase 2's main grid (5 cells x 20 seeds x 2 modes, 1 s lease, 30 + 30 ms of
simulated work, a worker killed or frozen every 0.5 s), rerun with a Release
build and persistent PostgreSQL. The one-worker 1,000-job stress cell was not
planned, as the methodology states. Data:
[`e5-chaos/`](e5-chaos/summary.md).

**Coverage:** 200 of 200 runs, no failed run.

**Correctness** (main grid, E5 beside [Phase 2](../phase-2/summary.md)):

| Measure | E5 EpochFlow | E5 naive | Phase 2 EpochFlow | Phase 2 naive |
| --- | --- | --- | --- | --- |
| Runs | 100 | 100 | 100 | 100 |
| Runs with duplicate effects | 0 | 100 | 0 | 97 |
| Duplicate ledger entries | 0 | 1,037 | 0 | 1,010 |
| Overcharge | $0 | $1,037 | $0 | $1,010 |
| Invariant violations | 0 | 0 | 0 | 0 |
| Jobs not completed (of 52,000) | 4, in 3 runs | 4, in 4 runs | 8, in 8 runs | 8, in 8 runs |

A job not completed is one that ended `FAILED` after all three attempts were
interrupted. **`FAILED` does not mean the effect did not happen:** in E5's three
EpochFlow runs with such jobs, the ledger still holds one entry for every job,
including the `FAILED` ones.

**Throughput and recovery.** jobs/s here is dominated by the 30 + 30 ms of work
and the chaos, not by dispatch capacity. The ratio has the same meaning as in
[E2](#e2-epochflow-against-the-naive-mode-no-chaos): a stable against a fresh
operation id on the same code path. It is not the cost of EpochFlow's
guarantees. Phase 2 also ran on a different kernel with less memory, so the two
columns are not a controlled comparison of build or storage.

| Workers x jobs | jobs/s median, EpochFlow / naive: E5 | Phase 2 | Paired ratio median (range): E5 | Phase 2 | Recovery p50 / p95 (s), EpochFlow, E5 | Phase 2 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 x 200 | 4.2 / 4.3 | 4.6 / 4.7 | 1.00 (0.93-1.04) | 1.00 (0.70-1.41) | 1.81 / 6.09 | 1.84 / 6.03 |
| 3 x 200 | 25.8 / 26.2 | 26.3 / 28.2 | 1.00 (0.96-1.18) | 1.00 (0.60-1.30) | 1.02 / 1.78 | 1.03 / 1.35 |
| 3 x 1000 | 28.2 / 27.8 | 30.4 / 29.8 | 1.00 (0.93-1.05) | 1.01 (0.91-1.12) | 1.02 / 1.12 | 1.02 / 1.12 |
| 6 x 200 | 62.0 / 60.0 | 60.9 / 61.0 | 1.00 (0.78-1.25) | 1.00 (0.39-1.18) | 1.01 / 1.09 | 1.02 / 1.10 |
| 6 x 1000 | 67.9 / 68.4 | 74.9 / 72.8 | 1.00 (0.93-1.05) | 1.09 (0.80-1.19) | 1.03 / 1.09 | 1.02 / 1.09 |

## Bottleneck analysis

| Hypothesis | Verdict | Evidence |
| --- | --- | --- |
| H1: with one worker, latency of sequential round trips and commits limits throughput, not CPU | **Supported** | No component is near a core at W = 1 (PostgreSQL 0.32, coordinator 0.13, worker 0.08). PostgreSQL mostly waits for the client (E4a). tmpfs (E3) and `synchronous_commit=off` (E4a) both raise W = 1 throughput, so commit flush latency is part of each job's round-trip chain |
| H2: with many workers, throughput is capped near P / transaction time | **Supported up to P of about 8** | At fixed W, throughput rises with P while connections are scarce (less than proportionally), and latency queues at small P (E1). Above 8 to 16 other limits take over |
| H3: with a large enough pool, the limit moves to WAL flushing or CPU | **Supported for WAL flushing; CPU is not the limit** | `LWLock:WALWrite` is the largest active wait at W = 16, P = 16; `synchronous_commit=off` gives +47% and +54%; tmpfs +45% and +36% at W = 16; group commit batches 3.5 to 5 commits per flush; about half the cores are busy |
| H4: the gRPC sync server's thread churn limits throughput at high W | **Contradicted** | Removing the churn lowered in-memory throughput (E4) and did not raise it on PostgreSQL (E4b, single repetitions) |

**Bottleneck on this host** (AC0.5, from ablation, wait events, and CPU
accounting): dispatch capacity is set by (a) per-job round-trip latency at low
concurrency and (b) the database pool, then WAL commit flushing, at high
concurrency. It is not set by the coordinator's CPU, the gRPC threading model,
or the build type.

For scale on (a): a job takes about 2.8 ms (echo) or 4.3 ms (payment) with one
worker. `pgbench SELECT 1` with one client takes 0.106 ms through Docker
Desktop's forwarded port against 0.044 ms over the in-container socket
([measurement](e4-diagnostic/round-trip-and-fsync.txt); an earlier probe, quoted
in amendment 1, gave 0.17 and 0.06 ms). A job makes roughly 8 to 10 such round
trips, so part of the W = 1 figure is specific to this host.

## Compared with the Phase 2 numbers

[Phase 2](../phase-2/summary.md) reported about 4.6 to 75 jobs/s. Stage 0 is
**not an improvement over those numbers**: it measures something else.

| Condition | Phase 2 | Stage 0 capacity |
| --- | --- | --- |
| Build | Debug | Release |
| PostgreSQL storage | tmpfs | persistent volume |
| Simulated work per job | 30 ms + 30 ms | none |
| Faults | kill or pause every 0.5 s, 1 s lease | none, 10 s lease |
| Workers | 1, 3, 6 | 1 to 64 |

60 ms of sleep allows one worker at most about 17 jobs/s, and six about 100,
before the engine does anything; chaos and lease recovery lower that further.
So Phase 2's jobs/s measured the sleep and the chaos, not dispatch capacity.
E3 shows that the other two differences do not explain the gap: Debug against
Release changes little on PostgreSQL, and tmpfs made Phase 2's storage faster,
not slower. The Phase 2 machine also differed (kernel 6.6, 9,944 MiB).

Phase 2's correctness result (no duplicate effect in any EpochFlow run) stands
under its stated conditions, and [E5](#e5-phase-2-chaos-workload-under-release-and-persistent-storage)
reproduced it with a Release build and persistent PostgreSQL.

## Invariants and failure semantics

No guarantee was relaxed for E1 to E3 or E5; `synchronous_commit=off` appears only in
E4a's diagnostic probe. Across E1 to E3 there was no retry, lease expiry,
rejected report, duplicate ledger entry, or invariant violation in the included
runs. The SQL checks (ledger duplicates, invariants) apply to PostgreSQL runs
only; in-memory runs are checked for rejected reports.

## Acceptance criteria

| ID | Criterion (short) | Status | Evidence |
| --- | --- | --- | --- |
| AC0.1 | Release preset; build type recorded; Debug refused without `--allow-debug` | Met | `release` preset in `CMakePresets.json`; `build_type` in every `environment.json`; `require_release` in `scripts/bench_matrix.py`, also used by the capacity harness |
| AC0.2 | Persistent volume, default durability, settings and `fdatasync` latency recorded | Met | Settings in each `environment.json`; `fdatasync` 304 µs in [`round-trip-and-fsync.txt`](e4-diagnostic/round-trip-and-fsync.txt), recorded with the results (measured once, not per experiment) |
| AC0.3 | E1 to E5 complete; every planned run accounted for | Met | Complete: E1 252, E2 80, E3 80 + 40, E4a 24, E4 in-memory 12, E4b 12, E5 200 (700 runs). 23 errored attempts were rerun and stay in `raw.jsonl`; set-aside rows are kept with reasons (amendment 2) |
| AC0.4 | No duplicate effect, overcharge, or invariant violation in EpochFlow mode (blocking) | Met | None in E1 to E3 or in E5's 100 EpochFlow runs. In-memory runs have no SQL check |
| AC0.5 | Bottleneck named with two kinds of evidence; H1 to H3 marked | Met | [Bottleneck analysis](#bottleneck-analysis) |
| AC0.6 | n, median, range, including unfavourable results | Met | Tables above: the in-memory and tmpfs gaps, low minima, ratios below 1, jobs not completed, E5 jobs/s below Phase 2 in several cells |
| AC0.7 | Misleading performance statements corrected; Phase 2 data kept and labelled | Met | `README.md` Results, `docs/phase-2.md` correction note, note atop the Phase 2 summary |
| AC0.8 | Each experiment reproduces from one command against the committed harness | Met, with caveats | Commands below. The E4 probe also needs the committed patch ([README](e4-pollers/README.md)). E5's recorded command names the wrong database; the queue script and logs show which one was used ([E5 command](#e5-command-note)) |

## Operating and testing

From the repository root. Build with `cmake --preset release && cmake --build
--preset release` (and the `dev` preset for Debug). The recorded commands write
every DSN as `$DSN`: use `$(scripts/bench-db.sh dsn)` for `*-persistent*`
configurations and `$(scripts/test-db.sh dsn)` for `*-tmpfs` ones. Run nothing
else heavy at the same time. After `run`, generate the summary with
`scripts/bench_capacity.py aggregate --out <dir>`.

```sh
scripts/bench-db.sh up && scripts/test-db.sh up

# E1
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e1-capacity \
    --config rel-persistent=build-release/bin,$DSN \
    --pg-container rel-persistent=epochflow-bench-postgres-1 \
    --tasks echo,payment \
    --workers 1,2,4,8,16,32,64 \
    --pool 1,2,4,8,16,32 \
    --reps 3 \
    --backlog 60000

# E2
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e2-paired \
    --config rel-persistent=build-release/bin,$DSN \
    --pg-container rel-persistent=epochflow-bench-postgres-1 \
    --tasks payment,payment-naive \
    --workers 1,4,16,64 \
    --pool 4,16 \
    --reps 5 \
    --backlog 60000

# E3, PostgreSQL
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e3-ablation \
    --allow-debug \
    --backlog 60000 \
    --config rel-persistent=build-release/bin,$DSN \
    --config rel-tmpfs=build-release/bin,$DSN \
    --config dbg-persistent=build/bin,$DSN \
    --config dbg-tmpfs=build/bin,$DSN \
    --pg-container rel-persistent=epochflow-bench-postgres-1 \
    --pg-container dbg-persistent=epochflow-bench-postgres-1 \
    --pg-container rel-tmpfs=epochflow-test-postgres-1 \
    --pg-container dbg-tmpfs=epochflow-test-postgres-1 \
    --tasks echo,payment \
    --workers 1,16 \
    --pool 16 \
    --reps 5

# E3, in-memory
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e3-ablation-memory \
    --allow-debug \
    --backlog 500000 \
    --config rel-memory=build-release/bin,memory \
    --config dbg-memory=build/bin,memory \
    --tasks echo,payment \
    --workers 1,16 \
    --pool 16 \
    --reps 5

# E4a
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e4-diagnostic \
    --diagnose \
    --backlog 60000 \
    --config rel-persistent=build-release/bin,$DSN \
    --config rel-persistent-async=build-release/bin,$DSN \
    --pg-options rel-persistent-async=-csynchronous_commit=off \
    --pg-container rel-persistent=epochflow-bench-postgres-1 \
    --pg-container rel-persistent-async=epochflow-bench-postgres-1 \
    --tasks echo,payment \
    --workers 1,16,64 \
    --pool 4,16 \
    --reps 1

# E4, in-memory probe
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e4-memory \
    --diagnose \
    --backlog 500000 \
    --config rel-memory=build-release/bin,memory \
    --config probe-memory=/tmp/probe-pollers/build-release/bin,memory \
    --tasks echo,payment \
    --workers 1,16,64 \
    --pool 16 \
    --reps 1

# E4b, PostgreSQL probe
scripts/bench_capacity.py run \
    --out docs/benchmarks/stage-0/e4-pollers \
    --diagnose \
    --backlog 60000 \
    --config probe-persistent=/tmp/probe-pollers/build-release/bin,$DSN \
    --pg-container probe-persistent=epochflow-bench-postgres-1 \
    --tasks echo,payment \
    --workers 1,16,64 \
    --pool 4,16 \
    --reps 1

# E5
scripts/bench_matrix.py run \
    --bin build-release/bin \
    --dsn="$(scripts/bench-db.sh dsn)" \
    --out docs/benchmarks/stage-0/e5-chaos \
    --seeds 1-20 \
    --workers 1,3,6 \
    --jobs 200,1000 \
    --exclude 1:1000
```

For both probe runs, build `/tmp/probe-pollers` (commit `3a4d263` plus the patch)
and export the variables as in [`e4-pollers/README.md`](e4-pollers/README.md).

<a id="e5-command-note"></a>**E5 command.** The `command` field in `e5-chaos/environment.json` and
`e5-chaos/summary.md` reads `scripts/test-db.sh dsn` (the tmpfs database). At
the time, `bench_matrix.py` wrote that text whatever `--dsn` it was given; it is
not the value used. The run used the persistent benchmark database
(`scripts/bench-db.sh dsn`), as the command above shows. The evidence is the
queue script and its logs, committed as [`run-stage0.sh`](run-stage0.sh),
[`run-stage0-part1.log`](run-stage0-part1.log) and
[`run-stage0-part2.log`](run-stage0-part2.log); the recorded durability
settings are the same for both databases. The harness now records the real
command line and the database host, port and name (commit `4f24382`), and
`environment.json` carries a `database` field and a note to that effect.

Figures: `scripts/plot_stage0.py`
([details](figures/README.md)).

## Trade-offs and limitations

- One laptop, WSL2 and Docker Desktop, load generator and system on the same
  CPUs, virtual disk. Not production, cloud, or bare-metal numbers.
- Zero-work jobs isolate engine overhead. For jobs that run for seconds it
  matters much less.
- n = 3 (E1), 5 (E2, E3), and 20 seeds (E5); E4 is n = 1. No significance test; small
  differences are noise.
- **Host noise.** Most runs carry the host-busy flag (221 of 252 in E1),
  partly because the "other" CPU includes the benchmark's own networking.
  Dropping flagged runs moves a cell median by at most 21% in E1 (typically
  1 to 2%), 7.8% in E2, 7.9% in E3 on PostgreSQL, and 19% in E3 in memory.
  Only cells with at least one unflagged run can be compared this way (16 of
  E1's 84), so the check says little about the other cells.
- **Errored attempts.** 13 E1 and 10 E3 attempts failed on the checker's 30 s
  timeout (stale planner statistics). The harness now runs `ANALYZE` first
  (amendment 2), and they were rerun as failed runs, as the protocol allows.
  The errors stay in `raw.jsonl`.
- **Set-aside rows.** A stale Release binary measured the old in-memory
  acquire scan; those rows, and Debug in-memory rows superseded by the larger
  backlog, are in
  [`e3-ablation/invalid-memory-rows.jsonl`](e3-ablation/invalid-memory-rows.jsonl)
  with reasons (amendment 2). PostgreSQL rows were unaffected.
- CPU is measured per component, not per thread, so a single saturated thread
  would not show.

## Related documents

- [Methodology](methodology.md)
- [Figures](figures/README.md)
- [Phase 2 benchmark matrix](../phase-2/summary.md)
- [Operations: benchmark database](../../operations.md#benchmark-database)
- [Architecture](../../architecture.md)
