# Phase A benchmark report

## Purpose

States what the Phase A run measured against the hypotheses and acceptance
criteria of the [methodology](methodology.md), including unfavourable results
and the events that affected the run. The numbers come from the generated
[summary](summary.md) and each experiment's `summary.md` and `raw.jsonl`; this
page adds interpretation only. They describe one machine (16 logical CPUs,
WSL2, ext4, PostgreSQL 16 in Docker) and do not transfer to others.

## Context and terminology

- Run: commit `e973ce9`, Release build, 2026-12-27 13:55 to 2026-12-28 14:54,
  from [`run-phase-a.sh`](run-phase-a.sh); the full output is in
  [`run-phase-a.log`](run-phase-a.log).
- E-A0 baseline: `e077807` (methodology amendment 1).
- **on**, **off**, **on-stall3**: checkpointing enabled, disabled, enabled with
  `stall_limit` 3. **Goodput**: useful steps / executed steps.
- **Flagged** run: more than 1 core went to other processes during the run. Flagged
  runs are included; each experiment's summary has a sensitivity table.

## Acceptance criteria

All eleven are met. AC-A11 is met by the one-command-per-experiment table in
[operations](../../operations.md) and by `run-phase-a.sh`.

| Criterion | Result | Evidence |
| --- | --- | --- |
| AC-A1 | met | every `environment.json` |
| AC-A2 | met | capacity ratio 1.006 (1 worker), 0.995 (16 workers) |
| AC-A3 | met | overhead 1.032 at 64 MiB, 5 s |
| AC-A4 | met | 0 of 40 kills recomputed more than `K` |
| AC-A5 | met | p95 load and verify 451.2 ms at 64 MiB |
| AC-A6 | met | goodput 0.910 on vs 0.220 off at the 10 s period |
| AC-A7 | met | 0 wrong digests, invariant violations or duplicate effects in 520 runs |
| AC-A8 | met | 0 dangling or unusable references outside injected faults |
| AC-A9 | met after a measurement correction | see below |
| AC-A10 | met | 540 of 540 planned runs completed; this page reports the hypotheses |
| AC-A11 | met | one command per experiment |

**AC-A9 correction.** As pre-registered, AC-A9 was **not met**: 107 of 140
E-A1 and E-A3 runs exceeded the artifact-bytes bound. Each exceeded it by
exactly 82 to 84 bytes, the size of the store's identity marker, and so did
**off** runs that write no blob. The sampler counted that metadata file as
artifact bytes. The sampler now leaves the marker out, and aggregation
subtracts it from this run's rows; the raw rows and the threshold are unchanged
([amendment 2](methodology.md#amendments)). With the marker subtracted, no run
exceeds the bound. Rows and RSS were within their bounds in every run (peak RSS
530 MiB at 256 MiB of state, bound 612 MiB).

## Results against the hypotheses

**HA1, no slowdown without checkpointing: supported, with a caveat.** The
median paired capacity ratio is 1.006 with 1 worker and 0.995 with 16. All ten
16-worker runs are flagged, so that cell has no unflagged comparison. The
1-worker ratio ranges from 0.906 to 1.547 because one baseline repetition was
slow (244 jobs/s against a median of 375).

**HA2, save cost linear in state size: supported at 16 MiB and above.**
Serialization takes about 1 ms per MiB (0.55 ms at 1 MiB, 265 ms at 256 MiB)
and hashing about 0.25 ms per MiB. The put is dominated by fixed costs at small
sizes (4.7 ms at 1 MiB, 17 ms at 16 MiB, 140 to 170 ms at 256 MiB). The commit
RPC stays at about 3.5 ms. Overhead falls as the interval grows. The expected
negative result holds: at 256 MiB, overhead is 1.498 at 1 s and 1.101 at 5 s,
just above the 1.10 target, which applies to 64 MiB only. At 1 MiB and
16 MiB, overhead stays within 2% at every interval.

**HA3, recompute at most `K`, resume dominated by detection: supported.** The
largest recompute is 1846 of `K` 1943 at 16 MiB and 436 of 438 at 64 MiB. The
mean is 0.53 `K` at 16 MiB and 0.40 `K` at 64 MiB. Time to resume is 8.8 to
9.0 s with and without checkpoints, of which detection (lease expiry and
reclaim) is 8.8 s and load and verify 28 ms at 16 MiB and 107 ms at 64 MiB.
Phase A therefore removes recompute, not detection time; detection is what
Phase B's crash detection addresses. Goodput per kill rises from 0.70 to 0.96
(16 MiB) and 0.98 (64 MiB).

**HA4, higher goodput with checkpointing, some jobs never finish without it:
supported.** At the 10 s period, all 160 **on** jobs completed with goodput
0.910, against 146 of 160 and 0.220 for **off**; the run takes 392 s instead
of 1553 s. At the harsher 3 s period, **off** completes 2 of 160 jobs (goodput
0.000) because jobs use up 50 attempts without finishing.

**HA5, no wrong result or dangling reference under faults: supported.** All
300 E-A4 fault runs passed (15 faults × 20), and no E-A1 to E-A3 run had a
wrong digest, an invariant violation, a duplicate effect, or a dangling
reference.

## Negative and unfavourable results

- **3 s period.** **on** reaches only 0.611 goodput, and in every one of the
  10 runs exactly one job of 16 fails after 50 attempts. The schedule kills a
  worker that holds a job, so once the other 15 have finished, every kill hits
  the last one. Each of its attempts then ends within 3 s, before the next save
  at 5 s, so it never adds progress. No threshold applies to this period; it
  shows that checkpoints help only while the save interval is shorter than the
  time between failures of the same job.
- **The stall limit trades completed jobs for wall time.** At 3 s, **on-stall3**
  completes 84 of 160 jobs (goodput 0.518) in 336 s, against 150 of 160 in
  589 s for **on**: it gives up on jobs that make no progress for three
  attempts, as designed. At 10 s it matches **on** (160 of 160, 0.911).
- **Load-and-verify outlier.** One 64 MiB load took 2155.8 ms (median
  106.8 ms; the next largest 451.2 ms). Its run was not flagged and the cause
  was not determined; a cold page cache is one candidate. AC-A5 is met by the
  p95, but with 20 samples the p95 depends on the two largest values.
- **Large states at short intervals are expensive.** Synchronous saves at
  256 MiB every 1 s add 50% to run time; serialization, not I/O, is the largest
  part. The PRD's asynchronous checkpointing remains a separate decision.

## Events and caveats

- **Host load.** 124 of 540 runs are flagged: 73 of 300 E-A4, 10 of 20 E-A0,
  14 of 80 E-A1, 20 of 80 E-A2, 7 of 60 E-A3. Medians with and without them
  differ by at most 3.5% (E-A2 time to resume at 64 MiB, **on**: 9.03 s against
  9.36 s unflagged) in every cell that has unflagged runs.
- **Load caused by this work.** E-A3 runs at order indices 4 to 6 overlapped
  builds and test suites of two Phase B agents that were meant to run in the
  cloud but ran on this host. They were stopped once this was noticed. All three runs are flagged
  and included.
- **Pause.** The run was stopped on purpose at 2026-12-27 23:54:56, after the
  eighth E-A3 run, to let another benchmark use the host, and resumed at
  2026-12-28 01:32:55 from the same commit. The ninth run, interrupted and not
  recorded, ran again in full; no completed run was repeated.

## Trade-offs and limitations

One machine and one run of each cell; there are no confidence intervals beyond
the min and max shown. The benchmark host is a developer workstation under WSL2,
not a quiet dedicated server, as the flag counts show.

## Related documents

- [Methodology](methodology.md), including the amendments
- [Generated summary](summary.md)
- [Phase B methodology](../phase-b/methodology.md)
- [Testing](../../testing.md)
