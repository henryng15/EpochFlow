#!/usr/bin/env python3
"""Phase B experiments (docs/benchmarks/phase-b/methodology.md): E-B0 thread
mode against the pre-Phase-B build, E-B1 crash recovery, E-B2a/b/c per-job
cost, E-B3 resources, E-B4 cancellation, E-B5 limits, E-B6 the fault matrix,
and E-B6-CHAOS the Phase 2 chaos matrix in both isolation modes.

  plan       print the number of runs and the estimated duration of each
             experiment; runs nothing
  run        execute the planned runs of --experiment not yet recorded in
             OUT/<experiment>/raw.jsonl (resumable; errored runs are retried),
             then write the summaries
  aggregate  rewrite OUT/<experiment>/summary.md and OUT/summary.md from the
             raw rows

Example (one experiment, one command):
  scripts/bench_phase_b.py run --experiment e-b1 --bin build-release/bin \\
      --dsn "$(scripts/bench-db.sh dsn)" --out docs/benchmarks/phase-b

--smoke shrinks every experiment to seconds to exercise the code; its numbers
mean nothing. Standard library only; needs psql. See docs/operations.md.
"""

import argparse
import contextlib
import datetime
import hashlib
import json
import os
import platform
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bench  # noqa: E402
import bench_capacity  # noqa: E402
import bench_matrix  # noqa: E402
import bench_phase_a as pa  # noqa: E402
import epochflow_cluster  # noqa: E402
from epochflow_cluster import Cluster  # noqa: E402

EXPERIMENTS = ("e-b0", "e-b1", "e-b2a", "e-b2b", "e-b2c", "e-b3", "e-b4", "e-b5", "e-b6",
               "e-b6-chaos")
CAPACITY = ("e-b0", "e-b2a", "e-b2b")
NO_FAULT = (*CAPACITY, "e-b2c", "e-b3")
THREAD, PROCESS, BASELINE = "thread", "process", "baseline"
MODES = (THREAD, PROCESS)

# The rows of the E-B6 fault matrix; a row that lists several faults has one
# cell for each.
FAULTS = ("task_kill", "task_segv", "task_abort", "crash_after_effect", "crash_after_charge",
          "worker_sigkill", "frozen_worker", "lease_lost_short", "lease_lost_long",
          "ignore_sigterm_grandchildren", "coordinator_kill", "garbage_frame", "oversize_frame",
          "crash_mid_put", "crash_before_commit", "crash_after_commit", "disk_full",
          "reserve_reached", "checkpoint_over_charge", "stale_commit", "binary_replaced")

CAPACITY_PARAMS = {"reps": 5, "workers": [1, 16], "pool": 16, "tasks": ["echo", "payment"],
                   "warmup_s": 2, "measure_s": 8, "backlog": 60000}

# Methodology values. Values the methodology leaves open (work_ms of E-B1,
# kill window, short_jobs, in_flight_work_ms, E-B5 timeout_ms) are recorded
# with the rest in environment.json.
FULL = {
    "e-b0": {**CAPACITY_PARAMS, "work_ms": 0},
    "e-b1": {"reps": 20, "signals": ["SIGKILL", "SIGSEGV", "SIGABRT"],
             "leases": [[1000, 100], [10000, 1000]], "work_ms": 5000,
             "kill_window_s": [0.5, 2.5]},
    "e-b2a": {**CAPACITY_PARAMS, "work_ms": 0},
    "e-b2b": {**CAPACITY_PARAMS, "work_ms": 100},
    "e-b2c": {"reps": 5, "state_mib": 16, "job_s": {"short": 1, "long": 60}, "short_jobs": 30},
    "e-b3": {"reps": 3, "jobs": 10000},
    "e-b4": {"reps": 20, "faults": ["lose-lease", "drop-renewals"],
             "tasks": ["cooperating", "ignore-sigterm", "grandchildren", "in-flight"],
             "lease_ms": 1000, "reclaim_ms": 100, "grace_ms": 1000, "in_flight_work_ms": 150},
    "e-b5": {"reps": 20, "memory_mb": [256, 1024], "timeout_ms": 2000, "grace_ms": 1000},
    "e-b6": {"reps": 20, "state_mib": 2, "job_s": 3, "interval_s": 0.3, "grace_ms": 1000},
    # The Phase 2 design: every main cell with seeds 1-20 and the single-worker
    # stress cell with its seeds 1-3.
    "e-b6-chaos": {"reps": 20, "cells": [[1, 200], [3, 200], [3, 1000], [6, 200], [6, 1000]],
                   "stress": [[1, 1000, 3]], "bench_modes": ["epochflow", "naive"],
                   "grace_ms": 1000, "timeout_s": 900},
}
SMOKE = {
    **{e: {"reps": 1, "workers": [1, 2], "pool": 4, "warmup_s": 1, "measure_s": 2,
           "backlog": 4000} for e in CAPACITY},
    "e-b1": {"reps": 1, "leases": [[1000, 100]], "work_ms": 1500, "kill_window_s": [0.2, 0.4]},
    "e-b2c": {"reps": 1, "state_mib": 1, "job_s": {"short": 0.3, "long": 1.5}, "short_jobs": 3},
    "e-b3": {"reps": 1, "jobs": 40},
    "e-b4": {"reps": 1},
    "e-b5": {"reps": 1, "memory_mb": [256], "timeout_ms": 500},
    "e-b6": {"reps": 1},
    "e-b6-chaos": {"reps": 1, "cells": [[2, 30]], "stress": [], "timeout_s": 120},
}

CHAOS_RPC_TIMEOUT_MS = 500  # epochflow_cluster gives every worker this deadline
FIXTURE_GRANDCHILDREN = "ignore-sigterm-3-grandchildren"
ALLOWED_GROWTH_KIB = 20 * 1024
MIN_SAMPLES = 8  # two in each quarter, for the E-B3 descriptor trend


def params_for(experiment, smoke, reps=None):
    p = dict(FULL[experiment])
    if smoke:
        p.update(SMOKE[experiment])
    if reps is not None:
        p["reps"] = reps
    return p


# --- plan -------------------------------------------------------------------

def units(experiment, p):
    """[(cell, arms, rep)]: the arms of a unit are compared with each other."""
    reps = range(1, p["reps"] + 1)
    if experiment in CAPACITY:
        arms = (BASELINE, THREAD) if experiment == "e-b0" else MODES
        return [(f"task={t},workers={w}", arms, r)
                for t in p["tasks"] for w in p["workers"] for r in reps]
    if experiment == "e-b1":
        return [(f"signal={s},lease_ms={lease}", MODES, r)
                for s in p["signals"] for lease, _ in p["leases"] for r in reps]
    if experiment == "e-b2c":
        return [(f"job={j},ckpt={c}", MODES, r)
                for j in p["job_s"] for c in ("off", "on") for r in reps]
    if experiment == "e-b3":
        return [(f"jobs={p['jobs']}", MODES, r) for r in reps]
    if experiment == "e-b4":
        return [(f"fault={f},task={t}", (PROCESS,), r)
                for f in p["faults"] for t in p["tasks"] for r in reps]
    if experiment == "e-b5":
        fixtures = [f"allocate-{mb}" for mb in p["memory_mb"]] + ["spin", "success-after-timeout"]
        return [(f"fixture={f}", (PROCESS,), r) for f in fixtures for r in reps]
    if experiment == "e-b6":
        return [(f, (PROCESS,), r) for f in FAULTS for r in reps]
    cells = [(w, j, p["reps"]) for w, j in p["cells"]]
    cells += [(w, j, min(seeds, p["reps"])) for w, j, seeds in p["stress"]]
    return [(f"workers={w},jobs={j},mode={m}", MODES, seed)
            for w, j, seeds in cells for m in p["bench_modes"] for seed in range(1, seeds + 1)]


def plan(experiment, p, order_seed=1):
    """Every (cell, arm, rep) in a seeded random order. The compared arms run
    back to back, in random order."""
    todo = units(experiment, p)
    rng = random.Random(order_seed)
    rng.shuffle(todo)
    return [(cell, arm, r) for cell, arms, r in todo for arm in rng.sample(arms, len(arms))]


pending = pa.pending
run_key = pa.run_key


def cell_fields(cell):
    return dict(part.split("=", 1) for part in cell.split(","))


# Estimated seconds of one run, the 2 s quiet-host check included. Capacity runs
# are the Phase A E-A0 wall time; chaos runs are the Phase 2 means; the rest are
# sums of the waits each run makes.
CHAOS_RUN_S = {(1, 200): 51, (1, 1000): 270, (3, 200): 10, (3, 1000): 38, (6, 200): 6,
               (6, 1000): 17}


def run_seconds(experiment, cell, arm, p):
    if experiment in CAPACITY:
        return 2 + p["warmup_s"] + p["measure_s"] + 1.5
    f = cell_fields(cell) if "=" in cell else {}
    if experiment == "e-b1":
        recovery = 0.1 if arm == PROCESS else int(f["lease_ms"]) / 1000
        return 4 + sum(p["kill_window_s"]) / 2 + recovery + p["work_ms"] / 1000
    if experiment == "e-b2c":
        jobs = p["short_jobs"] if f["job"] == "short" else 1
        return 4 + jobs * p["job_s"][f["job"]] * 1.1
    if experiment == "e-b3":
        return 6 + p["jobs"] / (100 if arm == PROCESS else 300)
    if experiment == "e-b4":
        return 6
    if experiment == "e-b5":
        return 4 + 2 * p["timeout_ms"] / 1000
    if experiment == "e-b6":
        return 10
    return CHAOS_RUN_S.get((int(f["workers"]), int(f["jobs"])), 15) + 2


def estimate(experiment, p, order_seed=1):
    """(runs, estimated seconds)."""
    planned = plan(experiment, p, order_seed)
    seconds = sum(run_seconds(experiment, cell, arm, p) for cell, arm, _ in planned)
    # E-B2c also measures the step time and the reference results once.
    return len(planned), seconds + (150 if experiment == "e-b2c" else 0)


# --- classification ---------------------------------------------------------

def anomalies(row):
    return any(row.get(k) for k in ("retries", "lease_expirations", "rejected_reports",
                                    "lease_lost"))


class Missed(RuntimeError):
    """The system under test did not produce an outcome in time. The run is a
    result, a completed row that failed; a fault of the harness or of its
    infrastructure is any other exception, which is retried."""

    def __init__(self, what, timeout_s, detail=""):
        super().__init__(f"{what} (waited {timeout_s:g} s)\n{detail}".strip())
        self.what, self.timeout_s, self.evidence = what, timeout_s, {}


def outcome_row(experiment, cell, missed):
    """The row of a run that missed an outcome. A latency criterion reads the
    time waited as the latency."""
    waited = round(missed.timeout_s * 1000)
    row = {**missed.evidence, "passed": False, "timed_out": True,
           "checks": {f"outcome: {missed.what}": False}, "outcome_failure": str(missed)[:2000]}
    if experiment == "e-b1":
        row.update(killed=True, recovery_ms=waited)
    elif experiment == "e-b4":
        row.update(cancel_ms=waited, in_flight=None, reclaim_to_reaped_ms=[])
    elif experiment == "e-b5":
        row["overshoot_ms"] = None if "allocate" in cell else waited
    return row


def exclusion(row):
    """Why a completed run is left out of the statistics, else "". In a no-fault
    experiment an anomaly of a process-mode run is attributed to process mode:
    the run stays in and is listed (methodology, Failure semantics)."""
    if "error" in row or row.get("outcome_failure"):
        return ""
    experiment = row["experiment"]
    if experiment in CAPACITY and row.get("backlog_exhausted"):
        return "backlog exhausted"
    if experiment in NO_FAULT and row["arm"] != PROCESS and anomalies(row):
        return "retries, lease expirations or rejected reports without a fault"
    if experiment == "e-b1" and row.get("killed") is False:
        return "the job finished before the kill"
    return ""


BLOCKING = ("dangling", "duplicate_effects", "extra_charges", "invariant_violations", "orphans",
            "wrong_results")


def blocking(row):
    """A result that stops Phase B until explained (methodology, Blocking)."""
    return [k for k in BLOCKING if row.get(k)]


# --- logs -------------------------------------------------------------------

TASK_LINE = re.compile(r"^(\S+Z) worker=(\S+) task pid=(\d+)(.*)$")
STARTED = re.compile(r"^ started job=(\d+) generation=(\d+)$")
CANCELLING = re.compile(r"^: cancelling \((.+)\); SIGTERM$")
TASK_END = re.compile(r"^ job=(\d+) generation=(\d+): (.*) \(peak RSS (\d+) MiB, CPU (\d+) ms"
                      r"(?:, memory limit \d+ MiB)?\)$")


def parse_line(line):
    """One worker log line as an event dict, else None."""
    m = TASK_LINE.match(line)
    if not m:
        return pa.parse_line(line)
    ts, worker, pid, rest = m.groups()
    event = {"ts": bench_capacity.parse_ts(ts), "worker": worker, "pid": int(pid), "job": None,
             "generation": None}
    if s := STARTED.match(rest):
        return {**event, "event": "task_start", "job": int(s[1]), "generation": int(s[2])}
    if s := CANCELLING.match(rest):
        return {**event, "event": "cancelling", "cause": s[1]}
    if s := TASK_END.match(rest):
        return {**event, "event": "task_end", "job": int(s[1]), "generation": int(s[2]),
                "how": s[3], "peak_rss_mib": int(s[4]), "cpu_ms": int(s[5])}
    return None


def find(events, kind, job=None, generation=None):
    """The first event of `kind`, optionally of one assignment."""
    return next((e for e in events if e["event"] == kind
                 and (job is None or e["job"] == job)
                 and (generation is None or e["generation"] == generation)), None)


def task_start(events, mode, job, generation):
    """Time of the line written immediately before the handler runs: the
    supervisor's in process mode, the worker's acquire line in thread mode."""
    event = find(events, "task_start" if mode == PROCESS else "acquired", job, generation)
    return event["ts"] if event else None


class Tail(pa.Tail):
    def poll(self):
        for name in list(self.cluster.processes):
            with open(os.path.join(self.cluster.dir, f"{name}.log"), "rb") as f:
                f.seek(self.offsets.get(name, 0))
                data = f.read()
            complete = data.rfind(b"\n") + 1
            self.offsets[name] = self.offsets.get(name, 0) + complete
            for line in data[:complete].decode(errors="replace").splitlines():
                event = parse_line(line)
                if event:
                    self.events.append(event)
        return self.events


def log_time(log, text):
    """Time of the first line of `log` holding `text`, or None."""
    line = next((x for x in log.splitlines() if text in x), None)
    return bench_capacity.parse_ts(line.split()[0]) if line else None


def lease_lost_at(log, fault):
    """When the worker observed the lost lease: the line its fault logs as the
    renewal fails, before the supervisor, busy in a proxied call, can see it."""
    return log_time(log, f"fault={fault} firing")


# --- processes --------------------------------------------------------------

def marked(cmdlines, worker_pids):
    """The pids whose argv carries the parent marker of one of `worker_pids`."""
    markers = {f"--parent-pid={p}".encode() for p in worker_pids}
    return sorted(pid for pid, argv in cmdlines.items() if markers & set(argv.split(b"\0")))


def proc_cmdlines():
    out = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/cmdline", "rb") as f:
                out[int(name)] = f.read()
        except OSError:
            pass  # exited meanwhile
    return out


def kill_marked(worker_pids):
    """SIGKILLs the task processes, and fixtures forked from them, that these
    workers left behind."""
    for pid in marked(proc_cmdlines(), worker_pids):
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


def orphans(worker_pids):
    """Task processes of these workers alive 1 s after the scenario."""
    time.sleep(1)
    return len(marked(proc_cmdlines(), worker_pids))


def descendants(pid):
    """(descendants of `pid`, zombies among them)."""
    children = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat") as f:
                fields = f.read().rsplit(")", 1)[1].split()
        except OSError:
            continue
        children.setdefault(int(fields[1]), []).append((int(name), fields[0]))
    found, todo = [], [pid]
    while todo:
        below = children.get(todo.pop(), [])
        found += below
        todo += [p for p, _ in below]
    return len(found), sum(state == "Z" for _, state in found)


def sample_worker(pid):
    """Descriptors, VmRSS, and descendants of a worker."""
    count, zombies = descendants(pid)
    rss = bench_matrix.proc_field(f"/proc/{pid}/status", "VmRSS")
    return {"fd": len(os.listdir(f"/proc/{pid}/fd")), "rss_kib": int(rss.split()[0]),
            "children": count, "zombies": zombies}


class WorkerSampler(threading.Thread):
    """`sample()` every `interval` seconds. A failure ends the sampling and is
    kept in `error`: a partial series must not read as a flat one."""

    def __init__(self, sample, interval=0.2):
        super().__init__(daemon=True)
        self.sample, self.interval = sample, interval
        self.samples, self.error, self.stop = [], "", threading.Event()

    def run(self):
        while not self.stop.wait(self.interval):
            try:
                self.samples.append(self.sample())
            except Exception as e:
                self.error = repr(e)[:200]
                return

    def finish(self):
        self.stop.set()
        self.join()
        return self.samples


# --- one run ----------------------------------------------------------------

class Run(pa.Run):
    """A coordinator with a fresh schema and artifact directory, and workers in
    one isolation mode. The artifact sampler, which finds references that dangle
    for a while, runs only where asked: it would load a measured host."""

    def __init__(self, ctx, lease_ms=10000, reclaim_ms=1000, isolation=PROCESS, worker_args=(),
                 sample=False):
        super().__init__(ctx, lease_ms, reclaim_ms)
        self.sample = sample
        self.tail = Tail(self.cluster)
        self.cluster.worker_args = [f"--isolation={isolation}", *worker_args]
        self.pids = []

    def __enter__(self):
        try:
            self.cluster.start_coordinator()
        except BaseException:
            self.__exit__()
            raise
        if self.sample:
            self.sampler.start()
        return self

    def start_worker(self, name, fault=None, skip=0, count=1, extra=()):
        saved = self.cluster.worker_args
        self.cluster.worker_args = [*saved, *extra]
        try:
            proc = super().start_worker(name, fault=fault, skip=skip, count=count)
        finally:
            self.cluster.worker_args = saved
        self.pids.append(proc.pid)
        return proc

    def fixture(self, mode):
        """The argument that runs the fixture task with behaviour `mode`."""
        link = os.path.join(self.cluster.dir, mode)
        if not os.path.exists(link):
            os.symlink(self.ctx.a.fixture_task, link)
        return f"--task-binary={link}"

    def __exit__(self, kind=None, error=None, traceback=None):
        if isinstance(error, Missed):
            try:
                error.evidence = self.correctness(scope=False)
                # A live worker may still be running its task; a dead one's
                # task has outlived it.
                error.evidence["orphans"] = orphans(self.dead_workers())
            except Exception as e:  # the failed outcome is recorded regardless
                error.evidence = {"evidence_error": bench_matrix.redact(str(e))[:500]}
        try:
            super().__exit__()
        finally:
            kill_marked(self.pids)

    def dead_workers(self):
        processes = [*self.cluster.processes.values(), *self.cluster.retired]
        return [p.pid for p in processes if p.poll() is not None]

    def wait(self, predicate, what, timeout, interval=0.02):
        try:
            return super().wait(predicate, what, timeout, interval)
        except RuntimeError as e:
            if str(e).startswith(f"timed out waiting for {what}"):
                raise Missed(what, timeout, str(e)) from e
            raise

    def exit_of(self, process, what, timeout):
        try:
            return process.wait(timeout)
        except subprocess.TimeoutExpired:
            raise Missed(what, timeout, self.cluster.logs()[-1500:]) from None

    def events(self):
        return self.tail.poll()

    def await_event(self, kind, job, generation, what, timeout=60):
        def event():
            found = find(self.tail.events, kind, job, generation)
            codes = [p.poll() for p in self.cluster.processes.values()]
            if not found and codes and None not in codes:
                detail = self.cluster.logs()[-1500:]
                if 2 in codes:  # a usage error: the harness's own arguments
                    raise RuntimeError(f"a worker refused its arguments\n{detail}")
                raise Missed(what, timeout, f"every worker exited\n{detail}")
            return found
        return self.wait(event, what, timeout)

    def charges(self):
        """{operation reference: provider charges}."""
        out = {}
        if os.path.isfile(self.cluster.provider_log):
            with open(self.cluster.provider_log) as f:
                for line in f:
                    reference = line.split()[0]
                    out[reference] = out.get(reference, 0) + 1
        return out

    def state(self, job):
        [[state, result]] = self.rows("SELECT state, coalesce(convert_from(result, 'UTF8'), '') "
                                      f"FROM jobs WHERE job_id = {job}")
        return state, result

    def correctness(self, references=None, scope=True):
        """The checks every run ends with. `scope` is False where surviving
        processes are not this run's question (thread mode has no task)."""
        row = self.check(references or {})
        row["wrong_results"] = row.pop("digest_mismatches")
        events = self.tail.events
        row["rejected_reports"] = sum(e["event"] == "reported" and e.get("status") != "ACCEPTED"
                                      for e in events)
        row["lease_lost"] = sum(e["event"] == "lease_lost" for e in events)
        row["extra_charges"] = sum(n - 1 for n in self.charges().values())
        row["orphans"] = orphans(self.pids) if scope else 0
        del row["dangling_injected"], row["max_checkpoint_rows"], row["unusable_checkpoints"]
        return row


@contextlib.contextmanager
def patched(module, **values):
    """`module` with these attributes for the duration."""
    saved = {k: getattr(module, k) for k in values}
    for k, v in values.items():
        setattr(module, k, v)
    try:
        yield
    finally:
        for k, v in saved.items():
            setattr(module, k, v)


# --- E-B0, E-B2a, E-B2b: capacity -------------------------------------------

EXPECTED = {"echo": "processed:echo", "payment": "ledger_entry=%"}


def run_capacity(ctx, cell, arm, rep):
    a, p = ctx.a, ctx.p
    f = cell_fields(cell)
    # The baseline worker has neither flag.
    worker_args = [] if arm == BASELINE else [f"--isolation={arm}"]
    if p["work_ms"]:
        worker_args.append(f"--work-ms={p['work_ms']}")

    class Configured(Cluster):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.worker_args = list(worker_args)

    database_checks = bench_capacity.database_checks

    def checks(cluster):
        out = database_checks(cluster)
        out["wrong_results"] = int(cluster.psql(
            "SELECT count(*) FROM jobs WHERE state = 'FAILED' OR (state = 'COMPLETED' AND "
            f"convert_from(result, 'UTF8') NOT LIKE '{EXPECTED[f['task']]}')")[0])
        return out

    args = argparse.Namespace(pg_options={}, diagnose=False, backlog=p["backlog"],
                              pg_container={arm: a.pg_container} if a.pg_container else {},
                              warmup_s=p["warmup_s"], measure_s=p["measure_s"])
    checker = a.baseline_checker if arm == BASELINE else epochflow_cluster.CHECKER
    with patched(bench_capacity, Cluster=Configured, database_checks=checks), \
            patched(epochflow_cluster, CHECKER=checker):
        row = bench_capacity.run_one(args, (arm, a.baseline_bin if arm == BASELINE else ctx.bin,
                                            a.dsn), f["task"], int(f["workers"]), p["pool"])
    if "error" in row:
        raise RuntimeError(row["error"])
    row["duplicate_effects"] = row["duplicate_ledger_entries"]
    row["p50_ms"] = row["acquired_to_reported_ms"]["p50"]
    cores = [row["cpu_cores"][k] for k in ("coordinator", "workers", "postgres")]
    row["cpu_ms_per_job"] = (None if None in cores or not row["completed_in_window"] else
                             round(sum(cores) * p["measure_s"] * 1000
                                   / row["completed_in_window"], 3))
    return row


# --- E-B1: crash recovery ----------------------------------------------------

def run_e_b1(ctx, cell, arm, rep):
    p, f = ctx.p, cell_fields(cell)
    lease = int(f["lease_ms"])
    reclaim = dict(p["leases"])[lease]
    sig = getattr(signal, f["signal"])
    # Same kill time in both arms of a pair.
    delay = random.Random(f"{ctx.a.order_seed}:{cell}:{rep}").uniform(*p["kill_window_s"])
    with Run(ctx, lease, reclaim, arm, [f"--work-ms={p['work_ms']}"]) as r:
        r.start_worker("w1")
        r.start_worker("w2")
        job = r.submit("task=payment;account=acct;amount_cents=100", max_attempts=5)
        kind = "task_start" if arm == PROCESS else "acquired"
        first = r.await_event(kind, job, 1, "the task to start")
        r.wait(lambda: time.time() >= first["ts"] + delay, "the kill time", 60)
        killed = r.state(job)[0] == "RUNNING"
        at = time.time()
        if killed and arm == PROCESS:
            os.kill(first["pid"], sig)
        elif killed:
            worker = r.cluster.processes[first["worker"]]
            worker.send_signal(sig)
            worker.wait(60)
            r.start_worker(first["worker"])
        recovery = None
        if killed:
            second = r.await_event(kind, job, 2, "the next attempt", 30 + lease / 1000)
            recovery = round((second["ts"] - at) * 1000, 3)
        r.wait_finished(60 + p["work_ms"] / 1000)
        row = r.correctness(scope=arm == PROCESS)
        state, result = r.state(job)
        row["wrong_results"] = int(state != "COMPLETED"
                                   or not result.startswith("ledger_entry="))
        return {"signal": f["signal"], "lease_ms": lease, "kill_delay_s": round(delay, 3),
                "killed": killed, "recovery_ms": recovery, **row}


# --- E-B2c: train ------------------------------------------------------------

def run_e_b2c(ctx, cell, arm, rep):
    p, f = ctx.p, cell_fields(cell)
    job_s = p["job_s"][f["job"]]
    steps, every, _ = pa.sizing(ctx, p["state_mib"], job_s,
                                job_s / 4 if f["ckpt"] == "on" else 0)
    base = pa.train_payload(p["state_mib"], steps, 1)
    reference = pa.reference_digests(ctx, [base])[base]
    count = p["short_jobs"] if f["job"] == "short" else 1
    with Run(ctx, isolation=arm) as r:
        payload = pa.train_payload(p["state_mib"], steps, 1, every)
        jobs = [r.submit(payload) for _ in range(count)]  # the backlog, before the worker
        r.start_worker("w1")
        r.wait_finished(60 + 3 * count * job_s)
        row = r.correctness({j: reference for j in jobs}, scope=arm == PROCESS)
        events = r.tail.events
        acquired = {e["job"]: e["ts"] for e in events if e["event"] == "acquired"}
        reported = {e["job"]: e["ts"] for e in events if e["event"] == "reported"}
        span = max(reported.values()) - min(acquired.values())
        row["wrong_results"] += row["jobs"] - row["jobs_completed"]
        return {"state_mib": p["state_mib"], "steps": steps, "checkpoint_every": every,
                "throughput_jobs_per_s": count / span,
                "p50_ms": round(statistics.median(reported[j] - acquired[j]
                                                  for j in reported) * 1000, 3),
                "saves": sum(e["event"] == "saved" for e in events), **row}


# --- E-B3: resources ---------------------------------------------------------

def run_e_b3(ctx, cell, arm, rep):
    jobs = ctx.p["jobs"]
    with Run(ctx, isolation=arm) as r:
        worker = r.start_worker("w1")

        def reported(n):
            r.wait(lambda: r.unfinished() == 0
                   and sum(e["event"] == "reported" for e in r.tail.events) >= n,
                   f"{n} reports", 3600, interval=0.5)
            time.sleep(0.5)  # idle: nothing of the last attempt is left open

        r.submit("echo")
        reported(1)
        first = sample_worker(worker.pid)
        sampler = WorkerSampler(lambda: sample_worker(worker.pid))
        bench_capacity.fill_backlog(r.cluster, ctx.a.dsn, "echo", jobs - 1)
        sampler.start()
        try:
            reported(jobs)
        finally:
            samples = sampler.finish()
        final = sample_worker(worker.pid)
        ends = [e for e in r.tail.events if e["event"] == "task_end"]
        row = r.correctness(scope=arm == PROCESS)
        row["wrong_results"] = int(r.rows(
            "SELECT count(*) FROM jobs WHERE state <> 'COMPLETED' OR "
            "convert_from(result, 'UTF8') <> 'processed:echo'")[0][0])
        return {"jobs_submitted": jobs, "fd_after_first": first["fd"], "fd_final": final["fd"],
                "fd_samples": [s["fd"] for s in samples], "sampler_error": sampler.error,
                "rss_after_first_kib": first["rss_kib"], "rss_final_kib": final["rss_kib"],
                "children_max": max((s["children"] for s in samples), default=0),
                "leftovers": final["children"], "zombies": final["zombies"],
                "task_peak_rss_mib": max((e["peak_rss_mib"] for e in ends), default=None),
                "task_cpu_ms": statistics.median(e["cpu_ms"] for e in ends) if ends else None,
                **row}


# --- E-B4: cancellation ------------------------------------------------------

def run_e_b4(ctx, cell, arm, rep):
    p, f = ctx.p, cell_fields(cell)
    fault, task = f["fault"], f["task"]
    args = {"cooperating": ["--work-ms=30000"],
            "in-flight": [f"--work-ms={p['in_flight_work_ms']}"]}.get(task, [])
    with Run(ctx, p["lease_ms"], p["reclaim_ms"], worker_args=args) as r:
        mode = {"ignore-sigterm": "ignore-sigterm", "grandchildren": FIXTURE_GRANDCHILDREN}
        if task in mode:
            args.append(r.fixture(mode[task]))
        r.cluster.worker_args.append(f"--task-kill-grace-ms={p['grace_ms']}")
        payload = {"grandchildren": os.path.join(r.cluster.dir, "grandchildren"),
                   "in-flight": "task=payment;account=acct;amount_cents=100"}.get(task, "echo")
        r.start_worker("w1", fault=fault, extra=args)
        job = r.submit(payload, max_attempts=1)
        start = r.await_event("task_start", job, 1, "the task to start")
        stopped = task == "in-flight"
        if stopped:
            r.cluster.coordinator.send_signal(signal.SIGSTOP)
        try:
            end = r.await_event("task_end", job, 1, "the task to be reaped")
        finally:
            if stopped:
                r.cluster.coordinator.send_signal(signal.SIGCONT)
        cancel = next((e for e in r.tail.events if e["event"] == "cancelling"
                       and e["pid"] == start["pid"]), None)
        if cancel is None or cancel["cause"] != "lease lost":
            raise Missed("a lease-lost cancel", 60, f"the task ended: {end['how']}")
        lost = lease_lost_at(r.cluster.log("w1"), fault)
        if lost is None:
            raise Missed(f"the {fault} fault", 60, f"the task ended: {end['how']}")
        r.wait_finished(30)
        reclaimed = log_time(r.cluster.read("coordinator.log"), "reclaimed ")
        in_flight = None
        if stopped:
            # The call is sent `in_flight_work_ms` after the task starts and can
            # last up to the RPC timeout.
            since = (lost - start["ts"]) * 1000
            in_flight = (p["in_flight_work_ms"] <= since
                         <= p["in_flight_work_ms"] + r.rpc_timeout_ms + 50)
        row = r.correctness()
        return {"fault": fault, "task": task, "rpc_timeout_ms": r.rpc_timeout_ms,
                "cancel_ms": round((end["ts"] - lost) * 1000, 3),
                "reclaim_to_reaped_ms": [] if reclaimed is None or stopped else
                [round((end["ts"] - reclaimed) * 1000, 3)],
                "in_flight": in_flight, **row}


# --- E-B5: limits ------------------------------------------------------------

ALLOCATION_ENDS = ("allocation failed", "task killed by signal 6 ")


def classified(name, trace, state, result, error):
    """Whether a fixture's job ended as specified. Every end but the success is
    a retryable failure, so two attempts give REQUEUED then FAILED."""
    if name == "success-after-timeout":
        return (trace, state, result) == (["COMPLETED"], "COMPLETED", "finished")
    ends = ("task cancelled: timeout",) if name == "spin" else ALLOCATION_ENDS
    return (trace, state) == (["REQUEUED", "FAILED"], "FAILED") and any(e in error for e in ends)


def run_e_b5(ctx, cell, arm, rep):
    p, name = ctx.p, cell_fields(cell)["fixture"]
    timed = not name.startswith("allocate")
    with Run(ctx) as r:
        if name.startswith("allocate"):
            args = [r.fixture("allocate"), f"--task-memory-mb={name.split('-')[1]}"]
        else:
            mode = "spin" if name == "spin" else "succeed-after-term"
            args = [r.fixture(mode), f"--task-timeout-ms={p['timeout_ms']}"]
        r.start_worker("w1", extra=[*args, f"--task-kill-grace-ms={p['grace_ms']}"])
        job = r.submit("x", max_attempts=2)
        r.await_event("task_end", job, 1, "the task to be reaped")
        r.wait_finished(60)
        state, result = r.state(job)
        trace = [o for [o] in r.rows("SELECT coalesce(outcome, '') FROM job_attempts "
                                     f"WHERE job_id = {job} ORDER BY generation")]
        row = r.correctness()
        error = r.cluster.job(job).get("error", "")
        overshoot = None
        if timed:  # the worst of the attempts
            overshoot = max(
                round((e["ts"] - find(r.tail.events, "task_start", job, e["generation"])["ts"])
                      * 1000 - p["timeout_ms"], 3)
                for e in r.tail.events if e["event"] == "task_end" and e["job"] == job)
        checks = {"classified as specified": classified(name, trace, state, result, error),
                  "stopped": row["orphans"] == 0}
        return {"fixture": name, "state": state, "trace": trace, "error_text": error,
                "overshoot_ms": overshoot, "checks": checks, "passed": all(checks.values()),
                **row}


# --- E-B6: fault matrix ------------------------------------------------------

PAYMENT = "task=payment;account=acct;amount_cents=100"
EXTERNAL = "task=external;account=a;amount_cents=5"


def submit(s, payload=PAYMENT, attempts=20):
    s.job = s.r.submit(payload, max_attempts=attempts)
    return s.job


def trace(s):
    return [(int(g), w, o) for g, w, o in s.r.rows(
        "SELECT generation, worker_id, coalesce(outcome, '') FROM job_attempts "
        f"WHERE job_id = {s.job} ORDER BY generation")]


def ledger(s):
    return int(s.r.rows(f"SELECT count(*) FROM ledger_entries WHERE job_id = {s.job}")[0][0])


def one_charge(s):
    return s.r.charges() == {f"job-{s.job}": 1}


def all_gone(pids):
    return all(not os.path.exists(f"/proc/{p}")
               or Cluster.process_state(p) == "Z" for p in pids)


def task_signal(s, name):
    """SIGKILL, SIGSEGV, or abort of the task before its effect."""
    sig = {"task_kill": signal.SIGKILL, "task_segv": signal.SIGSEGV,
           "task_abort": signal.SIGABRT}[name]
    s.r.start_worker("w1", extra=["--work-ms=1500"])
    submit(s)
    start = s.r.await_event("task_start", s.job, 1, "the task to start")
    time.sleep(s.rng.uniform(0.1, 1.0))
    os.kill(start["pid"], sig)
    s.finish()
    s.checks["the task died of the signal"] = (
        f"task killed by signal {int(sig)}" in s.r.cluster.log("w1"))
    s.checks["retried"] = [o for _, _, o in trace(s)] == ["REQUEUED", "COMPLETED"]
    s.checks["one effect"] = ledger(s) == 1


def crash_after_effect(s, name):
    s.r.start_worker("w1", fault="crash-after-effect")
    submit(s)
    s.finish()
    s.checks["fault fired"] = "fault=crash-after-effect firing" in s.r.cluster.log("w1")
    s.checks["deduplicated"] = "deduplicated=true" in s.r.state(s.job)[1]
    s.checks["one effect"] = ledger(s) == 1


def crash_after_charge(s, name):
    s.r.start_worker("w1", fault="crash-after-effect")
    submit(s, EXTERNAL)
    s.finish()
    time.sleep(2 * s.r.cluster.lease_ms / 1000)  # long enough for a wrong retry
    s.checks["fault fired"] = "fault=crash-after-effect firing" in s.r.cluster.log("w1")
    s.checks["job UNKNOWN"] = s.r.state(s.job)[0] == "UNKNOWN"
    s.checks["one charge"] = one_charge(s)


def worker_sigkill(s, name):
    worker = s.r.start_worker("w1", extra=["--work-ms=1500"])
    submit(s)
    s.r.await_event("task_start", s.job, 1, "the task to start")
    time.sleep(s.rng.uniform(0.1, 1.0))
    worker.kill()
    worker.wait()
    s.checks["no task left"] = orphans([worker.pid]) == 0
    s.r.start_worker("w2", extra=["--work-ms=100"])
    s.finish()
    s.checks["recovered by lease"] = [o for _, _, o in trace(s)] == ["LEASE_EXPIRED", "COMPLETED"]
    s.checks["one effect"] = ledger(s) == 1


def stale_logged(s, worker):
    """The coordinator rejected a stale request, or the supervisor refused it."""
    return ("status=STALE" in s.r.cluster.read("coordinator.log")
            or "not forwarded after cancellation" in s.r.cluster.log(worker)
            or "not forwarded after lease loss" in s.r.cluster.log(worker))


def frozen_worker(s, name):
    r = s.r
    worker = r.start_worker("w1", extra=["--work-ms=800"])
    submit(s)
    start = r.await_event("task_start", s.job, 1, "the task to start")
    worker.send_signal(signal.SIGSTOP)
    os.killpg(start["pid"], signal.SIGSTOP)
    r.start_worker("w2", extra=["--work-ms=100"])
    # Resumed as soon as the job is someone else's: the freeze is in the
    # reclaim-to-reaped time.
    r.await_event("task_start", s.job, 2, "the reassignment")
    os.killpg(start["pid"], signal.SIGCONT)
    time.sleep(0.1)
    worker.send_signal(signal.SIGCONT)
    r.await_event("task_end", s.job, 1, "the resumed task to be reaped")
    s.finish()
    try:
        r.wait(lambda: stale_logged(s, "w1"), "the stale request", 10)
    except RuntimeError:
        pass  # the check below fails
    s.checks["stale request rejected and logged"] = stale_logged(s, "w1")
    s.checks["one effect"] = ledger(s) == 1


def lose_lease_by_stopping_coordinator(s, start, before_resume=None):
    """The renewals fail, so the worker loses the lease of a task in a call."""
    coordinator = s.r.cluster.coordinator
    coordinator.send_signal(signal.SIGSTOP)
    try:
        s.r.wait(lambda: any(e["event"] == "cancelling" and e["pid"] == start["pid"]
                             for e in s.r.tail.events), "the lost lease", 30)
        if before_resume:
            before_resume()
    finally:
        coordinator.send_signal(signal.SIGCONT)


class ProviderFifo:
    """A FIFO as the provider log keeps the first charge in progress: its writer
    blocks in open() until the reader opens. `open` then puts a regular file in
    its place, so a second charge is recorded and counted, never left blocked."""

    def __init__(self, path):
        self.path, self.fd, self.text = path, None, ""

    def open(self):
        self.fd = os.open(self.path, os.O_RDONLY | os.O_NONBLOCK)
        with open(self.path + ".next", "w"):
            pass
        os.rename(self.path + ".next", self.path)

    def read(self):
        """True once the held charge has arrived, then also in the file."""
        if self.text.endswith("\n"):
            return True
        try:
            self.text += os.read(self.fd, 4096).decode()
        except BlockingIOError:
            pass
        if not self.text.endswith("\n"):
            return False
        with open(self.path, "a") as f:
            f.write(self.text)
        return True

    def drain(self, timeout):
        deadline = time.monotonic() + timeout
        while not self.read() and time.monotonic() < deadline:
            time.sleep(0.02)

    def close(self):
        if self.fd is not None:
            os.close(self.fd)


def lease_lost_short(s, name):
    """The provider answers within the grace: a FIFO as the provider log keeps
    the charge in progress until it is read."""
    r = s.r
    os.mkfifo(r.cluster.provider_log)
    fifo = ProviderFifo(r.cluster.provider_log)
    try:
        r.start_worker("w1")
        submit(s, EXTERNAL)
        start = r.await_event("task_start", s.job, 1, "the task to start")
        time.sleep(0.3)  # the task is now blocked opening the provider log
        lose_lease_by_stopping_coordinator(s, start)
        time.sleep(0.2)  # shorter than the grace
        fifo.open()
        r.wait(fifo.read, "the charge", 10)
        r.await_event("task_end", s.job, 1, "the task to be reaped")
    finally:
        fifo.close()
    s.finish()
    state, result = r.state(s.job)
    s.checks["confirmed and reused"] = state == "COMPLETED" and result.endswith(";reused=true")
    s.checks["one charge"] = one_charge(s)


def lease_lost_long(s, name):
    """The provider charges and never answers: the fixture ignores SIGTERM."""
    r = s.r
    worker = r.start_worker("w1", extra=[r.fixture("begin-charge-hang")])
    submit(s, EXTERNAL)
    start = r.await_event("task_start", s.job, 1, "the task to start")
    r.wait(lambda: r.charges(), "the charge", 30)
    # Stops after this attempt, so that no second fixture task charges.
    lose_lease_by_stopping_coordinator(s, start, lambda: worker.send_signal(signal.SIGTERM))
    r.await_event("task_end", s.job, 1, "the task to be killed")
    r.exit_of(worker, "the worker to stop", 30)
    r.start_worker("w2")
    s.finish()
    s.checks["job UNKNOWN"] = r.state(s.job)[0] == "UNKNOWN"
    # The fixture writes "job-1 charged" for the provider.
    s.checks["one charge"] = one_charge(s)


def ignore_sigterm_grandchildren(s, name):
    r = s.r
    path = os.path.join(r.cluster.dir, "grandchildren")
    r.start_worker("w1", extra=[r.fixture(FIXTURE_GRANDCHILDREN), "--task-timeout-ms=500",
                                f"--task-kill-grace-ms={s.grace_ms}"])
    submit(s, path, attempts=1)
    s.finish()
    r.wait(lambda: os.path.exists(path), "the grandchildren", 10)
    with open(path) as f:
        pids = [int(x) for x in f.read().split()]
    s.checks["three grandchildren"] = len(pids) == 3
    s.checks["all killed"] = all_gone(pids)
    s.checks["cancelled by the timeout"] = "task cancelled: timeout" in r.cluster.job(s.job)["error"]


def coordinator_kill(s, name):
    r = s.r
    for i in (1, 2):
        r.start_worker(f"w{i}", extra=["--work-after-effect-ms=200"])
    jobs = [r.submit(PAYMENT if i % 2 else EXTERNAL, max_attempts=20) for i in range(8)]
    r.wait(lambda: find(r.tail.events, "task_start"), "a task", 30)
    time.sleep(s.rng.uniform(0, 0.4))
    address = r.cluster.address
    r.cluster.kill_coordinator()
    time.sleep(0.3)
    r.cluster.start_coordinator(listen=address)
    s.finish()
    states = {r.state(j)[0] for j in jobs}
    s.checks["jobs finished or UNKNOWN"] = states <= {"COMPLETED", "UNKNOWN"}
    s.checks["at most one charge each"] = all(n == 1 for n in r.charges().values())


def bad_frame(s, name):
    mode = "end-garbage" if name == "garbage_frame" else "end-oversize"
    worker = s.r.start_worker("w1", extra=[s.r.fixture(mode)])
    submit(s, "x", attempts=2)
    s.finish()
    s.checks["task killed, worker alive"] = worker.poll() is None
    s.checks["protocol violation"] = (
        "task protocol violation" in s.r.cluster.job(s.job)["error"])
    s.checks["retryable"] = [o for _, _, o in trace(s)] == ["REQUEUED", "FAILED"]


CRASH = {"crash_mid_put": "crash-mid-put", "crash_before_commit": "crash-before-commit",
         "crash_after_commit": "crash-after-commit"}


def task_checkpoint_crash(s, name):
    skip = s.rng.randint(1, 3)
    worker = s.r.start_worker("w1", fault=CRASH[name], skip=skip)
    s.submit()
    s.finish()
    saved = skip + (name == "crash_after_commit")
    s.extra["skipped_saves_before_fault"] = skip
    s.checks["fault fired"] = f"fault={CRASH[name]} firing" in s.r.cluster.log("w1")
    s.checks["attempt REQUEUED, same worker"] = (
        worker.poll() is None
        and [(w, o) for _, w, o in trace(s)] == [("w1", "REQUEUED"), ("w1", "COMPLETED")])
    s.checks["resumed from the expected step"] = s.resumed_step(2) == saved * s.every


def stale_commit(s, name):
    r = s.r
    worker = r.start_worker("w1", fault="pause-before-commit", skip=s.rng.randint(0, 3))
    s.submit()

    def stopped():
        task = r.cluster.task_pid("w1")
        return (r.cluster.state("w1") == "T" and task is not None
                and r.cluster.process_state(task) == "T" and task)
    task = r.wait(stopped, "the worker and its task to pause", 60)
    before = {c[0] for c in r.checkpoints(s.job) if c[1] == 1}
    r.start_worker("w2")
    r.await_event("task_start", s.job, 2, "the reassignment")
    os.killpg(task, signal.SIGCONT)  # the task first, then the worker
    worker.send_signal(signal.SIGCONT)
    r.await_event("task_end", s.job, 1, "the stale task to be reaped")
    s.finish()
    s.checks["stale commit rejected"] = stale_logged(s, "w1")
    s.checks["no row from the stale attempt"] = (
        {c[0] for c in r.checkpoints(s.job) if c[1] == 1} <= before)


def binary_replaced(s, name):
    r = s.r
    path = os.path.join(r.cluster.dir, "epochflow-task")
    shutil.copy(os.path.join(r.ctx.bin, "epochflow-task"), path)
    workers = [r.start_worker(f"w{i}", extra=[f"--task-binary={path}",
                                              "--artifact-failure-backoff-ms=100"])
               for i in (1, 2)]
    before = [r.submit("x") for _ in range(2)]
    r.wait_finished(60)
    # Replaced atomically, as an upgrade would.
    with open(path + ".new", "w") as f:
        f.write(f"#!/bin/sh\nexec \"{r.fixture('wrong-version').split('=', 1)[1]}\" \"$@\"\n")
    os.chmod(path + ".new", 0o755)
    os.rename(path + ".new", path)
    after = [r.submit("x", max_attempts=10) for _ in range(2)]
    r.wait(lambda: all(w.poll() is not None for w in workers), "the workers to exit", 60)
    s.checks["workers exit non-zero"] = all(w.returncode != 0 for w in workers)
    lost = r.rows(f"SELECT count(*) FROM job_attempts WHERE job_id >= {min(after)}")[0][0]
    s.checks["one attempt lost per running worker"] = int(lost) == len(workers)
    r.start_worker("w3")
    s.finish()
    s.checks["every job completes afterwards"] = all(
        r.state(j)[0] == "COMPLETED" for j in before + after)


SCENARIOS = {
    "task_kill": task_signal, "task_segv": task_signal, "task_abort": task_signal,
    "crash_after_effect": crash_after_effect, "crash_after_charge": crash_after_charge,
    "worker_sigkill": worker_sigkill, "frozen_worker": frozen_worker,
    "lease_lost_short": lease_lost_short, "lease_lost_long": lease_lost_long,
    "ignore_sigterm_grandchildren": ignore_sigterm_grandchildren,
    "coordinator_kill": coordinator_kill, "garbage_frame": bad_frame,
    "oversize_frame": bad_frame, "crash_mid_put": task_checkpoint_crash,
    "crash_before_commit": task_checkpoint_crash, "crash_after_commit": task_checkpoint_crash,
    "disk_full": pa.fault_window, "reserve_reached": pa.fault_window,
    "checkpoint_over_charge": pa.fault_unresolved_external, "stale_commit": stale_commit,
    "binary_replaced": binary_replaced,
}
# Scenarios on a train job, whose result must equal an uninterrupted run's.
TRAIN_SCENARIOS = ("crash_mid_put", "crash_before_commit", "crash_after_commit", "disk_full",
                   "reserve_reached", "stale_commit")


def freezes(chaos_events, resumes):
    """[(worker, paused at, resumed at)]: each resume (time, worker) with the
    pause event of bench.Chaos (time, worker, action) before it."""
    out = []
    for resumed, worker in resumes:
        paused = max(at for at, name, action in chaos_events
                     if name == worker and action == "pause" and at <= resumed)
        out.append((worker, paused, resumed))
    return out


def reclaim_to_reaped(rows, events, frozen=()):
    """ms from a LEASE_EXPIRED attempt's end to its group being reaped, less the
    time in between that the task's worker was `frozen`; `rows` holds (job,
    generation, epoch). A task whose worker died logs nothing and has none."""
    out = []
    for job, generation, at in rows:
        end = find(events, "task_end", int(job), int(generation))
        if not end:
            continue
        paused = sum(max(0.0, min(end["ts"], to) - max(float(at), since))
                     for worker, since, to in frozen if worker == end["worker"])
        out.append(round((end["ts"] - float(at) - paused) * 1000, 3))
    return out


EXPIRED = ("SELECT job_id, generation, extract(epoch FROM finished_at) FROM job_attempts "
           "WHERE outcome = 'LEASE_EXPIRED'")


def run_e_b6(ctx, name, arm, rep):
    p, mib = ctx.p, ctx.p["state_mib"]
    steps = every = 0
    payload, references = None, {}
    if name == "checkpoint_over_charge":
        payload = "task=external;account=alice;amount_cents=500"
    if name in TRAIN_SCENARIOS:
        steps, every, _ = pa.sizing(ctx, mib, p["job_s"], p["interval_s"])
        base = pa.train_payload(mib, steps, rep)
        reference = pa.reference_digests(ctx, [base])[base]
        payload = pa.train_payload(mib, steps, rep, every)
    with Run(ctx, 1000, 100, sample=True) as r:
        s = pa.Scenario(r, payload, every, rep,
                        random.Random(f"{ctx.a.order_seed}:{name}:{rep}"))
        s.grace_ms = p["grace_ms"]
        SCENARIOS[name](s, name)
        if name in TRAIN_SCENARIOS:
            references = {s.job: reference}
        row = r.correctness(references)
        checks = dict(s.checks)
        if references:
            checks["job completed, digest equals reference"] = (
                row["jobs_completed"] == row["jobs"] and row["wrong_results"] == 0)
        checks["invariant checker empty"] = row["invariant_violations"] == 0
        checks["no dangling reference"] = not row["dangling"]
        checks["no task left"] = row["orphans"] == 0
        return {"steps": steps, "checkpoint_every": every, **s.extra, **row,
                "sampler_errors": r.sampler.errors,
                "reclaim_to_reaped_ms": reclaim_to_reaped(r.rows(EXPIRED), r.events()),
                "checks": checks, "passed": all(checks.values())}


# --- E-B6-CHAOS: the Phase 2 chaos matrix -------------------------------------

TASK_KILLED = "task killed by signal 9 (SIGKILL)"  # what chaos's task kill reports


def not_exhaustion(job, attempts, events, slack_s):
    """Why a chaos job that did not complete is not an exhaustion failure
    (amendment 2, item 32), or "" if it is one. `attempts` is its job_attempts
    history [(worker, start, finish, outcome)] by generation, `events` the
    applied chaos [(time, worker, action)]. A fault explains an attempt if it hit
    the attempt's worker before the attempt ended and at most `slack_s` before it
    started (an acquire already in flight is granted to a worker just hit)."""
    if job["state"] != "FAILED":
        return f"state {job['state']}"
    if not job["attempts"] == job["max_attempts"] == len(attempts):
        return (f"{job['attempts']} of {job['max_attempts']} attempts, "
                f"{len(attempts)} in the history")
    if job["open_external"]:
        return "an external operation is not confirmed"
    for n, (worker, start, finish, outcome) in enumerate(attempts, 1):
        last = n == len(attempts)
        # A killed task is reported by its worker; a killed or paused worker
        # reports nothing, so its lease expires.
        if outcome == "LEASE_EXPIRED":
            actions, error = ("kill", "pause"), "lease expired"
        elif outcome == ("FAILED" if last else "REQUEUED"):
            actions, error = ("task-kill",), TASK_KILLED
        else:
            return f"attempt {n} ended {outcome or 'unfinished'}"
        if last and not job["error"].startswith(error):
            return f"error: {job['error']}"
        if not any(w == worker and a in actions and start - slack_s <= at <= finish
                   for at, w, a in events):
            return f"attempt {n} {outcome}: no injected fault explains it"
    return ""


def failed_jobs(psql, events, slack_s):
    """[{"job", "why"}] of the FAILED jobs of a chaos run, from its database;
    `why` as in not_exhaustion. An unreadable history is not exhaustion."""
    def unreadable(e):
        return f"history unreadable: {type(e).__name__}: {e}".split("\n")[0][:300]

    try:
        ids = [int(j) for j in psql("SELECT job_id FROM jobs WHERE state = 'FAILED' "
                                    "ORDER BY job_id")]
    except Exception as e:
        return [{"job": None, "why": unreadable(e)}]
    out = []
    for job in ids:
        try:
            [line] = psql(
                "SELECT state, attempts, max_attempts, (SELECT count(*) FROM operations o "
                "WHERE o.job_id = j.job_id AND o.kind = 'EXTERNAL' AND o.status <> 'CONFIRMED'), "
                "replace(coalesce(error, ''), chr(10), ' ') "
                f"FROM jobs j WHERE job_id = {job}")
            state, tried, allowed, open_external, error = line.split("|", 4)
            history = [(w, float(start), float(finish or "nan"), outcome)
                       for w, start, finish, outcome in (x.split("|") for x in psql(
                           "SELECT worker_id, extract(epoch FROM started_at), "
                           "extract(epoch FROM finished_at), coalesce(outcome, '') "
                           f"FROM job_attempts WHERE job_id = {job} ORDER BY generation"))]
            why = not_exhaustion(
                {"state": state, "attempts": int(tried), "max_attempts": int(allowed),
                 "open_external": int(open_external), "error": error},
                history, events, slack_s)
        except Exception as e:
            why = unreadable(e)
        out.append({"job": job, "why": why})
    return out


def chaos_checks(row):
    """`bench.py --check` of an epochflow run (Story 7.1 AC2). The naive mode is
    the comparison, not held to them."""
    if row.get("bench_mode") != "epochflow" or "jobs" not in row:
        return {}
    exhausted = row.get("jobs_exhausted", 0)  # reported apart (item 32)
    return {"no failed job": row.get("jobs_failed") == exhausted,
            "no overcharge": row.get("overcharged_cents") == 0,
            "every job completed": row.get("jobs_completed") == row["jobs"] - exhausted}


def failed_result(row):
    """Whether a completed run counts against AC-B9."""
    return (any(row.get(k) for k in ("wrong_results", "invariant_violations",
                                     "duplicate_effects", "extra_charges", "dangling"))
            or row.get("passed") is False or not all(chaos_checks(row).values()))


def run_e_b6_chaos(ctx, cell, arm, rep):
    f, p = cell_fields(cell), ctx.p
    # In process mode bench.py's chaos also kills tasks and pauses the task group
    # with its worker.
    args = bench.build_parser().parse_args(
        ["--bin", ctx.bin, "--dsn", ctx.a.dsn, "--timeout-s", str(p["timeout_s"]),
         f"--isolation={arm}"])
    args.workers, args.jobs = int(f["workers"]), int(f["jobs"])
    pids, extra = [], {}
    measure = bench.measure

    class Timed(bench.Cluster):
        def wait_for(self, predicate, what, **kwargs):
            try:
                super().wait_for(predicate, what, **kwargs)
            except AssertionError:
                if what != "all jobs to finish":
                    raise
                # Returning lets bench.run measure what did finish.
                extra["timed_out"] = True

    resumes = []

    class Recorded(bench.Chaos):
        def resume_due(self, everything=False):
            paused = set(self.paused)
            super().resume_due(everything)
            resumes.extend((time.time(), name) for name in paused - set(self.paused))

        def start_worker(self, name):
            super().start_worker(name)
            pids.append(self.cluster.processes[name].pid)

    def measured_cluster(c, mode, started, events):
        row = measure(c, mode, started, events)
        extra["orphans"] = orphans(pids) if arm == PROCESS else 0
        if row["jobs_failed"]:  # while the schema is still there
            extra["failed"] = failed_jobs(c.psql, events, args.lease_ms / 1000)
        extra["wrong"] = int(c.psql(
            "SELECT count(*) FROM jobs WHERE state = 'COMPLETED' AND "
            "convert_from(result, 'UTF8') NOT LIKE 'ledger_entry=%'")[0])
        if arm == PROCESS:
            logs = [parse_line(line) for name in c.processes
                    for line in c.log(name).splitlines()]
            expired = [x.split("|") for x in c.psql(EXPIRED)]
            logs = [e for e in logs if e]
            extra["reaped"] = reclaim_to_reaped(expired, logs)
            extra["unfrozen"] = reclaim_to_reaped(expired, logs, freezes(events, resumes))
        return row

    with patched(bench, Chaos=Recorded, Cluster=Timed, measure=measured_cluster):
        result = bench.run(args, f["mode"], rep)
    # The naive mode's duplicates are what it is there to show.
    naive = f["mode"] == "naive"
    result["naive_duplicates"] = result["duplicate_ledger_entries"] if naive else 0
    result.pop("mode")
    failed = extra.get("failed", [])
    exhausted = sum(not j["why"] for j in failed)
    checks = chaos_checks({**result, "bench_mode": f["mode"], "jobs": args.jobs,
                           "jobs_exhausted": exhausted})
    return {**result, "bench_mode": f["mode"], "checks": checks, "passed": all(checks.values()),
            "duplicate_effects": 0 if naive else result["duplicate_ledger_entries"],
            "failed_jobs": failed, "jobs_exhausted": exhausted,
            "jobs": args.jobs, "timed_out": extra.get("timed_out", False),
            "extra_charges": 0, "dangling": {},
            "wrong_results": 0 if naive else extra["wrong"], "orphans": extra["orphans"],
            "reclaim_to_reaped_ms": extra.get("reaped", []),
            "reclaim_to_reaped_unfrozen_ms": extra.get("unfrozen", [])}


RUNNERS = {"e-b0": run_capacity, "e-b1": run_e_b1, "e-b2a": run_capacity,
           "e-b2b": run_capacity, "e-b2c": run_e_b2c, "e-b3": run_e_b3, "e-b4": run_e_b4,
           "e-b5": run_e_b5, "e-b6": run_e_b6, "e-b6-chaos": run_e_b6_chaos}


# --- run ----------------------------------------------------------------------

def file_text(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return "unknown"


BENCH_SETTINGS = ("lease_ms", "reclaim_ms", "work_ms", "work_after_effect_ms",
                  "chaos_interval_ms", "kill_ratio", "task_kill_ratio")
# A resume must match these, and every parameter but the repetitions.
FIXED_ENVIRONMENT = ("order_seed", "smoke", "build_type", "database", "git", "durability",
                     "binaries", "postgres", "bench_settings")
BASELINE_GIT = "763a000"  # the last commit of main before Phase B code
BINARIES = ("epochflow-coordinator", "epochflow-worker", "epochflow-task", "epochflowctl")


def bench_settings():
    """The chaos settings E-B6-CHAOS takes from bench.py's defaults."""
    args = bench.build_parser().parse_args(["--bin", "-", "--dsn", "-"])
    out = {k: getattr(args, k) for k in BENCH_SETTINGS}
    if out["task_kill_ratio"] is None:
        out["task_kill_ratio"] = bench.TASK_KILL_RATIO
    return out


def binary_hashes(paths):
    """{file name: sha256} of the paths that exist."""
    out = {}
    for path in paths:
        if os.path.isfile(path):
            with open(path, "rb") as f:
                out[os.path.basename(path)] = hashlib.file_digest(f, "sha256").hexdigest()
    return out


def record_environment(out, env, planned):
    """Writes environment.json. A resume keeps what was first recorded, is
    refused if the code or a setting changed, and lists every other difference
    with its command under "revisions"."""
    path = os.path.join(out, "environment.json")
    env = json.loads(json.dumps({**env, "planned": planned}))  # as it reads back
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    revision = {"at": now, "command": env.get("command"), "git": env.get("git")}
    if os.path.exists(path):
        with open(path) as f:
            old = json.load(f)
        for k in FIXED_ENVIRONMENT:
            if old.get(k) != env.get(k):
                raise SystemExit(f"{k} differs from the recorded runs; use another --out")
        if ({**old["parameters"], "reps": 0} != {**env["parameters"], "reps": 0}):
            raise SystemExit("parameters differ from the recorded runs; use another --out")
        changed = {k: v for k, v in env.items() if old.get(k) != v
                   and k not in ("planned", "command", "started_at", "parameters")}
        revisions = old["revisions"]
        if changed or revisions[-1]["command"] != revision["command"]:
            revisions.append({**revision, "changed": changed})
        planned = list(map(list, dict.fromkeys(map(tuple, old["planned"] + env["planned"]))))
        env = {**old, "planned": planned, "revisions": revisions}
    else:
        env["revisions"] = [revision]
    with open(path, "w") as f:
        json.dump(env, f, indent=2)


def torn(line):
    try:
        json.loads(line)
        return False
    except ValueError:
        return True


def repair_raw(path):
    """Moves a torn last line of `path` to `path`.torn, so that rows appended
    after it stay readable."""
    if not os.path.exists(path):
        return
    with open(path, "rb+") as f:
        data = f.read()
        body = data.rstrip(b"\n")
        start = body.rfind(b"\n") + 1
        if body[start:] and torn(body[start:]):
            with open(path + ".torn", "ab") as aside:
                aside.write(body[start:] + b"\n")
            f.truncate(start)
        elif data and not data.endswith(b"\n"):
            f.write(b"\n")


def torn_lines(path):
    """The torn lines of `path`, set aside or not."""
    out = []
    for name, keep in ((path + ".torn", None), (path, torn)):
        if os.path.exists(name):
            with open(name, errors="replace") as f:
                lines = [x.rstrip("\n") for x in f if x.strip()]
            out += lines if keep is None else [x for x in lines[-1:] if keep(x)]
    return out


def append_row(path, row):
    with open(path, "a") as f:
        f.write(json.dumps(row) + "\n")
        f.flush()
        os.fsync(f.fileno())


def check_design(a):
    """The methodology fixes the repetitions and the order."""
    if not a.smoke and (a.reps is not None or a.order_seed != 1):
        raise SystemExit("--reps and --order-seed need --smoke: the methodology fixes both")


def environment(a, experiment, p):
    bins = {"phase-b": a.bin}
    if experiment == "e-b0":
        bins[BASELINE] = a.baseline_bin
    env = {
        "command": " ".join(["scripts/bench_phase_b.py"] + bench_matrix._redacted_argv()),
        **bench_matrix.host_environment(a.out),
        "kernel": platform.release(),
        "core_pattern": file_text("/proc/sys/kernel/core_pattern"),
        "database": bench_matrix.database_identity(a.dsn),
        "postgres": bench_matrix.shell_output("psql", a.dsn, "-X", "-tAc", "SHOW server_version"),
        "durability": bench_matrix.durability_settings(a.dsn),
        "build_type": {k: bench_matrix.build_type(v) for k, v in bins.items()},
        "artifact_filesystem": pa.filesystem_type(a.artifact_root),
        "artifact_fdatasync_ms": pa.fdatasync_ms(a.artifact_root),
        "order_seed": a.order_seed,
        "smoke": a.smoke,
        "parameters": p,
        "binaries": {k: binary_hashes([os.path.join(v, n) for n in BINARIES]
                                      + ([a.fixture_task] if k == "phase-b" else []))
                     for k, v in bins.items()},
    }
    if experiment == "e-b6-chaos":
        env["bench_settings"] = bench_settings()
    if experiment == "e-b0":
        base = os.path.dirname(os.path.abspath(a.baseline_checker))
        env["baseline_git"] = bench_matrix.shell_output("git", "-C", base, "rev-parse",
                                                        "--short", "HEAD")
    return env


def measured(ctx, cell, arm, rep):
    """One run, with the host CPU that went to other processes during it."""
    cpu = os.times()
    host, pg = bench_matrix.host_busy_seconds(), pa.postgres_cpu(ctx.a.pg_container)
    started = time.monotonic()
    try:
        row = RUNNERS[ctx.experiment](ctx, cell, arm, rep)
    except Missed as e:
        row = outcome_row(ctx.experiment, cell, e)
    wall = time.monotonic() - started
    if ctx.experiment in CAPACITY:
        other = bench_capacity.other_cores(row["cpu_cores"])
    else:
        # This process and every child it has reaped: cluster, psql, ctl.
        own = sum(os.times()[:4]) - sum(cpu[:4])
        other = (bench_matrix.host_busy_seconds() - host - own
                 - (pa.postgres_cpu(ctx.a.pg_container) - pg)) / wall
    row["host_other_cores"] = None if other is None else round(other, 2)
    row["host_flag"] = other is not None and other > bench_matrix.QUIET_HOST_MAX_CORES
    return row


def run_experiment(a, experiment):
    """Runs what is left of one experiment; False if a blocking result stopped it."""
    p = params_for(experiment, a.smoke, a.reps)
    out = os.path.join(a.out, experiment)
    os.makedirs(out, exist_ok=True)
    planned = plan(experiment, p, a.order_seed)
    env = environment(a, experiment, p)
    record_environment(out, env, planned)
    ctx = pa.Context(a, experiment, p, out)
    raw = os.path.join(out, "raw.jsonl")
    order = {key: i for i, key in enumerate(planned)}
    repair_raw(raw)
    todo = pending(planned, bench_matrix.load_rows(raw))
    print(f"{experiment}: {len(todo)} runs to go", flush=True)
    for i, (cell, arm, rep) in enumerate(todo, 1):
        bench_matrix.wait_for_memory()
        # Measuring the host takes 2 s per run; a smoke run measures nothing.
        idle = None if a.smoke else bench_matrix.wait_for_quiet_host(a.quiet_host_cores)
        started = time.monotonic()
        try:
            result = measured(ctx, cell, arm, rep)
        except Exception as e:  # recorded and retried on the next resume
            result = {"error": bench_matrix.redact(str(e).strip())[:2000] or type(e).__name__,
                      "error_id": f"{cell} {arm} rep={rep} @{time.time():.3f}"}
        row = {"experiment": experiment, "cell": cell, "arm": arm, "rep": rep,
               "order_index": order[(cell, arm, rep)], "git": env["git"],
               "host_busy_cores_before": None if idle is None else round(idle, 2), **result,
               "wall_s": round(time.monotonic() - started, 1)}
        row["excluded"] = exclusion(row)
        append_row(raw, row)
        failed = [name for name, passed in row.get("checks", {}).items() if not passed]
        brief = row.get("error", "").split("\n")[0] or row["excluded"] or (
            f"FAILED: {', '.join(failed)}" if failed else "ok")
        print(f"[{i}/{len(todo)}] {experiment} {cell} {arm} rep={rep} {row['wall_s']}s {brief}",
              flush=True)
        if "error" not in row and blocking(row):
            print(f"BLOCKING: {', '.join(blocking(row))} in {experiment} {cell} {arm} rep={rep}; "
                  "stop and explain before continuing", flush=True)
            return False
    return True


def selected(text):
    experiments = list(EXPERIMENTS) if text == "all" else text.split(",")
    unknown = [e for e in experiments if e not in EXPERIMENTS]
    if unknown:
        raise SystemExit(f"unknown experiment: {', '.join(unknown)}")
    return experiments


def cmd_run(a):
    check_design(a)
    experiments = selected(a.experiment)
    bench_matrix.require_release(bench_matrix.build_type(a.bin), a.bin, a.allow_debug)
    a.bin = os.path.abspath(a.bin)
    a.fixture_task = os.path.abspath(a.fixture_task or os.path.join(
        a.bin, "..", "tests", "epochflow_fixture_task"))
    if {"e-b4", "e-b5", "e-b6"} & set(experiments) and not os.path.exists(a.fixture_task):
        raise SystemExit(f"no fixture task at {a.fixture_task}; pass --fixture-task")
    if "e-b0" in experiments:
        if not a.baseline_bin:
            raise SystemExit("e-b0 needs --baseline-bin (see docs/operations.md)")
        a.baseline_bin = os.path.abspath(a.baseline_bin)
        bench_matrix.require_release(bench_matrix.build_type(a.baseline_bin), a.baseline_bin,
                                     a.allow_debug)
        a.baseline_checker = a.baseline_checker or os.path.normpath(os.path.join(
            a.baseline_bin, "..", "..", "scripts", "check-invariants.sql"))
        if not os.path.exists(a.baseline_checker):
            raise SystemExit(f"no invariant checker at {a.baseline_checker}; pass "
                             "--baseline-checker")
        base = os.path.dirname(os.path.abspath(a.baseline_checker))
        found = bench_matrix.shell_output("git", "-C", base, "rev-parse", "HEAD")
        if not a.smoke and not found.startswith(BASELINE_GIT):
            raise SystemExit(f"the baseline is at {found[:12]}, not {BASELINE_GIT}")
    a.artifact_root = os.path.abspath(
        a.artifact_root or os.path.join(os.path.dirname(a.bin), "bench-artifacts"))
    os.makedirs(a.artifact_root, exist_ok=True)
    if pa.filesystem_type(a.artifact_root) == "tmpfs" and not a.smoke:
        raise SystemExit(f"{a.artifact_root} is on tmpfs; pass --artifact-root on a disk")
    ok = True
    for experiment in experiments:
        ok = run_experiment(a, experiment)
        cmd_aggregate(a)
        if not ok:
            break
    return 0 if ok else 1


def cmd_plan(a):
    body, runs, seconds = [], 0, 0
    for experiment in selected(a.experiment):
        n, s = estimate(experiment, params_for(experiment, a.smoke, a.reps), a.order_seed)
        runs, seconds = runs + n, seconds + s
        body.append([experiment, n, f"{s / 60:.0f}"])
    body.append(["total", runs, f"{seconds / 60:.0f} ({seconds / 3600:.1f} h)"])
    print("\n".join(table(["Experiment", "Runs", "Estimated minutes"], body)))
    print("\nEstimates, not measurements; waiting for a quiet host is not included.")
    return 0


# --- aggregate ----------------------------------------------------------------

table = bench_capacity.table
median, fmt, natural = pa.median, pa.fmt, pa.natural
completed, included, cells, pair_ratios = pa.completed, pa.included, pa.cells, pa.pair_ratios
coverage, run_name = pa.coverage, pa.run_name


def load_experiment(out, experiment):
    """(environment, rows), with the written explanations of errored attempts
    from OUT/<experiment>/explanations.json: {error_id: text}."""
    data = pa.load_experiment(out, experiment)
    if data:
        data[0]["torn"] = torn_lines(os.path.join(out, experiment, "raw.jsonl"))
    path = os.path.join(out, experiment, "explanations.json")
    if data and os.path.exists(path):
        with open(path) as f:
            data[0]["explanations"] = json.load(f)
    return data


def errored_attempts(env, rows):
    """[(error id, row, replaced by a later completed run, explanation)]."""
    done = {run_key(r) for r in completed(rows)}
    written = env.get("explanations", {})
    out = []
    for r in rows:
        if "error" in r:
            ident = r.get("error_id") or f"{r['cell']} {r['arm']} rep={r['rep']}"
            out.append((ident, r, run_key(r) in done, written.get(ident, "").strip()))
    for i, line in enumerate(env.get("torn", []), 1):
        # The run it belonged to cannot be told; it has no row, so it ran again.
        ident = f"torn line {i}"
        out.append((ident, {"error": f"torn line in raw.jsonl: {line[:120]}"}, False,
                    written.get(ident, "").strip()))
    return out

# (row key, label) of the values summarized per cell and arm; a list is pooled.
METRICS = {
    "e-b0": [("throughput_jobs_per_s", "jobs/s")],
    "e-b1": [("recovery_ms", "recovery ms")],
    "e-b2a": [("throughput_jobs_per_s", "jobs/s"), ("p50_ms", "acquired to reported ms"),
              ("cpu_ms_per_job", "CPU ms per job")],
    "e-b2c": [("throughput_jobs_per_s", "jobs/s"), ("p50_ms", "acquired to reported ms")],
    "e-b3": [("fd_after_first", "worker fds after job 1"), ("fd_final", "worker fds at the end"),
             ("rss_after_first_kib", "worker RSS KiB after job 1"),
             ("rss_final_kib", "worker RSS KiB at the end"), ("zombies", "zombies"),
             ("leftovers", "leftover processes"), ("task_peak_rss_mib", "task peak RSS MiB"),
             ("task_cpu_ms", "task CPU ms")],
    "e-b4": [("cancel_ms", "cancellation ms"), ("reclaim_to_reaped_ms", "reclaim to reaped ms")],
    "e-b5": [("overshoot_ms", "timeout overshoot ms")],
    "e-b6": [("reclaim_to_reaped_ms", "reclaim to reaped ms")],
    "e-b6-chaos": [("throughput_jobs_per_s", "jobs/s"),
                   ("reclaim_to_reaped_ms", "reclaim to reaped ms"),
                   ("reclaim_to_reaped_unfrozen_ms", "the same less the pause, ms"),
                   ("orphans", "surviving tasks")],
}
METRICS["e-b2b"] = METRICS["e-b2a"]


def values_of(runs, key):
    out = []
    for r in runs:
        v = r.get(key)
        out += v if isinstance(v, list) else [] if v is None else [v]
    return out


def results_table(experiment, rows):
    body = []
    for (cell, arm), runs in cells(rows).items():
        for key, label in METRICS[experiment]:
            values = values_of(runs, key)
            body.append([cell, arm, label, *pa.spread(values, 3),
                         fmt(bench.percentile(values, 95), 3)])
    out = table(["Cell", "Arm", "Metric", "n", "Median", "Min", "Max", "p95"], body)
    if experiment in ("e-b0", "e-b2a", "e-b2b", "e-b2c"):
        arm, base = (THREAD, BASELINE) if experiment == "e-b0" else (PROCESS, THREAD)
        ratios = [[cell, *pa.spread(pair_ratios(rows, cell, arm, base,
                                                "throughput_jobs_per_s"), 3)]
                  for cell in sorted({c for c, _ in cells(rows)}, key=natural)]
        out += ["", f"Throughput, {arm} / {base} of the same repetition.", "",
                *table(["Cell", "n", "Median", "Min", "Max"], ratios)]
    if experiment in ("e-b2a", "e-b2b"):
        added = [[cell, *pa.spread(differences(rows, cell, "p50_ms"), 3)]
                 for cell in sorted({c for c, _ in cells(rows)}, key=natural)]
        out += ["", "Added time per job in ms (median acquired to reported, process minus "
                "thread); the criterion reads the W = 1 cells.", "",
                *table(["Cell", "n", "Median", "Min", "Max"], added)]
    checks = []
    for (cell, arm), runs in cells(rows).items():
        if not any(r.get("checks") for r in runs):
            continue
        failed = [n for r in runs for n, ok in r.get("checks", {}).items() if not ok]
        checks.append([cell, arm, len(runs), sum(r.get("passed") is not False for r in runs),
                       "; ".join(f"{n} ({failed.count(n)})" for n in sorted(set(failed))) or "-"])
    if checks:
        out += ["", *table(["Cell", "Arm", "n", "Passed", "Failed checks"], checks)]
    return out


def differences(rows, cell, metric):
    """process - thread of `metric` over the repetitions where both count."""
    by = {run_key(r): r for r in included(rows)}
    return [r[metric] - by[(cell, THREAD, rep)][metric]
            for (c, arm, rep), r in by.items()
            if c == cell and arm == PROCESS and (cell, THREAD, rep) in by]


PRIMARY = {e: METRICS[e][0][0] for e in EXPERIMENTS}

CORRECTNESS = ("wrong_results", "invariant_violations", "duplicate_effects", "extra_charges",
               "orphans", "naive_duplicates")


def render(experiment, env, rows):
    c = coverage(env, rows)
    lines = [f"# Phase B {experiment.upper()}", "",
             "Generated by `scripts/bench_phase_b.py` from `raw.jsonl` (one JSON object per "
             "run). These numbers describe this machine only."]
    if env.get("smoke"):
        lines += ["", "**Smoke configuration: exercises the harness; the numbers mean nothing.**"]
    lines += ["", "## Environment", ""]
    lines += [f"- {k}: `{env[k]}`" for k in (
        "command", "git", "baseline_git", "os", "kernel", "core_pattern", "cpu", "memory",
        "postgres", "database", "durability", "build_type", "artifact_filesystem",
        "artifact_fdatasync_ms", "order_seed", "parameters") if k in env]
    lines += ["", "## Coverage", ""]
    lines += table([k.title() for k in c], [list(c.values())])
    excluded = [run_name(r) + r["excluded"] for r in completed(rows) if r.get("excluded")]
    lines += ["", "## Excluded runs", "", *(excluded or ["None."])]
    errors = [f"- `{ident}`{' (replaced)' if replaced else ''}: "
              + r["error"].split("\n")[0][:300] + f" Explanation: {why or 'none'}"
              for ident, r, replaced, why in errored_attempts(env, rows)]
    lines += ["", "## Errored runs", "",
              "Every errored attempt, including ones a later run replaced. An experiment "
              "with an unexplained one meets no criterion; write the explanation in "
              "explanations.json beside raw.jsonl, keyed by the id shown.", "",
              *(errors or ["None."])]
    if experiment in NO_FAULT:
        odd = [run_name(r) + ", ".join(f"{k}={r[k]}" for k in (
            "retries", "lease_expirations", "rejected_reports", "lease_lost") if r.get(k))
            for r in completed(rows) if anomalies(r)]
        lines += ["", "## Anomalies without a fault", "",
                  "Process-mode runs stay in the statistics; each needs an explanation.", "",
                  *(odd or ["None."])]
    lines += ["", "## Results", ""]
    lines += results_table(experiment, rows) if included(rows) else ["No completed runs."]
    totals = [[k, sum(r.get(k) or 0 for r in completed(rows))] for k in CORRECTNESS]
    lines += ["", "## Correctness", "", "Sums over all completed runs, excluded ones too.", "",
              *table(["Check", "Total"], totals)]
    flagged = [r for r in included(rows) if r.get("host_flag")]
    lines += ["", "## Sensitivity: host-busy flag", "",
              f"{len(flagged)} of {len(included(rows))} included runs had more than "
              f"{bench_matrix.QUIET_HOST_MAX_CORES:g} core of CPU going to other processes."]
    if flagged:
        key, body = PRIMARY[experiment], []
        for (cell, arm), runs in cells(rows).items():
            quiet = [r for r in runs if not r.get("host_flag")]
            if len(quiet) != len(runs):
                body.append([cell, arm, len(runs), fmt(median(values_of(runs, key)), 3),
                             len(quiet), fmt(median(values_of(quiet, key)), 3)])
        lines += ["", f"Median {key} with and without them.", ""]
        lines += table(["Cell", "Arm", "n", "Median", "n unflagged", "Median unflagged"], body)
    return "\n".join(lines)


# --- acceptance criteria --------------------------------------------------------

MET, NOT_MET, INCONCLUSIVE = "met", "not met", "inconclusive"
GATE = ("AC-B3", "AC-B4", "AC-B5", "AC-B6", "AC-B7", "AC-B8", "AC-B9", "AC-B10")


def bounded(violated, complete):
    """A criterion on every value: one violation decides it."""
    return NOT_MET if violated else MET if complete else INCONCLUSIVE


def statistic(values, ok, complete):
    """A criterion on a statistic of each cell, which needs every run."""
    if not complete or not values or any(v is None for v in values):
        return INCONCLUSIVE
    return MET if all(map(ok, values)) else NOT_MET


def shown(values, digits=3):
    return ", ".join(f"{k}: {fmt(v, digits)}" for k, v in values.items()) or "no data"


def p95_of(values):
    return bench.percentile(values, 95)


def criteria(data):
    """[(id, verdict, evidence)] for AC-B1..AC-B12 over {experiment: (env, rows)}."""
    rows = {e: (included(data[e][1]) if e in data else []) for e in EXPERIMENTS}
    every = {e: (completed(data[e][1]) if e in data else []) for e in EXPERIMENTS}

    def complete(*experiments):
        if any(e not in data for e in experiments):
            return False
        return all(not (coverage(*data[e])["errored"] or coverage(*data[e])["missing"])
                   and all(why for *_, why in errored_attempts(*data[e]))
                   for e in experiments)

    def names(experiment):
        planned = data[experiment][0]["planned"] if experiment in data else []
        return sorted({k[0] for k in planned}, key=natural)

    out = []
    protocol = [set(env["build_type"].values()) == {"Release"} and not env.get("smoke")
                and env.get("database", {}).get("port") == "15433"
                and str(env.get("postgres", "")).split(".")[0] == "16"
                and env.get("order_seed") == 1
                and (e != "e-b0" or str(env.get("baseline_git", "")).startswith(BASELINE_GIT))
                and all(env.get("durability", {}).get(k) == "on"
                        for k in ("fsync", "synchronous_commit", "full_page_writes"))
                for e, (env, _) in data.items()]
    out.append(("AC-B1", INCONCLUSIVE if not protocol else MET if all(protocol) else NOT_MET,
                "Release, the benchmark database (port 15433, PostgreSQL 16) with durable "
                f"commits, order seed 1, the E-B0 baseline at {BASELINE_GIT}, and the settings "
                "in each environment.json"))

    for ident, experiment, arm, base in (("AC-B2", "e-b0", THREAD, BASELINE),
                                         ("AC-B3", "e-b2b", PROCESS, THREAD)):
        ratios = {c: median(pair_ratios(rows[experiment], c, arm, base,
                                        "throughput_jobs_per_s")) for c in names(experiment)}
        out.append((ident, statistic(list(ratios.values()), lambda v: v >= 0.95,
                                     complete(experiment)),
                    f"paired median {arm} / {base}: {shown(ratios)}"))

    added = {c: median(differences(rows["e-b2a"], c, "p50_ms")) for c in names("e-b2a")
             if cell_fields(c)["workers"] == "1"}
    out.append(("AC-B4", statistic(list(added.values()), lambda v: v <= 10, complete("e-b2a")),
                f"added ms per job at W = 1: {shown(added)}"))

    p95 = {arm: {c: bench.percentile(values_of([r for r in rows["e-b1"] if r["cell"] == c
                                                and r["arm"] == arm], "recovery_ms"), 95)
                 for c in names("e-b1")} for arm in MODES}
    out.append(("AC-B5", statistic(list(p95[PROCESS].values()), lambda v: v <= 250,
                                   complete("e-b1")),
                f"p95 ms, process: {shown(p95[PROCESS], 1)}; thread: {shown(p95[THREAD], 1)}"))

    violated, evidence = [], []
    for c in names("e-b4"):
        task = cell_fields(c)["task"]
        runs = [r for r in rows["e-b4"] if r["cell"] == c]
        if not values_of(runs, "cancel_ms"):
            violated.append(None)
            continue
        grace = data["e-b4"][0]["parameters"]["grace_ms"]
        lease = data["e-b4"][0]["parameters"]["lease_ms"]
        if task == "in-flight":
            # A run whose call was not in flight is a cooperating task with no
            # call, and held to that limit.
            alone = [r for r in runs if r.get("in_flight") is False]
            judged = [(c, max, [r for r in runs if r not in alone],
                       grace + 200 + min(5000, lease // 2)),
                      (f"{c}, no call in flight", p95_of, alone, 200)]
        elif task == "cooperating":
            judged = [(c, p95_of, runs, 200)]
        else:
            judged = [(c, max, runs, grace + 200)]
        for label, reduce, part, limit in judged:
            values = values_of(part, "cancel_ms")
            if values:
                value = reduce(values)
                violated.append(value > limit)
                evidence.append(f"{label}: {fmt(value, 1)} (<= {limit})")
    # The chaos values are listed apart: they hold the harness's own pauses.
    reaped, limit = [], FULL["e-b4"]["grace_ms"] + 200
    for label, experiments in (("E-B4 and E-B6", ("e-b4", "e-b6")),
                               ("E-B6 chaos", ("e-b6-chaos",))):
        values = [v for e in experiments
                  for v in values_of([r for r in every[e] if "in-flight" not in r["cell"]],
                                     "reclaim_to_reaped_ms")]
        if values:
            violated.append(max(values) > limit)
            evidence.append(f"{label} reclaim to reaped max of {len(values)}: "
                            f"{fmt(max(values), 1)} (<= {limit})")
        reaped += values
    violated += [r.get("passed") is False for r in every["e-b4"]]
    excluded = sum(bool(r.get("excluded")) for r in every["e-b4"])
    if excluded:
        evidence.append(f"{excluded} E-B4 runs excluded")
    out.append(("AC-B6", bounded(any(violated), complete("e-b4", "e-b6", "e-b6-chaos")
                                 and None not in violated and not excluded and bool(reaped)),
                "; ".join(evidence) or "no data"))

    failed = sum(not r["passed"] for r in every["e-b5"])
    overshoot = max(values_of(every["e-b5"], "overshoot_ms"), default=None)
    limit = FULL["e-b5"]["grace_ms"] + 200
    out.append(("AC-B7", bounded(bool(failed) or (overshoot or 0) > limit,
                                 complete("e-b5") and overshoot is not None),
                f"{failed} of {len(every['e-b5'])} fixtures not stopped or misclassified; "
                f"largest overshoot {fmt(overshoot, 1)} ms (<= {limit})"))

    out.append(("AC-B8", *resources(every["e-b3"], complete("e-b3"))))

    checked = [r for e in ("e-b1", "e-b2a", "e-b2b", "e-b2c", "e-b3", "e-b4", "e-b5", "e-b6",
                           "e-b6-chaos") for r in every[e]]
    wrong = sum(map(failed_result, checked))
    experiments = [e for e in EXPERIMENTS if e != "e-b0"]
    exhausted = sum(r.get("jobs_exhausted", 0) for r in checked
                    if r.get("bench_mode") == "epochflow")
    out.append(("AC-B9", bounded(bool(wrong), complete(*experiments)),
                f"{wrong} failed results in {len(checked)} completed runs; {exhausted} chaos "
                "jobs failed by attempt exhaustion, reported below and not counted"))

    checked = [r for e in ("e-b1", "e-b4", "e-b6", "e-b6-chaos") for r in every[e]]
    survivors = sum(r.get("orphans") or 0 for r in checked)
    out.append(("AC-B10", bounded(bool(survivors),
                                  complete("e-b1", "e-b4", "e-b6", "e-b6-chaos")),
                f"{survivors} surviving task processes in {len(checked)} completed runs"))

    totals = [coverage(env, r) for env, r in data.values()]
    gaps = sum(t["errored"] + t["missing"] for t in totals)
    short = sum(len(set(plan(e, params_for(e, False)))
                    - {run_key(r) for r in completed(rows)}) for e, (_, rows) in data.items())
    unexplained = sum(not why for env, r in data.values()
                      for *_, why in errored_attempts(env, r))
    out.append(("AC-B11", NOT_MET if totals and (len(data) != len(EXPERIMENTS) or gaps or short)
                else INCONCLUSIVE if not totals or unexplained else MET,
                f"{len(data)} of {len(EXPERIMENTS)} experiments; {gaps} runs errored or missing; "
                f"{short} of the methodology's runs without a result; "
                f"{unexplained} errored attempts without an explanation; hypotheses and unmet "
                "criteria are listed here"))
    out.append(("AC-B12", INCONCLUSIVE,
                "a reviewer's check: one command per experiment in docs/operations.md and in "
                "each environment.json"))
    return out


def resources(rows, complete):
    """(verdict, evidence) of AC-B8 over the E-B3 runs."""
    failed = sum(r.get("passed") is False for r in rows)
    rows = [r for r in rows if "fd_final" in r]
    if not rows:
        return (NOT_MET if failed else INCONCLUSIVE), f"{failed} failed runs; no samples"
    by = {(r["arm"], r["rep"]): r for r in rows}

    def change(r):
        return r["fd_final"] - r["fd_after_first"]

    def trend(r):
        s, n = r["fd_samples"], max(1, len(r["fd_samples"]) // 4)
        return median(s[-n:]) - median(s[:n]) if s else 0

    growth = max(r["rss_final_kib"] - r["rss_after_first_kib"] for r in rows)
    fds = max(abs(change(r)) for r in rows)
    leftovers = sum(r["zombies"] + r["leftovers"] for r in rows)
    apart = max((abs(change(by[PROCESS, rep]) - change(r))
                 for (arm, rep), r in by.items() if arm == THREAD and (PROCESS, rep) in by),
                default=0)
    rising = max(map(trend, rows))
    partial = sum(bool(r.get("sampler_error")) or len(r["fd_samples"]) < MIN_SAMPLES
                  for r in rows)
    verdict = bounded(failed or fds > 4 or apart > 4 or leftovers
                      or growth > ALLOWED_GROWTH_KIB, complete)
    # The methodology does not say what a growth trend is: a rise from the
    # first to the last quarter of the samples of more than the one descriptor
    # a running task holds is left to the reader.
    if verdict == MET and (rising > 1 or partial):
        verdict = INCONCLUSIVE
    return verdict, (f"largest fd change {fds}, process against thread {apart}, rise between "
                     f"the first and last quarter of samples {fmt(rising, 1)}; zombies and "
                     f"leftovers {leftovers}; largest worker RSS growth {growth / 1024:.1f} MiB; "
                     f"{failed} failed runs; {partial} runs with a dead sampler or fewer than "
                     f"{MIN_SAMPLES} samples")


def gate(result):
    """True only if every criterion marked "Gate" is met."""
    verdicts = {i: v for i, v, _ in result}
    return all(verdicts[i] == MET for i in GATE)


def proposed(data):
    """The chaos reclaim-to-reaped without the harness's pause, against ADR
    0012's bound with a proxied call in flight (amendment 2, items 30 and 31)."""
    rows = completed(data["e-b6-chaos"][1]) if "e-b6-chaos" in data else []
    values = values_of(rows, "reclaim_to_reaped_unfrozen_ms")
    # ADR 0012: the grace plus two proxied-RPC timeouts; 500 ms is the workers'.
    limit = FULL["e-b6-chaos"]["grace_ms"] + 200 + 2 * CHAOS_RPC_TIMEOUT_MS
    return ["## Reported beside AC-B6", "",
            "No criterion reads this (methodology amendment 2, items 30 and 31).", "",
            f"- E-B6 chaos reclaim to reaped less the worker's pause, {len(values)} values: "
            f"max {fmt(max(values, default=None), 1)} ms (limit {limit})"]


def hypotheses(data, result):
    verdicts = {i: v for i, v, _ in result}
    evidence = {i: e for i, _, e in result}
    judged = {MET: "not contradicted", NOT_MET: "contradicted", INCONCLUSIVE: INCONCLUSIVE}
    safety = [verdicts["AC-B9"], verdicts["AC-B10"]]
    hb5 = NOT_MET if NOT_MET in safety else INCONCLUSIVE if INCONCLUSIVE in safety else MET
    open_ = "judge from the evidence"
    return [
        ("HB1", "Thread mode is not measurably slower than before", judged[verdicts["AC-B2"]],
         evidence["AC-B2"]),
        ("HB2", "Process recovery takes tens of ms, thread at least the remaining lease", open_,
         evidence["AC-B5"]),
        ("HB3", "Process mode adds a roughly constant cost per job", open_,
         f"{evidence['AC-B4']}; 100 ms work, {evidence['AC-B3']}"),
        ("HB4", "Cooperating cancellation takes ms, non-cooperating about the grace", open_,
         evidence["AC-B6"]),
        ("HB5", "No duplicate effect, invariant violation, or surviving task", judged[hb5],
         f"{evidence['AC-B9']}; {evidence['AC-B10']}"),
    ]


def exhaustion(data):
    """The chaos jobs failed by attempt exhaustion, per arm and cell, and why
    every other failed job counts against AC-B9."""
    rows = [r for r in (completed(data["e-b6-chaos"][1]) if "e-b6-chaos" in data else [])
            if r.get("bench_mode") == "epochflow"]
    counts, counted = [], []
    for arm in MODES:
        of_arm = [r for r in rows if r["arm"] == arm]
        for cell in [*sorted({r["cell"] for r in of_arm}, key=natural), "all"]:
            runs = [r for r in of_arm if cell in ("all", r["cell"])]
            jobs = sum(r.get("jobs", 0) for r in runs)
            n = sum(r.get("jobs_exhausted", 0) for r in runs)
            if jobs:
                counts.append([arm, cell, n, jobs, f"{100 * n / jobs:.3f}%"])
    for r in rows:
        counted += [f"- {r['arm']}, {r['cell']}, rep {r['rep']}, job {j['job']}: {j['why']}"
                    for j in r.get("failed_jobs", []) if j["why"]]
    return ["## Chaos jobs failed by attempt exhaustion", "",
            "Every attempt ended by an injected fault (methodology amendment 2, item 32). "
            "They count against neither AC-B9 nor HB5.", "",
            *table(["Arm", "Cell", "Exhausted", "Jobs", "Rate"], counts),
            *(["", "Other failed jobs, counted against AC-B9:", "", *counted] if counted else [])]


def summary(data):
    result = criteria(data)
    lines = ["# Phase B benchmark summary", "",
             "Generated by `scripts/bench_phase_b.py`. Criteria and thresholds: "
             "[methodology](methodology.md).", ""]
    if any(env.get("smoke") for env, _ in data.values()):
        lines += ["**Contains smoke runs: the verdicts mean nothing.**", ""]
    lines += table(["Criterion", "Result", "Evidence"],
                   [[i, v, e] for i, v, e in result])
    lines += ["", *exhaustion(data)]
    lines += ["", "## Default-mode gate", "",
              f"Criteria: {', '.join(GATE)}. " + (
                  "Every one is met: `--isolation=process` becomes the default."
                  if gate(result) else
                  "Not every one is met: the default stays `thread`."), "",
              "Zero-work throughput ratios, process / thread, reported without a threshold "
              "(a zero-work job measures process startup against almost nothing):", ""]
    ratios = []
    for experiment in ("e-b2a", "e-b2c"):
        rows = included(data[experiment][1]) if experiment in data else []
        ratios += [[experiment.upper(), cell,
                    fmt(median(pair_ratios(rows, cell, PROCESS, THREAD,
                                           "throughput_jobs_per_s")), 3)]
                   for cell in sorted({c for c, _ in cells(rows)}, key=natural)]
    lines += table(["Experiment", "Cell", "Ratio median"], ratios)
    lines += ["", *proposed(data)]
    lines += ["", "## Hypotheses", ""]
    lines += table(["Hypothesis", "Statement", "Result", "Evidence"], hypotheses(data, result))
    attempts = [[e, ident, "yes" if replaced else "no",
                 r["error"].split("\n")[0][:200].replace("|", "/"), why or "none"]
                for e, (env, rows) in data.items()
                for ident, r, replaced, why in errored_attempts(env, rows)]
    lines += ["", "## Errored attempts", ""]
    lines += table(["Experiment", "Id", "Replaced", "Error", "Explanation"],
                   attempts) if attempts else ["None."]
    lines += ["", "## Experiments", ""]
    lines += table(["Experiment", "Planned", "Completed", "Excluded", "Errored", "Missing"],
                   [[f"[{e.upper()}]({e}/summary.md)", *coverage(env, rows).values()]
                    for e, (env, rows) in data.items()])
    return "\n".join(lines)


def write_summaries(out, data):
    for experiment, (env, rows) in data.items():
        os.makedirs(os.path.join(out, experiment), exist_ok=True)
        with open(os.path.join(out, experiment, "summary.md"), "w") as f:
            f.write(render(experiment, env, rows) + "\n")
    with open(os.path.join(out, "summary.md"), "w") as f:
        f.write(summary(data) + "\n")


def cmd_aggregate(a):
    data = {e: d for e in EXPERIMENTS if (d := load_experiment(a.out, e))}
    if not data:
        raise SystemExit(f"no experiment results under {a.out}")
    write_summaries(a.out, data)
    print(f"wrote {os.path.join(a.out, 'summary.md')}")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--experiment", required=True,
                   help=f"{', '.join(EXPERIMENTS)}, a comma-separated list, or all")
    r.add_argument("--bin", required=True, help="directory with the Phase B binaries")
    r.add_argument("--dsn", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--baseline-bin", help="pre-Phase-B binaries (E-B0)")
    r.add_argument("--baseline-checker", help="the baseline's check-invariants.sql (default: "
                                              "../../scripts/ from --baseline-bin)")
    r.add_argument("--fixture-task", help="epochflow_fixture_task (default: ../tests/ from --bin)")
    r.add_argument("--artifact-root", help="directory for the per-run artifact directories "
                                           "(default: bench-artifacts in the build tree)")
    r.add_argument("--pg-container", help="PostgreSQL container, for its CPU time")
    r.add_argument("--smoke", action="store_true", help="tiny runs that only exercise the code")
    r.add_argument("--quiet-host-cores", type=float, default=bench_matrix.QUIET_HOST_MAX_CORES,
                   help="start a run only while other processes keep at most this many "
                        "cores busy (smoke tests set it high)")
    r.add_argument("--allow-debug", action="store_true",
                   help="measure a non-Release build (numbers are not meaningful)")
    pl = sub.add_parser("plan")
    pl.add_argument("--experiment", default="all")
    pl.add_argument("--smoke", action="store_true")
    for parser in (r, pl):
        parser.add_argument("--reps", type=int, help="override the repetitions")
        parser.add_argument("--order-seed", type=int, default=1)
    ag = sub.add_parser("aggregate")
    ag.add_argument("--out", required=True)
    a = p.parse_args()
    return {"run": cmd_run, "plan": cmd_plan, "aggregate": cmd_aggregate}[a.command](a)


if __name__ == "__main__":
    sys.exit(main())
