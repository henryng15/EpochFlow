#!/usr/bin/env python3
"""Phase A experiments (docs/benchmarks/phase-a/methodology.md): E-A0 capacity
against the pre-Phase-A build, E-A1 checkpoint overhead, E-A2 recovery after one
SIGKILL, E-A3 goodput under periodic SIGKILL, E-A4 correctness under faults.

  run        execute the planned runs of --experiment not yet recorded in
             OUT/<experiment>/raw.jsonl (resumable; errored runs are retried),
             then write the summaries
  aggregate  rewrite OUT/<experiment>/summary.md and OUT/summary.md from the
             raw rows

Example (one experiment, one command):
  scripts/bench_phase_a.py run --experiment e-a1 --bin build-release/bin \\
      --dsn "$(scripts/bench-db.sh dsn)" --out docs/benchmarks/phase-a

--smoke shrinks every experiment to seconds to exercise the code; its numbers
mean nothing. Standard library only; needs psql. See docs/operations.md.
"""

import argparse
import datetime
import hashlib
import json
import os
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bench  # noqa: E402
import bench_capacity  # noqa: E402
import bench_matrix  # noqa: E402
import epochflow_cluster  # noqa: E402
from epochflow_cluster import Cluster  # noqa: E402

EXPERIMENTS = ("e-a0", "e-a1", "e-a2", "e-a3", "e-a4")
OFF, ON, STALL3 = "off", "on", "on-stall3"
BASELINE, PHASE_A = "baseline", "phase-a"
STALL3_LIMIT = 3

FAULTS = ("torn_write", "crash_before_commit", "crash_after_commit", "corrupt_newest",
          "corrupt_both", "missing_newest", "missing_both", "stale_commit", "gc_race",
          "disk_full", "reserve", "second_coordinator", "unusable_worker",
          "coordinator_kill", "unresolved_external")

# Methodology values. E-A0 uses the Stage 0 capacity parameters.
FULL = {
    "e-a0": {"reps": 5, "workers": [1, 16], "pool": 16, "warmup_s": 2, "measure_s": 8,
             "backlog": 60000},
    "e-a1": {"reps": 5, "state_mib": [1, 16, 64, 256], "intervals_s": [1, 5, 20], "job_s": 60,
             "lease_ms": 10000, "reclaim_ms": 1000},
    "e-a2": {"reps": 20, "state_mib": [16, 64], "interval_s": 5, "job_s": 60,
             "lease_ms": 10000, "reclaim_ms": 1000},
    "e-a3": {"reps": 10, "workers": 4, "jobs": 16, "state_mib": 16, "job_s": 60,
             "interval_s": 5, "kill_periods_s": [10, 3], "lease_ms": 1000, "reclaim_ms": 100,
             "gc_grace_ms": 30000, "gc_interval_ms": 10000, "max_attempts": 50,
             "timeout_s": 3600},
    "e-a4": {"reps": 20, "faults": list(FAULTS), "state_mib": 4, "job_s": 8,
             "interval_s": 0.8, "lease_ms": 1000, "reclaim_ms": 100},
}
SMOKE = {
    "e-a0": {"reps": 1, "workers": [1, 2], "pool": 4, "warmup_s": 1, "measure_s": 2,
             "backlog": 4000},
    "e-a1": {"reps": 1, "state_mib": [1], "intervals_s": [0.5], "job_s": 2},
    "e-a2": {"reps": 1, "state_mib": [1], "interval_s": 0.5, "job_s": 3,
             "lease_ms": 1000, "reclaim_ms": 100},
    "e-a3": {"reps": 1, "workers": 2, "jobs": 3, "state_mib": 1, "job_s": 3,
             "interval_s": 0.4, "kill_periods_s": [5], "gc_interval_ms": 500,
             "timeout_s": 120},
    # crash-mid-put needs a blob of more than one 1 MiB write.
    "e-a4": {"reps": 1, "state_mib": 2, "job_s": 3, "interval_s": 0.3},
}

ARTIFACT_SLACK_S = 5  # a write is logged after its commit, not when it lands
# The store's identity file (src/blob/fs_blob_store.h): metadata, not artifact bytes.
STORE_MARKER = "epochflow-blobstore"
MAX_MARKER_BYTES = 4096  # kMaxIdentityBytes
FAULT_TIMEOUT_S = 120


def params_for(experiment, smoke, reps=None):
    p = dict(FULL[experiment])
    if smoke:
        p.update(SMOKE[experiment])
    if reps is not None:
        p["reps"] = reps
    return p


# --- plan -------------------------------------------------------------------

def plan(experiment, p, order_seed=1):
    """Every (cell, arm, rep) in a seeded random order. The arms that are
    compared (same cell and rep) run back to back, in random order."""
    reps = range(1, p["reps"] + 1)
    if experiment == "e-a0":
        units = [(f"workers={w}", (BASELINE, PHASE_A), r) for w in p["workers"] for r in reps]
    elif experiment == "e-a1":
        arms = (OFF, *(f"{i:g}s" for i in p["intervals_s"]))
        units = [(f"mib={m}", arms, r) for m in p["state_mib"] for r in reps]
    elif experiment == "e-a2":
        units = [(f"mib={m}", (OFF, ON), r) for m in p["state_mib"] for r in reps]
    elif experiment == "e-a3":
        units = [(f"period={k:g}s", (OFF, ON, STALL3), r)
                 for k in p["kill_periods_s"] for r in reps]
    else:
        units = [(f, ("fault",), r) for f in p["faults"] for r in reps]
    rng = random.Random(order_seed)
    rng.shuffle(units)
    return [(cell, arm, r) for cell, arms, r in units for arm in rng.sample(arms, len(arms))]


def run_key(row):
    return (row["cell"], row["arm"], row["rep"])


def pending(planned, done):
    """Planned runs without a completed row. Errored runs are tried again;
    completed ones, excluded included, never are."""
    completed_runs = {run_key(r) for r in done if "error" not in r}
    return [p for p in planned if p not in completed_runs]


def exclusion(row):
    """Why a completed run is left out of the statistics, else "". Retries in a
    checkpointing cell are results, and in the fault experiments they are the
    point; neither excludes a run."""
    if "error" in row:
        return ""
    if row["experiment"] == "e-a0" and row.get("backlog_exhausted"):
        return "backlog exhausted"
    no_fault_off = row["experiment"] == "e-a0" or (row["experiment"] == "e-a1"
                                                   and row["arm"] == OFF)
    if no_fault_off and any(row.get(k) for k in ("retries", "lease_expirations",
                                                 "rejected_reports", "lease_lost")):
        return "retries or lease expirations without checkpointing or faults"
    if row["experiment"] == "e-a2" and not row.get("kills"):
        return "the job finished before the kill"
    return ""


def blocking(row):
    """A result that stops Phase A until explained (methodology, Blocking)."""
    return [k for k in ("digest_mismatches", "invariant_violations", "duplicate_effects",
                        "dangling") if row.get(k)]


# --- logs -------------------------------------------------------------------

TRAIN_LINE = re.compile(r"^(\S+Z) worker=(\S+) train job=(\d+) generation=(\d+) (.*)$")
FIELD = re.compile(r"(\w+)=([\d.]+)")
TRAIN_EVENTS = (("step=", "step"), ("saved step=", "saved"),
                ("skipped checkpoint step=", "skipped"), ("resumed from step=", "resumed"),
                ("no valid checkpoint", "from_scratch"))


def parse_line(line):
    """One worker log line as an event dict, else None."""
    m = TRAIN_LINE.match(line)
    if not m:
        return bench_capacity.parse_log_line(line)
    ts, worker, job, generation, text = m.groups()
    event = {"ts": bench_capacity.parse_ts(ts), "worker": worker, "job": int(job),
             "generation": int(generation)}
    fields = {k: float(v) for k, v in FIELD.findall(text)}
    for prefix, kind in TRAIN_EVENTS:
        if text.startswith(prefix):
            return {**event, **fields, "event": kind}
    if text.startswith("checkpoint step=") and " unusable: " in text:
        return {**event, "event": "unusable", "step": fields["step"]}
    return None


def attempts_of(events):
    """{(job, generation): what that attempt did}."""
    out = {}
    for e in events:
        a = out.setdefault((e["job"], e["generation"]), {
            "worker": e["worker"], "acquired_ts": None, "first_step_ts": None,
            "first_step": None, "last_step": None, "steps": 0, "load_ms": None,
            "unusable": 0})
        kind = e["event"]
        if kind == "acquired":
            a["acquired_ts"] = e["ts"]
        elif kind == "step":
            step = int(e["step"])
            if a["first_step"] is None:
                a["first_step"], a["first_step_ts"] = step, e["ts"]
            a["last_step"] = step
            a["steps"] += 1
        elif kind in ("resumed", "from_scratch"):
            a["load_ms"] = e.get("load_ms")
        elif kind == "unusable":
            a["unusable"] += 1
    return out


def kill_metrics(kill, attempts):
    """For one SIGKILL {ts, job, generation}: recomputed steps and time to
    resume, from the next attempts of the same job."""
    job, generation = kill["job"], kill["generation"]
    victim = attempts.get((job, generation), {})
    later = [attempts[k] for k in sorted(attempts) if k[0] == job and k[1] > generation]
    ran = next((a for a in later if a["first_step"] is not None), None)
    out = {"job": job, "generation": generation, "recomputed": None, "detection_s": None,
           "load_ms": None, "resume_s": None, "valid_newest": None}
    if victim.get("first_step") is None:
        out["recomputed"] = 0
    elif ran is not None:
        start = max(ran["first_step"] - 1, victim["first_step"] - 1)
        out["recomputed"] = max(0, victim["last_step"] - start)
    if later and later[0]["acquired_ts"] is not None:
        out["detection_s"] = round(later[0]["acquired_ts"] - kill["ts"], 3)
    if ran is not None:
        out["resume_s"] = round(ran["first_step_ts"] - kill["ts"], 3)
        out["load_ms"] = ran["load_ms"]
        out["valid_newest"] = not ran["unusable"]
    return out


def busy_workers(events, since):
    """{worker: (job, generation)} for workers whose current process holds an
    unreported assignment; `since` maps a worker to the number of events seen
    when its process started."""
    holding = {}
    for i, e in enumerate(events):
        if i < since.get(e["worker"], 0):
            continue
        if e["event"] == "acquired":
            holding[e["worker"]] = (e["job"], e["generation"])
        elif e["event"] in ("reported", "lease_lost"):
            holding.pop(e["worker"], None)
    return holding


class Tail:
    """Events of the workers' logs, read incrementally."""

    def __init__(self, cluster):
        self.cluster, self.offsets, self.events = cluster, {}, []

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


# The coordinator's lines: one per GC cycle, and one per commit whose blob it did
# not find (the worker then writes the blob again).
GC_LINE = re.compile(r"blob gc: pruned=\d+ deleted_blobs=(\d+) deleted_temps=(\d+) "
                     r"skipped=\d+ deferred=(\d+)")
RE_PUT_LINE = re.compile(r"rejected checkpoint job=\d+ generation=\d+ step=\d+: no ")


def coordinator_counts(log):
    """GC deletions over every cycle, and commits rejected for a missing blob."""
    found = [tuple(map(int, m)) for m in GC_LINE.findall(log)]
    out = {key: sum(c[i] for c in found)
           for i, key in enumerate(("gc_deleted", "gc_deleted_temps", "gc_deferred"))}
    out["reputs"] = len(RE_PUT_LINE.findall(log))
    return out


# --- artifacts --------------------------------------------------------------

def blob_path(root, digest):
    return os.path.join(root, "sha256", digest[:2], digest)


def blob_problem(root, digest, size, verify_hash=True):
    """Why the referenced blob is missing or invalid, else None."""
    try:
        with open(blob_path(root, digest), "rb") as f:
            if os.fstat(f.fileno()).st_size != size:
                return "wrong size"
            if verify_hash and hashlib.file_digest(f, "sha256").hexdigest() != digest:
                return "digest mismatch"
    except OSError as e:
        return e.strerror
    return None


def misnamed_blobs(root):
    """Files under sha256/ whose content does not hash to their name: what a
    partial write would leave."""
    bad = []
    for directory, _, names in os.walk(os.path.join(root, "sha256")):
        for name in names:
            with open(os.path.join(directory, name), "rb") as f:
                if hashlib.file_digest(f, "sha256").hexdigest() != name:
                    bad.append(name)
    return bad


def directory_bytes(root):
    """Bytes of the files under `root`, except the store marker."""
    total = 0
    for directory, _, names in os.walk(root):
        for name in names:
            if directory == root and name == STORE_MARKER:
                continue
            try:
                total += os.lstat(os.path.join(directory, name)).st_size
            except FileNotFoundError:
                pass
    return total


def legacy_marker_bytes(r):
    """Marker bytes that a row written before `marker_excluded` counted in every
    sample: the first sample, taken before any blob is referenced, when it is no
    larger than a marker can be. 0 when that cannot be told, so nothing is excused."""
    if r.get("marker_excluded") or not r.get("artifact_samples"):
        return 0
    _, total, referenced = r["artifact_samples"][0]
    return total if referenced == 0 and 0 < total <= MAX_MARKER_BYTES else 0


def artifact_excess(samples, writes, window_s):
    """Largest amount by which the directory exceeded referenced bytes plus the
    bytes written in the last grace period and GC interval (NFR-A7). `samples`
    holds (ts, directory_bytes, referenced_bytes), `writes` (ts, bytes)."""
    return max((total - referenced
                - sum(b for at, b in writes
                      if ts - window_s - ARTIFACT_SLACK_S <= at <= ts + ARTIFACT_SLACK_S)
                for ts, total, referenced in samples), default=None)


class Sampler(threading.Thread):
    """Every 200 ms the peak RSS of the cluster's workers; every
    second the artifact directory size and, after a presence check of every
    referenced blob, the referenced bytes."""

    def __init__(self, cluster, root):
        super().__init__(daemon=True)
        self.cluster, self.root = cluster, root
        self.hwm_kib, self.samples = {}, []
        self.dangling, self.errors = {}, 0
        self.stop = threading.Event()

    def sample_processes(self):
        for proc in list(self.cluster.processes.values()) + list(self.cluster.retired):
            if proc.poll() is not None:
                continue
            try:
                value = bench_matrix.proc_field(f"/proc/{proc.pid}/status", "VmHWM")
            except OSError:
                continue  # exited meanwhile
            if value:
                self.hwm_kib[proc.pid] = int(value.split()[0])

    def references(self):
        lines = self.cluster.psql(
            "SELECT DISTINCT encode(digest, 'hex'), size_bytes FROM checkpoints")
        return [(d, int(s)) for d, s in (line.split("|") for line in lines)]

    def sample_artifacts(self):
        refs = self.references()
        missing = [(d, s) for d, s in refs if blob_problem(self.root, d, s, verify_hash=False)]
        if missing:
            # A row may have been pruned and its file collected since the query.
            still = set(self.references())
            for d, s in missing:
                problem = (d, s) in still and blob_problem(self.root, d, s, verify_hash=False)
                if problem:
                    self.dangling[d] = problem
        self.samples.append((round(time.time(), 3), directory_bytes(self.root),
                             sum(s for _, s in refs)))

    def run(self):
        next_artifacts = 0
        while not self.stop.wait(0.2):
            self.sample_processes()
            if time.monotonic() >= next_artifacts:
                next_artifacts = time.monotonic() + 1
                try:
                    self.sample_artifacts()
                except Exception:  # counted; the run's final check is separate
                    self.errors += 1

    def finish(self):
        if self.is_alive():
            self.stop.set()
            self.join()


# --- one run ----------------------------------------------------------------

class Context:
    """What every run of one experiment shares."""

    def __init__(self, a, experiment, p, out):
        self.a, self.experiment, self.p, self.out = a, experiment, p, out
        self.bin = a.bin

    def cached(self, name):
        path = os.path.join(self.out, name)
        if not os.path.exists(path):
            return {}
        with open(path) as f:
            return json.load(f)

    def cache(self, name, value):
        with open(os.path.join(self.out, name), "w") as f:
            json.dump(value, f, indent=2, sort_keys=True)


class Run:
    """A coordinator with a fresh schema and a fresh artifact directory, and
    workers that log every step."""

    def __init__(self, ctx, lease_ms, reclaim_ms, coordinator_args=()):
        self.ctx = ctx
        self.root = tempfile.mkdtemp(prefix="blobs-", dir=ctx.a.artifact_root)
        self.cluster = Cluster(ctx.bin, ctx.a.dsn, prefix="pha", lease_ms=lease_ms,
                               reclaim_ms=reclaim_ms,
                               coordinator_args=[f"--blob-dir={self.root}", *coordinator_args])
        self.tail = Tail(self.cluster)
        self.sampler = Sampler(self.cluster, self.root)
        # Commits of large states need the worker's default deadline; a short
        # lease needs one that leaves room for a renewal. The last flag wins.
        self.rpc_timeout_ms = min(5000, lease_ms // 2)

    def __enter__(self):
        try:
            self.cluster.start_coordinator()
        except BaseException:
            self.__exit__()
            raise
        self.sampler.start()
        return self

    def __exit__(self, *exc):
        self.sampler.finish()
        try:
            self.cluster.close()
        finally:
            shutil.rmtree(self.root, ignore_errors=True)

    def start_worker(self, name, fault=None, skip=0, count=1):
        extra = [f"--blob-dir={self.root}", "--log-steps",
                 f"--rpc-timeout-ms={self.rpc_timeout_ms}"]
        if skip:
            extra.append(f"--fault-skip={skip}")
        if count != 1:
            extra.append(f"--fault-count={count}")
        return self.cluster.start_worker(name, fault=fault, extra_args=extra)

    def kill(self, name):
        """SIGKILL; returns the time of the signal."""
        self.sampler.sample_processes()
        proc = self.cluster.processes[name]
        at = time.time()
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        self.tail.poll()
        return at

    def submit(self, payload, max_attempts=0, stall_limit=0):
        out = self.cluster.ctl("submit", f"--payload={payload}",
                               f"--max-attempts={max_attempts}", f"--stall-limit={stall_limit}")
        return int(out.stdout.split()[0])

    def wait(self, predicate, what, timeout, interval=0.02):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.tail.poll()
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        raise RuntimeError(f"timed out waiting for {what}\n{self.cluster.logs()[-1500:]}")

    def rows(self, sql):
        return [line.split("|") for line in self.cluster.psql(sql)]

    def unfinished(self):
        return int(self.rows("SELECT count(*) FROM jobs WHERE state NOT IN "
                             "('COMPLETED', 'FAILED', 'UNKNOWN')")[0][0])

    def wait_finished(self, timeout):
        # Each check starts psql: poll rarely enough not to load the host.
        self.wait(lambda: self.unfinished() == 0, "every job to finish", timeout, interval=0.5)

    def checkpoints(self, job):
        """[(step, generation, digest, size)], newest first."""
        return [(int(s), int(g), d, int(n)) for s, g, d, n in self.rows(
            f"SELECT step, generation, encode(digest, 'hex'), size_bytes FROM checkpoints "
            f"WHERE job_id = {job} ORDER BY step DESC")]

    def check(self, references, injected=()):
        """The correctness checks every run ends with. `references` maps job id
        to the result of an uninterrupted run; `injected` are digests the
        scenario damaged itself."""
        self.sampler.finish()
        self.tail.poll()
        self.cluster.psql("ANALYZE")
        jobs = {int(j): (s, r) for j, s, r in self.rows(
            "SELECT job_id, state, coalesce(convert_from(result, 'UTF8'), '') FROM jobs")}
        dangling = dict(self.sampler.dangling)
        for digest, size in self.sampler.references():
            problem = blob_problem(self.root, digest, size)
            if problem:
                dangling[digest] = problem
        [[retries, max_rows]] = self.rows(
            "SELECT coalesce(sum(attempts) - count(*), 0), (SELECT coalesce(max(n), 0) FROM "
            "(SELECT count(*) AS n FROM checkpoints GROUP BY job_id) t) "
            "FROM jobs WHERE attempts > 0")
        [[expired, duplicates]] = self.rows(
            "SELECT (SELECT count(*) FROM job_attempts WHERE outcome = 'LEASE_EXPIRED'), "
            "(SELECT count(*) - count(DISTINCT job_id) FROM ledger_entries)")
        violations = self.cluster.violations()
        return {
            "jobs": len(jobs),
            "jobs_completed": sum(s == "COMPLETED" for s, _ in jobs.values()),
            "digest_mismatches": sum(1 for j, want in references.items()
                                     if jobs.get(j, ("", ""))[0] == "COMPLETED"
                                     and jobs[j][1] != want),
            "invariant_violations": len(violations),
            "violations": violations[:10],
            "duplicate_effects": int(duplicates),
            "dangling": {d: p for d, p in dangling.items() if d not in injected},
            "dangling_injected": sum(d in injected for d in dangling),
            "unusable_checkpoints": sum(e["event"] == "unusable" for e in self.tail.events),
            "retries": int(retries),
            "lease_expirations": int(expired),
            "max_checkpoint_rows": int(max_rows),
        }

    def metrics(self, window_s):
        """Save times, GC counts, artifact bytes and peak RSS of the run."""
        saves = [e for e in self.tail.events if e["event"] == "saved"]
        writes = [(e["ts"], e["bytes"]) for e in saves]
        return {
            "saves": len(saves),
            "save_ms": [[e[k] for k in ("serialize_ms", "hash_ms", "put_ms", "commit_ms")]
                        for e in saves],
            "skipped_saves": sum(e["event"] == "skipped" for e in self.tail.events),
            **coordinator_counts(self.cluster.read("coordinator.log")),
            "bytes_written": int(sum(b for _, b in writes)),
            "artifact_bytes_max": max((s[1] for s in self.sampler.samples), default=0),
            "artifact_excess_bytes": artifact_excess(self.sampler.samples, writes, window_s),
            "marker_excluded": True,
            "artifact_samples": self.sampler.samples,
            "sampler_errors": self.sampler.errors,
            "worker_peak_rss_kib": max(self.sampler.hwm_kib.values(), default=None),
        }


def train_payload(mib, steps, seed, every=0):
    return (f"task=train;steps={steps};state_mib={mib};seed={seed}"
            + (f";checkpoint_every={every}" if every else ""))


def calibrate(ctx, mib):
    """Seconds per step at `mib`, measured once per result directory."""
    cache = ctx.cached("calibration.json")
    key = f"state_mib={mib}"
    if key not in cache:
        steps = max(30, 1000 // mib)
        with Run(ctx, 10000, 1000) as r:
            r.start_worker("calibration")
            r.submit(train_payload(mib, steps, 1))
            r.wait_finished(1800)
            times = [e["ts"] for e in r.tail.poll() if e["event"] == "step"]
        # Log timestamps have millisecond resolution; never return zero.
        step_s = max((times[-1] - times[0]) / (len(times) - 1), 1e-5)
        cache[key] = {"step_s": step_s, "calibration_steps": steps}
        ctx.cache("calibration.json", cache)
    return cache[key]["step_s"]


def sizing(ctx, mib, job_s, interval_s):
    """(steps of a job_s job, checkpoint_every for interval_s, step time)."""
    step_s = calibrate(ctx, mib)
    steps = max(4, round(job_s / step_s))
    every = max(1, round(interval_s / step_s)) if interval_s else 0
    return steps, every, step_s


def reference_digests(ctx, payloads):
    """{payload: result of an uninterrupted run without checkpoints}, computed
    once per result directory with the same binaries."""
    cache = ctx.cached("references.json")
    missing = [p for p in dict.fromkeys(payloads) if p not in cache]
    if missing:
        with Run(ctx, 10000, 1000) as r:
            for i in range(min(4, len(missing))):
                r.start_worker(f"reference{i}")
            ids = {r.submit(p): p for p in missing}
            r.wait_finished(3600)
            for job, state, result in r.rows("SELECT job_id, state, "
                                             "convert_from(result, 'UTF8') FROM jobs"):
                if state != "COMPLETED":
                    raise RuntimeError(f"reference run ended {state}: {ids[int(job)]}")
                cache[ids[int(job)]] = result
        ctx.cache("references.json", cache)
    return {p: cache[p] for p in payloads}


def run_e_a0(ctx, cell, arm, rep):
    a, p = ctx.a, ctx.p
    bin_dir = a.baseline_bin if arm == BASELINE else ctx.bin
    args = argparse.Namespace(pg_options={}, diagnose=False, backlog=p["backlog"],
                              pg_container={arm: a.pg_container} if a.pg_container else {},
                              warmup_s=p["warmup_s"], measure_s=p["measure_s"])
    checker = epochflow_cluster.CHECKER
    if arm == BASELINE:
        # The baseline schema has no checkpoint tables; use its own checker.
        epochflow_cluster.CHECKER = a.baseline_checker
    try:
        row = bench_capacity.run_one(args, (arm, bin_dir, a.dsn), "echo",
                                     int(cell.split("=")[1]), p["pool"])
    finally:
        epochflow_cluster.CHECKER = checker
    if "error" in row:
        raise RuntimeError(row["error"])
    row["duplicate_effects"] = row["duplicate_ledger_entries"]
    return row


def run_e_a1(ctx, cell, arm, rep):
    p, mib = ctx.p, int(cell.split("=")[1])
    steps, every, _ = sizing(ctx, mib, p["job_s"], 0 if arm == OFF else float(arm.rstrip("s")))
    base = train_payload(mib, steps, 1)
    reference = reference_digests(ctx, [base])[base]
    with Run(ctx, p["lease_ms"], p["reclaim_ms"]) as r:
        r.start_worker("w1")
        job = r.submit(train_payload(mib, steps, 1, every))
        r.wait_finished(20 * p["job_s"] + 300)
        result = r.check({job: reference})
        [[run_time]] = r.rows("SELECT extract(epoch FROM max(finished_at) FILTER "
                              "(WHERE outcome = 'COMPLETED') - min(started_at)) "
                              "FROM job_attempts")
        return {"state_mib": mib, "steps": steps, "checkpoint_every": every,
                "run_time_s": float(run_time) if run_time else None,
                **result, **r.metrics(120 + 60)}


def run_e_a2(ctx, cell, arm, rep):
    p, mib = ctx.p, int(cell.split("=")[1])
    steps, interval_steps, step_s = sizing(ctx, mib, p["job_s"], p["interval_s"])
    every = interval_steps if arm == ON else 0
    base = train_payload(mib, steps, 1)
    reference = reference_digests(ctx, [base])[base]
    # Same kill time in both arms of a pair.
    fraction = random.Random(f"{ctx.a.order_seed}:{mib}:{rep}").uniform(0.1, 0.9)
    with Run(ctx, p["lease_ms"], p["reclaim_ms"]) as r:
        r.start_worker("w1")
        job = r.submit(train_payload(mib, steps, 1, every))
        first = r.wait(lambda: attempts_of(r.tail.events).get((job, 1), {}).get("first_step_ts"),
                       "the first step", 300)
        kill_at = first + fraction * steps * step_s
        r.wait(lambda: time.time() >= kill_at or r.unfinished() == 0, "the kill time",
               20 * p["job_s"] + 300, interval=0.2)
        kills = []
        if r.unfinished():
            kills.append({"ts": r.kill("w1"), "job": job, "generation": 1})
            r.start_worker("w2")
        r.wait_finished(20 * p["job_s"] + 300)
        result = r.check({job: reference})
        attempts = attempts_of(r.tail.events)
        executed = sum(a["steps"] for a in attempts.values())
        return {"state_mib": mib, "steps": steps, "checkpoint_every": every, "K": every,
                "kill_fraction": round(fraction, 4),
                "kills": [kill_metrics(k, attempts) for k in kills],
                "executed_steps": executed,
                "goodput": steps * result["jobs_completed"] / executed if executed else None,
                **result, **r.metrics(120 + 60)}


def run_e_a3(ctx, cell, arm, rep):
    p = ctx.p
    period = float(cell.split("=")[1].rstrip("s"))
    mib, count = p["state_mib"], p["jobs"]
    steps, interval_steps, _ = sizing(ctx, mib, p["job_s"], p["interval_s"])
    every = 0 if arm == OFF else interval_steps
    bases = [train_payload(mib, steps, seed) for seed in range(1, count + 1)]
    references = reference_digests(ctx, bases)
    gc = [f"--blob-gc-interval-ms={p['gc_interval_ms']}",
          f"--blob-gc-grace-ms={p['gc_grace_ms']}"]
    with Run(ctx, p["lease_ms"], p["reclaim_ms"], gc) as r:
        for i in range(p["workers"]):
            r.start_worker(f"w{i + 1}")
        started = time.time()
        jobs = {}
        for seed, base in enumerate(bases, 1):
            job = r.submit(train_payload(mib, steps, seed, every), p["max_attempts"],
                           STALL3_LIMIT if arm == STALL3 else 0)
            jobs[job] = references[base]
        rng = random.Random(f"{ctx.a.order_seed}:{period}:{rep}")
        kills, since, next_kill, next_check = [], {}, time.time() + period, 0
        timed_out = False
        while True:
            events = r.tail.poll()
            now = time.time()
            if now >= next_check:
                if r.unfinished() == 0:
                    break
                for name, proc in r.cluster.processes.items():
                    if proc.poll() is not None:
                        raise RuntimeError(f"{name} exited on its own\n{r.cluster.logs()[-1500:]}")
                next_check = now + 0.5
            if now - started > p["timeout_s"]:
                timed_out = True
                break
            if now >= next_kill:
                next_kill += period
                holding = busy_workers(events, since)
                if holding:
                    victim = rng.choice(sorted(holding))
                    job, generation = holding[victim]
                    kills.append({"ts": r.kill(victim), "job": job, "generation": generation})
                    since[victim] = len(r.tail.events)
                    r.start_worker(victim)
            time.sleep(0.02)
        finished = time.time()
        result = r.check(jobs)
        attempts = attempts_of(r.tail.events)
        executed = sum(a["steps"] for a in attempts.values())
        useful = steps * result["jobs_completed"]
        return {"state_mib": mib, "steps": steps, "checkpoint_every": every,
                "kill_period_s": period, "timed_out": timed_out,
                "kills": [kill_metrics(k, attempts) for k in kills],
                "useful_steps": useful, "executed_steps": executed,
                "goodput": useful / executed if executed else None,
                "useful_steps_per_s": round(useful / (finished - started), 2),
                **result, **r.metrics((p["gc_grace_ms"] + p["gc_interval_ms"]) / 1000)}


# --- E-A4 faults -------------------------------------------------------------

class Scenario:
    """One job of an E-A4 run, and the named checks it must pass. `rng` is
    seeded by the repetition and picks where in the job the fault lands."""

    def __init__(self, run, payload, every, rep, rng):
        self.r, self.payload, self.every, self.rep, self.rng = run, payload, every, rep, rng
        self.checks, self.injected, self.extra, self.job = {}, set(), {}, None

    def submit(self):
        self.job = self.r.submit(self.payload, max_attempts=20)

    def finish(self):
        self.r.wait_finished(FAULT_TIMEOUT_S)

    def wait_log(self, name, pattern, what):
        self.r.wait(lambda: re.search(pattern, self.r.cluster.log(name)), what, FAULT_TIMEOUT_S)

    def attempt(self, generation):
        return [e for e in self.r.tail.poll()
                if e["job"] == self.job and e["generation"] == generation]

    def resumed_step(self, generation):
        """The step `generation` started from; 0 from scratch, None if neither."""
        for e in self.attempt(generation):
            if e["event"] == "resumed":
                return int(e["step"])
            if e["event"] == "from_scratch":
                return 0
        return None


CRASH_FAULTS = {"torn_write": "crash-mid-put", "crash_before_commit": "crash-before-commit",
                "crash_after_commit": "crash-after-commit"}


def crash(s, fault, skip):
    """Runs a worker until it dies at `fault`, after `skip` untouched saves."""
    worker = s.r.start_worker("w1", fault=fault, skip=skip)
    s.submit()
    s.r.wait(lambda: worker.poll() is not None, f"the {fault} fault", FAULT_TIMEOUT_S)
    s.checks["fault fired"] = f"fault={fault} firing" in s.r.cluster.log("w1")


def fault_crash(s, name):
    skip = s.rng.randint(1, 3)
    crash(s, CRASH_FAULTS[name], skip)
    s.checks["no partial blob under a final name"] = not misnamed_blobs(s.r.root)
    s.r.start_worker("w2")
    s.finish()
    # A commit accepted before the crash is the one to resume from.
    saved = skip + (name == "crash_after_commit")
    s.extra["skipped_saves_before_fault"] = skip
    s.checks["resumed from the expected checkpoint"] = s.resumed_step(2) == saved * s.every


def fault_damage(s, name):
    """Corrupts or deletes the newest, or both, referenced blobs of a dead
    worker's job."""
    r = s.r
    crash(s, "crash-before-commit", 2)
    rows = r.checkpoints(s.job)
    for _, _, digest, _ in rows[:1 if name.endswith("newest") else 2]:
        s.injected.add(digest)
        if name.startswith("missing"):
            os.remove(blob_path(r.root, digest))
        else:
            with open(blob_path(r.root, digest), "r+b") as f:
                f.seek(100)
                byte = f.read(1)
                f.seek(100)
                f.write(bytes([byte[0] ^ 0xFF]))
    r.start_worker("w2")
    s.finish()
    expected = rows[1][0] if name.endswith("newest") else 0
    s.checks["fell back to the expected step"] = s.resumed_step(2) == expected


def fault_stale_commit(s, name):
    r = s.r
    stale = r.start_worker("w1", fault="pause-before-commit", skip=s.rng.randint(0, 3))
    s.submit()

    def stopped():
        with open(f"/proc/{stale.pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] == "T"
    r.wait(stopped, "the worker to pause", FAULT_TIMEOUT_S)
    before = {c[0] for c in r.checkpoints(s.job) if c[1] == 1}
    r.start_worker("w2")
    r.wait(lambda: s.attempt(2), "reassignment", FAULT_TIMEOUT_S)
    stale.send_signal(signal.SIGCONT)
    s.wait_log("coordinator",
               rf"rejected checkpoint job={s.job} generation=1 step=\d+ status=STALE",
               "the stale commit")
    s.finish()
    s.checks["stale commit rejected"] = True
    s.checks["no row from the stale commit"] = (
        {c[0] for c in r.checkpoints(s.job) if c[1] == 1} <= before)


def fault_gc_race(s, name):
    r = s.r
    r.start_worker("w1")
    s.submit()

    # Check the references as often as the harness can while the job runs:
    # pruning removes them once it is over.
    def checked_and_done():
        r.sampler.sample_artifacts()
        return r.unfinished() == 0
    r.wait(checked_and_done, "the job to finish", FAULT_TIMEOUT_S)
    s.checks["garbage was collected"] = coordinator_counts(
        r.cluster.read("coordinator.log"))["gc_deleted"] > 0


def fault_window(s, name):
    """--fault-count saves fail; the job completes on its first attempt."""
    fault = "disk-full" if name == "disk_full" else "reserve-reached"
    count = s.rng.randint(1, 3)
    s.r.start_worker("w1", fault=fault, skip=1, count=count)
    s.submit()
    s.finish()
    s.extra["window_saves"] = count
    events = s.attempt(1)
    s.checks["fault fired"] = f"fault={fault} firing" in s.r.cluster.log("w1")
    s.checks["saves in the window were skipped"] = (
        sum(e["event"] == "skipped" for e in events) == count)
    s.checks["saves resumed after the window"] = any(
        e["event"] == "saved" and e["step"] > (1 + count) * s.every for e in events)
    s.checks["one attempt"] = s.r.cluster.job(s.job)["attempts"] == "1"


def fault_second_coordinator(s, name):
    r = s.r
    second = subprocess.run(
        [f"{r.ctx.bin}/epochflow-coordinator", "--listen=127.0.0.1:0",
         f"--dsn={r.cluster.dsn}", f"--blob-dir={r.root}"],
        capture_output=True, text=True, timeout=FAULT_TIMEOUT_S)
    s.checks["second coordinator refused"] = (second.returncode != 0
                                              and "listening on" not in second.stdout)
    r.start_worker("w1")
    s.submit()
    s.finish()


def fault_unusable_worker(s, name):
    r, marker = s.r, os.path.join(s.r.root, "epochflow-blobstore")
    tmp = os.path.join(r.root, "tmp")
    s.submit()
    unmarked = s.rep % 2
    if unmarked:
        os.rename(marker, marker + ".away")
    else:
        os.chmod(tmp, 0o500)
    s.extra["variant"] = "marker removed" if unmarked else "tmp unwritable"
    bad = r.start_worker("w1")
    r.wait(lambda: bad.poll() is not None, "the worker to exit", FAULT_TIMEOUT_S)
    s.checks["worker exited non-zero"] = bad.returncode > 0
    s.checks["acquired nothing"] = r.cluster.job(s.job)["attempts"] == "0"
    if unmarked:
        os.rename(marker + ".away", marker)
    else:
        os.chmod(tmp, 0o755)
    r.start_worker("w2")
    s.finish()


def fault_coordinator_kill(s, name):
    r = s.r
    r.start_worker("w1")
    s.submit()
    r.wait(lambda: r.checkpoints(s.job), "a checkpoint", FAULT_TIMEOUT_S)
    address = r.cluster.address
    r.cluster.kill_coordinator()
    r.cluster.start_coordinator(listen=address)
    s.finish()


def fault_unresolved_external(s, name):
    r = s.r
    r.start_worker("w1", fault="checkpoint-over-charge")
    s.submit()
    s.finish()
    # Long enough for a lease to expire, if the job were still retried.
    time.sleep(2 * r.cluster.lease_ms / 1000)
    job = r.cluster.job(s.job)
    log = r.cluster.log("w1")
    s.checks["checkpoint rejected"] = (
        f"firing job={s.job} generation=1 checkpoint=conflict" in log
        and not r.checkpoints(s.job))
    s.checks["job UNKNOWN after one attempt"] = (job["state"], job["attempts"]) == ("UNKNOWN", "1")
    s.checks["one provider charge"] = len(r.cluster.provider_charges(f"job-{s.job}")) == 1


SCENARIOS = {
    "torn_write": fault_crash, "crash_before_commit": fault_crash,
    "crash_after_commit": fault_crash, "corrupt_newest": fault_damage,
    "corrupt_both": fault_damage, "missing_newest": fault_damage,
    "missing_both": fault_damage, "stale_commit": fault_stale_commit,
    "gc_race": fault_gc_race, "disk_full": fault_window, "reserve": fault_window,
    "second_coordinator": fault_second_coordinator, "unusable_worker": fault_unusable_worker,
    "coordinator_kill": fault_coordinator_kill,
    "unresolved_external": fault_unresolved_external,
}


def run_e_a4(ctx, name, arm, rep):
    p, mib = ctx.p, ctx.p["state_mib"]
    external = name == "unresolved_external"
    coordinator_args, extra = [], {}
    steps = every = 0
    if external:
        payload = "task=external;account=alice;amount_cents=500"
    else:
        steps, every, _ = sizing(ctx, mib, p["job_s"], p["interval_s"])
        if name == "gc_race":
            every = 3
            extra["grace_ms"] = random.Random(f"{ctx.a.order_seed}:gc:{rep}").randint(0, 100)
            coordinator_args = [f"--blob-gc-grace-ms={extra['grace_ms']}",
                                "--blob-gc-interval-ms=10", "--test-only-allow-short-gc-grace"]
        base = train_payload(mib, steps, rep)
        reference = reference_digests(ctx, [base])[base]
        payload = train_payload(mib, steps, rep, every)
    with Run(ctx, p["lease_ms"], p["reclaim_ms"], coordinator_args) as r:
        s = Scenario(r, payload, every, rep, random.Random(f"{ctx.a.order_seed}:{name}:{rep}"))
        s.extra = extra
        SCENARIOS[name](s, name)
        result = r.check({} if external else {s.job: reference}, s.injected)
        # Below the grace floor a dangling reference is classified and reported
        # separately; it fails the cell but is not by itself blocking.
        short_grace = result["dangling"] if name == "gc_race" else {}
        if name == "gc_race":
            result["dangling"] = {}
        checks = dict(s.checks)
        if not external:
            checks["job completed"] = result["jobs_completed"] == result["jobs"] == 1
            checks["digest equals reference"] = result["digest_mismatches"] == 0
        checks["invariant checker empty"] = result["invariant_violations"] == 0
        checks["no dangling reference"] = not result["dangling"] and not short_grace
        metrics = r.metrics(120 + 60)
        for key in ("artifact_samples", "artifact_excess_bytes", "marker_excluded"):
            del metrics[key]
        return {"state_mib": mib, "steps": steps, "checkpoint_every": every, **s.extra,
                **result, **metrics, "dangling_short_grace": short_grace,
                "checks": checks, "passed": all(checks.values())}


RUNNERS = {"e-a0": run_e_a0, "e-a1": run_e_a1, "e-a2": run_e_a2, "e-a3": run_e_a3,
           "e-a4": run_e_a4}


# --- environment ------------------------------------------------------------

def filesystem_type(path):
    path, best, kind = os.path.realpath(path), "", "unknown"
    with open("/proc/mounts") as f:
        for line in f:
            _, mount, fstype = line.split()[:3]
            inside = path == mount or path.startswith(mount.rstrip("/") + "/")
            if inside and len(mount) >= len(best):
                best, kind = mount, fstype
    return kind


def fdatasync_ms(directory, samples=50):
    fd, path = tempfile.mkstemp(dir=directory)
    try:
        times = []
        for _ in range(samples):
            os.write(fd, b"\0" * 4096)
            start = time.monotonic()
            os.fdatasync(fd)
            times.append((time.monotonic() - start) * 1000)
        return round(statistics.median(times), 3)
    finally:
        os.close(fd)
        os.remove(path)


def environment(a, experiment, p):
    stat = os.statvfs(a.artifact_root)
    bins = {PHASE_A: a.bin}
    if experiment == "e-a0":
        bins[BASELINE] = a.baseline_bin
    env = {
        "command": " ".join(["scripts/bench_phase_a.py"] + bench_matrix._redacted_argv()),
        **bench_matrix.host_environment(a.out),
        "database": bench_matrix.database_identity(a.dsn),
        "postgres": bench_matrix.shell_output("psql", a.dsn, "-X", "-tAc", "SHOW server_version"),
        "durability": bench_matrix.durability_settings(a.dsn),
        "build_type": {k: bench_matrix.build_type(v) for k, v in bins.items()},
        "artifact_filesystem": filesystem_type(a.artifact_root),
        "artifact_fdatasync_ms": fdatasync_ms(a.artifact_root),
        "artifact_free_bytes": stat.f_bavail * stat.f_frsize,
        "blob_reserve_bytes": 1 << 30,
        "order_seed": a.order_seed,
        "smoke": a.smoke,
        "parameters": p,
    }
    if experiment == "e-a0":
        base = os.path.dirname(os.path.abspath(a.baseline_checker))
        env["baseline_git"] = bench_matrix.shell_output("git", "-C", base, "rev-parse",
                                                        "--short", "HEAD")
    return env


def record_environment(out, env, planned):
    """Writes environment.json, refusing to mix incomparable runs."""
    path = os.path.join(out, "environment.json")
    env = json.loads(json.dumps({**env, "planned": planned}))  # as it reads back
    revisions = []
    if os.path.exists(path):
        with open(path) as f:
            old = json.load(f)
        for k in ("order_seed", "smoke", "build_type", "database"):
            if old[k] != env[k]:
                raise SystemExit(f"{k} differs from the recorded runs; use another --out")
        fixed = {k: v for k, v in env["parameters"].items() if k != "reps"}
        if {k: v for k, v in old["parameters"].items() if k != "reps"} != fixed:
            raise SystemExit("parameters differ from the recorded runs; use another --out")
        revisions = old["revisions"]
        env["started_at"] = old["started_at"]
        env["planned"] = list(map(list, dict.fromkeys(
            map(tuple, old["planned"] + env["planned"]))))
    if not revisions or revisions[-1]["command"] != env["command"]:
        revisions.append({"at": datetime.datetime.now(datetime.timezone.utc).isoformat(
            timespec="seconds"), "command": env["command"], "git": env["git"]})
    env["revisions"] = revisions
    with open(path, "w") as f:
        json.dump(env, f, indent=2)


# --- run --------------------------------------------------------------------

def postgres_cpu(container):
    if not container:
        return 0.0
    r = subprocess.run(["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"],
                       capture_output=True, text=True, timeout=30, check=True)
    return (bench_capacity.parse_cpu_stat(r.stdout) or 0) / 1e6


def measured(ctx, cell, arm, rep):
    """One run, with the host CPU that went to other processes during it."""
    cpu = os.times()
    host, pg = bench_matrix.host_busy_seconds(), postgres_cpu(ctx.a.pg_container)
    started = time.monotonic()
    row = RUNNERS[ctx.experiment](ctx, cell, arm, rep)
    wall = time.monotonic() - started
    if ctx.experiment == "e-a0":
        other = bench_capacity.other_cores(row["cpu_cores"])
    else:
        # This process and every child it has reaped: cluster, psql, ctl.
        own = sum(os.times()[:4]) - sum(cpu[:4])
        other = (bench_matrix.host_busy_seconds() - host - own
                 - (postgres_cpu(ctx.a.pg_container) - pg)) / wall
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
    ctx = Context(a, experiment, p, out)
    raw = os.path.join(out, "raw.jsonl")
    order = {key: i for i, key in enumerate(planned)}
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
            result = {"error": bench_matrix.redact(str(e).strip())[:800] or type(e).__name__}
        row = {"experiment": experiment, "cell": cell, "arm": arm, "rep": rep,
               "order_index": order[(cell, arm, rep)], "git": env["git"],
               "host_busy_cores_before": None if idle is None else round(idle, 2), **result,
               "wall_s": round(time.monotonic() - started, 1)}
        row["excluded"] = exclusion(row)
        with open(raw, "a") as f:
            f.write(json.dumps(row) + "\n")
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


def cmd_run(a):
    experiments = list(EXPERIMENTS) if a.experiment == "all" else a.experiment.split(",")
    unknown = [e for e in experiments if e not in EXPERIMENTS]
    if unknown:
        raise SystemExit(f"unknown experiment: {', '.join(unknown)}")
    bench_matrix.require_release(bench_matrix.build_type(a.bin), a.bin, a.allow_debug)
    a.bin = os.path.abspath(a.bin)
    if "e-a0" in experiments:
        if not a.baseline_bin:
            raise SystemExit("e-a0 needs --baseline-bin (see docs/operations.md)")
        a.baseline_bin = os.path.abspath(a.baseline_bin)
        bench_matrix.require_release(bench_matrix.build_type(a.baseline_bin), a.baseline_bin,
                                     a.allow_debug)
        a.baseline_checker = a.baseline_checker or os.path.normpath(os.path.join(
            a.baseline_bin, "..", "..", "scripts", "check-invariants.sql"))
        if not os.path.exists(a.baseline_checker):
            raise SystemExit(f"no invariant checker at {a.baseline_checker}; pass "
                             "--baseline-checker")
    a.artifact_root = os.path.abspath(
        a.artifact_root or os.path.join(os.path.dirname(a.bin), "bench-artifacts"))
    os.makedirs(a.artifact_root, exist_ok=True)
    if filesystem_type(a.artifact_root) == "tmpfs" and not a.smoke:
        raise SystemExit(f"{a.artifact_root} is on tmpfs; pass --artifact-root on a disk")
    ok = True
    for experiment in experiments:
        ok = run_experiment(a, experiment)
        cmd_aggregate(a)
        if not ok:
            break
    return 0 if ok else 1


# --- aggregate --------------------------------------------------------------

table = bench_capacity.table


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def fmt(value, digits=2):
    if value is None:
        return "n/a"
    return f"{value:.{digits}f}" if isinstance(value, float) else str(value)


def spread(values, digits=2):
    """"n | median | min | max" cells."""
    values = [v for v in values if v is not None]
    if not values:
        return [0, "n/a", "n/a", "n/a"]
    return [len(values), *(fmt(v, digits) for v in
                           (statistics.median(values), min(values), max(values)))]


def completed(rows):
    """The last completed row of each run."""
    return list({run_key(r): r for r in rows if "error" not in r}.values())


def included(rows):
    return [r for r in completed(rows) if not r.get("excluded")]


def natural(text):
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", text)]


def cells(rows):
    out = {}
    for r in included(rows):
        out.setdefault((r["cell"], r["arm"]), []).append(r)
    return dict(sorted(out.items(), key=lambda x: (natural(x[0][0]), natural(x[0][1]))))


def pair_ratios(rows, cell, arm, base_arm, metric):
    """metric(arm) / metric(base_arm) over the repetitions where both count."""
    by = {run_key(r): r for r in included(rows)}
    out = []
    for (c, a, rep), r in by.items():
        base = by.get((c, base_arm, rep))
        if c == cell and a == arm and base and base.get(metric) and r.get(metric) is not None:
            out.append(r[metric] / base[metric])
    return out


def kills_of(runs):
    return [k for r in runs for k in r.get("kills", [])]


def results_table(experiment, rows):
    grouped = cells(rows)
    if experiment == "e-a0":
        body = []
        for cell in sorted({c for c, _ in grouped}, key=natural):
            for arm in (BASELINE, PHASE_A):
                body.append([cell, arm, *spread([r["throughput_jobs_per_s"]
                                                 for r in grouped.get((cell, arm), [])], 0)])
            body.append([cell, "ratio", *spread(pair_ratios(rows, cell, PHASE_A, BASELINE,
                                                            "throughput_jobs_per_s"), 3)])
        return ["Echo jobs per second; ratio is Phase A / baseline of the same repetition.", "",
                *table(["Cell", "Build", "n", "Median", "Min", "Max"], body)]
    if experiment == "e-a1":
        body, saves = [], []
        for (cell, arm), runs in grouped.items():
            ratios = pair_ratios(rows, cell, arm, OFF, "run_time_s")
            body.append([cell, arm, runs[0]["checkpoint_every"],
                         *spread([r["run_time_s"] for r in runs]), *spread(ratios, 3)[1:],
                         sum(r["skipped_saves"] for r in runs),
                         fmt(max((r["worker_peak_rss_kib"] or 0) / 1024 for r in runs), 0),
                         fmt(max(r["artifact_bytes_max"] for r in runs) / 2**20, 0),
                         fmt(sum(r["bytes_written"] for r in runs) / 2**20, 0),
                         sum(r["retries"] for r in runs)])
            if arm != OFF:
                times = [s for r in runs for s in r["save_ms"]]
                saves.append([cell, arm, len(times), *(
                    "n/a" if not times else
                    f"{fmt(median(t[i] for t in times))} ({fmt(min(t[i] for t in times))} to "
                    f"{fmt(max(t[i] for t in times))})" for i in range(4))])
        return [*table(["Cell", "Interval", "K", "n", "Run time s median", "Min", "Max",
                        "Overhead median", "Min", "Max", "Skipped saves", "Peak RSS MiB",
                        "Artifact MiB max", "MiB written", "Retries"], body),
                "", "Save time per checkpoint in ms, median (min to max).", "",
                *table(["Cell", "Interval", "Saves", "Serialize", "Hash", "Put", "Commit"],
                       saves)]
    if experiment == "e-a2":
        body = []
        for (cell, arm), runs in grouped.items():
            kills = kills_of(runs)
            for label, key, digits in (("recomputed steps", "recomputed", 0),
                                       ("time to resume s", "resume_s", 3),
                                       ("detection s", "detection_s", 3),
                                       ("load and verify ms", "load_ms", 1)):
                values = [k[key] for k in kills if k[key] is not None]
                body.append([cell, arm, runs[0]["K"], label, *spread(values, digits),
                             fmt(bench.percentile(values, 95), digits)])
            body.append([cell, arm, runs[0]["K"], "goodput",
                         *spread([r["goodput"] for r in runs], 3), "n/a"])
        return table(["Cell", "Arm", "K", "Metric", "n", "Median", "Min", "Max", "p95"], body)
    if experiment == "e-a3":
        body = []
        for (cell, arm), runs in grouped.items():
            body.append([cell, arm, *spread([r["goodput"] for r in runs], 3),
                         f"{sum(r['jobs_completed'] for r in runs)}/"
                         f"{sum(r['jobs'] for r in runs)}",
                         fmt(median(r["useful_steps_per_s"] for r in runs), 1),
                         sum(len(r["kills"]) for r in runs),
                         sum(r["gc_deleted"] for r in runs),
                         sum(r["skipped_saves"] for r in runs),
                         sum(r["reputs"] for r in runs), sum(r["timed_out"] for r in runs)])
        return table(["Cell", "Arm", "n", "Goodput median", "Min", "Max", "Jobs completed",
                      "Useful steps/s", "Kills", "GC deleted", "Skipped saves", "Re-puts",
                      "Timed out"], body)
    body = []
    for (cell, _), runs in grouped.items():
        failed = sorted({name for r in runs for name, ok in r["checks"].items() if not ok})
        body.append([cell, len(runs), sum(r["passed"] for r in runs), "; ".join(failed) or "-",
                     sum(r["skipped_saves"] for r in runs), sum(r["reputs"] for r in runs),
                     sum(r["gc_deleted"] for r in runs),
                     sum(r["dangling_injected"] for r in runs),
                     sum(len(r["dangling_short_grace"]) for r in runs)])
    return table(["Fault", "n", "Passed", "Failed checks", "Skipped saves", "Re-puts",
                  "GC deleted", "Injected dangling", "Dangling under short grace"], body)


PRIMARY = {"e-a0": "throughput_jobs_per_s", "e-a1": "run_time_s", "e-a2": "resume_s",
           "e-a3": "goodput"}


def primary_values(experiment, runs):
    if experiment == "e-a2":
        return [k["resume_s"] for k in kills_of(runs)]
    return [r.get(PRIMARY[experiment]) for r in runs]


def load_experiment(out, experiment):
    directory = os.path.join(out, experiment)
    path = os.path.join(directory, "environment.json")
    if not os.path.exists(path):
        return None
    with open(path) as f:
        env = json.load(f)
    return env, bench_matrix.load_rows(os.path.join(directory, "raw.jsonl"))


def coverage(env, rows):
    done = {run_key(r) for r in completed(rows)}
    errored = {run_key(r) for r in rows if "error" in r} - done
    planned = [tuple(k) for k in env["planned"]]
    return {"planned": len(planned), "completed": len(done),
            "excluded": sum(1 for r in completed(rows) if r.get("excluded")),
            "errored": len(errored),
            "missing": len([k for k in planned if k not in done and k not in errored])}


def run_name(row):
    return f"- {row['cell']} {row['arm']} rep={row['rep']}: "


def render(experiment, env, rows):
    c = coverage(env, rows)
    lines = [f"# Phase A {experiment.upper()}", "",
             "Generated by `scripts/bench_phase_a.py` from `raw.jsonl` (one JSON object per "
             "run). These numbers describe this machine only."]
    if env.get("smoke"):
        lines += ["", "**Smoke configuration: exercises the harness; the numbers mean nothing.**"]
    lines += ["", "## Environment", ""]
    for k in ("command", "git", "baseline_git", "os", "cpu", "memory", "postgres", "database",
              "durability", "build_type", "artifact_filesystem", "artifact_fdatasync_ms",
              "artifact_free_bytes", "blob_reserve_bytes", "order_seed", "parameters"):
        if k in env:
            lines.append(f"- {k}: `{env[k]}`")
    lines += ["", "## Coverage", ""]
    lines += table([k.title() for k in c], [list(c.values())])
    excluded = [run_name(r) + r["excluded"] for r in completed(rows) if r.get("excluded")]
    lines += ["", "## Excluded runs", "", *(excluded or ["None."])]
    errors = [run_name(r) + r["error"].split("\n")[0][:300] for r in rows if "error" in r]
    lines += ["", "## Errored runs", "",
              "Every errored attempt, including ones a later run replaced.", "",
              *(errors or ["None."])]
    lines += ["", "## Results", ""]
    lines += results_table(experiment, rows) if included(rows) else ["No completed runs."]
    flagged = [r for r in included(rows) if r.get("host_flag")]
    lines += ["", "## Sensitivity: host-busy flag", "",
              f"{len(flagged)} of {len(included(rows))} included runs had more than "
              f"{bench_matrix.QUIET_HOST_MAX_CORES:g} core of CPU going to other processes."]
    if flagged and experiment in PRIMARY:
        body = []
        for (cell, arm), runs in cells(rows).items():
            quiet = [r for r in runs if not r.get("host_flag")]
            if len(quiet) != len(runs):
                body.append([cell, arm, len(runs),
                             fmt(median(primary_values(experiment, runs)), 3), len(quiet),
                             fmt(median(primary_values(experiment, quiet)), 3)])
        lines += ["", f"Median {PRIMARY[experiment]} with and without them.", ""]
        lines += table(["Cell", "Arm", "n", "Median", "n unflagged", "Median unflagged"], body)
    return "\n".join(lines)


def verdict(ok):
    return "no data" if ok is None else ("met" if ok else "not met")


def criteria(data):
    """[(id, verdict, evidence)] for AC-A1..AC-A11 over {experiment: (env, rows)}."""
    rows = {e: (included(data[e][1]) if e in data else []) for e in EXPERIMENTS}
    every = {e: (completed(data[e][1]) if e in data else []) for e in EXPERIMENTS}
    out = []

    release = [set(env["build_type"].values()) == {"Release"} and "artifact_fdatasync_ms" in env
               and env.get("artifact_filesystem") != "tmpfs" and not env.get("smoke")
               for env, _ in data.values()]
    out.append(("AC-A1", verdict(all(release) if release else None),
                "build type, filesystem, fdatasync and settings in each environment.json"))

    ratios = {c: median(pair_ratios(rows["e-a0"], c, PHASE_A, BASELINE, "throughput_jobs_per_s"))
              for c in sorted({r["cell"] for r in rows["e-a0"]}, key=natural)}
    out.append(("AC-A2", verdict(all(v is not None and v >= 0.95 for v in ratios.values())
                                 if ratios else None),
                ", ".join(f"{c}: {fmt(v, 3)}" for c, v in ratios.items())))

    overhead = median(pair_ratios(rows["e-a1"], "mib=64", "5s", OFF, "run_time_s"))
    out.append(("AC-A3", verdict(None if overhead is None else overhead <= 1.10),
                f"median overhead at 64 MiB, 5 s: {fmt(overhead, 3)}"))

    kills = [(r["K"], k) for r in rows["e-a2"] if r["arm"] == ON for k in r["kills"]
             if k["valid_newest"] and k["recomputed"] is not None]
    over = [k for limit, k in kills if k["recomputed"] > limit]
    out.append(("AC-A4", verdict(not over if kills else None),
                f"{len(over)} of {len(kills)} kills recomputed more than K"))

    loads = [k["load_ms"] for r in rows["e-a2"] if r["arm"] == ON and r["cell"] == "mib=64"
             for k in r["kills"] if k["load_ms"] is not None]
    p95 = bench.percentile(loads, 95)
    out.append(("AC-A5", verdict(None if p95 is None else p95 <= 1000),
                f"p95 load and verify at 64 MiB: {fmt(p95, 1)} ms"))

    main_period = {arm: median(r["goodput"] for r in rows["e-a3"]
                               if r["cell"] == "period=10s" and r["arm"] == arm)
                   for arm in (OFF, ON)}
    on, off = main_period[ON], main_period[OFF]
    out.append(("AC-A6", verdict(None if on is None or off is None
                                 else on >= 0.8 and on >= 1.5 * off),
                f"median goodput on {fmt(on, 3)}, off {fmt(off, 3)}"))

    checked = [r for e in EXPERIMENTS[1:] for r in every[e]]
    wrong = sum(bool(r.get("digest_mismatches") or r.get("invariant_violations")
                     or r.get("duplicate_effects")) or r.get("passed") is False
                for r in checked)
    out.append(("AC-A7", verdict(not wrong if checked else None),
                f"{wrong} failed results in {len(checked)} completed runs"))

    checked = [r for e in ("e-a2", "e-a3", "e-a4") for r in every[e]]
    bad = sum(bool(r.get("dangling")) or bool(r.get("unusable_checkpoints")
                                              and r.get("experiment") != "e-a4")
              for r in checked)
    short = sum(len(r.get("dangling_short_grace", {})) for r in checked)
    out.append(("AC-A8", verdict(not bad if checked else None),
                f"{bad} runs with dangling or unusable references; {short} dangling under a "
                "sub-floor grace (reported separately)"))

    bounded = rows["e-a1"] + rows["e-a3"]
    over_rows = sum(r["max_checkpoint_rows"] > 2 for r in bounded)
    over_rss = sum((r["worker_peak_rss_kib"] or 0) > (2 * r["state_mib"] + 100) * 1024
                   for r in bounded)
    excess = [(r["artifact_excess_bytes"] or 0, legacy_marker_bytes(r)) for r in bounded]
    over_bytes = sum(e - m > 0 for e, m in excess)
    marker_only = sum(e > 0 and e - m <= 0 for e, m in excess)
    idle_gc = sum(r["arm"] != OFF and not r["gc_deleted"] for r in rows["e-a3"])
    result = verdict(not (over_rows or over_rss or over_bytes) if bounded else None)
    if result == "met" and (idle_gc or not rows["e-a3"]):
        result = "inconclusive"
    out.append(("AC-A9", result,
                f"runs over: rows {over_rows}, RSS {over_rss}, artifact bytes {over_bytes} "
                f"({marker_only} runs over only by the store marker, which rows before the "
                "fix counted; see the methodology's deviations); "
                f"E-A3 on runs without a GC deletion: {idle_gc}"))

    totals = [coverage(env, r) for env, r in data.values()]
    gaps = sum(t["errored"] + t["missing"] for t in totals)
    out.append(("AC-A10", verdict(None if not totals else len(data) == len(EXPERIMENTS)
                                  and not gaps),
                f"{len(data)} of {len(EXPERIMENTS)} experiments; {gaps} runs errored or missing"))
    out.append(("AC-A11", "see evidence", "one command per experiment in docs/operations.md"))
    return out


def cmd_aggregate(a):
    data = {e: d for e in EXPERIMENTS if (d := load_experiment(a.out, e))}
    if not data:
        raise SystemExit(f"no experiment results under {a.out}")
    for experiment, (env, rows) in data.items():
        with open(os.path.join(a.out, experiment, "summary.md"), "w") as f:
            f.write(render(experiment, env, rows) + "\n")
    lines = ["# Phase A benchmark summary", "",
             "Generated by `scripts/bench_phase_a.py`. Criteria and thresholds: "
             "[methodology](methodology.md).", ""]
    if any(env.get("smoke") for env, _ in data.values()):
        lines += ["**Contains smoke runs: the verdicts mean nothing.**", ""]
    lines += table(["Criterion", "Result", "Evidence"],
                   [[i, v, e or "-"] for i, v, e in criteria(data)])
    lines += ["", "## Experiments", ""]
    lines += table(["Experiment", "Planned", "Completed", "Excluded", "Errored", "Missing"],
                   [[f"[{e.upper()}]({e}/summary.md)", *coverage(env, rows).values()]
                    for e, (env, rows) in data.items()])
    with open(os.path.join(a.out, "summary.md"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print(f"wrote {os.path.join(a.out, 'summary.md')}")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--experiment", required=True,
                   help=f"{', '.join(EXPERIMENTS)}, a comma-separated list, or all")
    r.add_argument("--bin", required=True, help="directory with the Phase A binaries")
    r.add_argument("--dsn", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--baseline-bin", help="pre-Phase-A binaries (E-A0)")
    r.add_argument("--baseline-checker", help="the baseline's check-invariants.sql (default: "
                                              "../../scripts/ from --baseline-bin)")
    r.add_argument("--artifact-root", help="directory for the per-run artifact directories "
                                           "(default: bench-artifacts in the build tree)")
    r.add_argument("--pg-container", help="PostgreSQL container, to leave its CPU out of the "
                                          "host-busy flag")
    r.add_argument("--reps", type=int, help="override the repetitions")
    r.add_argument("--order-seed", type=int, default=1)
    r.add_argument("--smoke", action="store_true", help="tiny runs that only exercise the code")
    r.add_argument("--quiet-host-cores", type=float, default=bench_matrix.QUIET_HOST_MAX_CORES,
                   help="start a run only while other processes keep at most this many "
                        "cores busy (smoke tests set it high)")
    r.add_argument("--allow-debug", action="store_true",
                   help="measure a non-Release build (numbers are not meaningful)")
    ag = sub.add_parser("aggregate")
    ag.add_argument("--out", required=True)
    a = p.parse_args()
    return cmd_run(a) if a.command == "run" else cmd_aggregate(a)


if __name__ == "__main__":
    sys.exit(main())
