#!/usr/bin/env python3
"""Saturated dispatch capacity: a large PENDING backlog, W workers with zero
simulated work, and a fixed time window, without chaos.

Each --config names a binary directory and a store (a PostgreSQL DSN, or
"memory"). Every (config, task, workers, pool, rep) is one run on a fresh
coordinator and schema. Tasks: echo, payment (idempotent ledger effect), and
payment-naive (fresh operation id per attempt); the two payment tasks run back
to back in random order so they can be compared as pairs.

  run        execute the planned runs not yet recorded in OUT/raw.jsonl
             (resumable; failed runs are retried)
  aggregate  write OUT/summary.md from OUT/raw.jsonl

--diagnose also records wait events, top statements, and WAL sync time. It
perturbs what it measures, so diagnostic and plain runs need separate --out.

Example:
  scripts/bench_capacity.py run --out /tmp/cap \\
      --config "rel=build-release/bin,$(scripts/bench-db.sh dsn)" \\
      --pg-container rel=epochflow-bench-postgres-1 \\
      --tasks echo,payment,payment-naive --workers 1,2,4 --pool 1,4,16 --reps 3
  scripts/bench_capacity.py aggregate --out /tmp/cap

Standard library only; see docs/testing.md.
"""

import argparse
import concurrent.futures
import datetime
import json
import os
import random
import re
import signal
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bench  # noqa: E402
import bench_matrix  # noqa: E402
from epochflow_cluster import Cluster, build_dsn  # noqa: E402

PAYLOADS = {
    "echo": "echo",
    "payment": "task=payment;account=acct;amount_cents=100",
    "payment-naive": "task=payment;account=acct;amount_cents=100;idempotency=off",
}
PAIR = ("payment", "payment-naive")
# The coordinator's defaults, passed explicitly so they are on record.
LEASE_MS, RECLAIM_MS = 10000, 1000
MAX_ATTEMPTS = 3
STOP_TIMEOUT_S = 15
SUBMITTERS = 8  # concurrent epochflowctl processes filling the memory store
# Parameters that must match for rows in one directory to be comparable.
FIXED = ("warmup_s", "measure_s", "backlog", "order_seed", "diagnose")

LOG_LINE = re.compile(
    r"^(?P<ts>\S+Z) worker=(?P<worker>\S+) "
    r"(?P<event>acquired|reported (?P<kind>success|failure|unknown)|lease lost) "
    r"job=(?P<job>\d+) generation=(?P<generation>\d+)(?:.*? status=(?P<status>\w+))?")


# --- parsing ----------------------------------------------------------------

def parse_ts(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def parse_log_line(line):
    """An acquire, report, or lease-lost event of a worker log, else None."""
    m = LOG_LINE.match(line)
    if not m:
        return None
    event = {"acquired": "acquired", "lease lost": "lease_lost"}.get(m["event"], "reported")
    return {"ts": parse_ts(m["ts"]), "worker": m["worker"], "event": event, "kind": m["kind"],
            "job": int(m["job"]), "generation": int(m["generation"]), "status": m["status"]}


def parse_worker_log(text):
    return [e for e in map(parse_log_line, text.splitlines()) if e]


def percentiles(values):
    return {f"p{p}": bench.percentile(values, p) for p in (50, 95, 99)}


def log_stats(events, start, end):
    """Completions and latency of reports accepted in [start, end); rejected,
    failed, and lost assignments over the whole run."""
    acquired = {(e["job"], e["generation"]): e["ts"] for e in events if e["event"] == "acquired"}
    done = {(e["job"], e["generation"]): e["ts"] for e in events
            if e["event"] == "reported" and e["kind"] == "success"
            and e["status"] == "ACCEPTED" and start <= e["ts"] < end}
    reports = [e for e in events if e["event"] == "reported"]
    return {
        "completed_in_window": len(done),
        "acquired_to_reported_ms": percentiles(
            [round((t - acquired[k]) * 1000, 3) for k, t in done.items() if k in acquired]),
        "rejected_reports": sum(1 for e in reports if e["status"] != "ACCEPTED"),
        "lease_lost": sum(1 for e in events if e["event"] == "lease_lost"),
        "failures": sum(1 for e in reports if e["kind"] != "success"),
    }


def parse_proc_stat(text, ticks):
    """CPU seconds of a /proc/<pid>/stat line: the process (utime, stime; fields
    14 and 15) and the children it has reaped (cutime, cstime; 16 and 17), which
    is where a worker's task processes are. A task still running is not counted
    until it is reaped. The command name may contain spaces and ')', so split
    after the last."""
    fields = text.rsplit(")", 1)[1].split()  # fields[0] is field 3
    return sum(map(int, fields[11:15])) / ticks


def parse_cpu_stat(text):
    """usage_usec of a cgroup v2 cpu.stat file, or None."""
    for line in text.splitlines():
        key, _, value = line.partition(" ")
        if key == "usage_usec":
            return int(value)
    return None


# --- plan -------------------------------------------------------------------

def parse_config(text):
    """NAME=BIN_DIR,DSN|memory -> (name, bin_dir, dsn or None). The DSN is
    everything after the first comma."""
    name, _, rest = text.partition("=")
    bin_dir, comma, dsn = rest.partition(",")
    if not (re.fullmatch(r"[\w.-]+", name) and bin_dir and comma and dsn):
        raise argparse.ArgumentTypeError(f"expected NAME=BIN_DIR,DSN|memory, got '{text}'")
    return name, bin_dir, None if dsn == "memory" else dsn


def plan(configs, tasks, workers, pools, reps, order_seed):
    """Every (config, task, workers, pool, rep) in a seeded random order with
    the two payment tasks adjacent. `configs` holds (name, is_memory); a memory
    store has no pool, so it runs once per point with pool None."""
    rng = random.Random(order_seed)
    paired_tasks = [t for t in PAIR if t in tasks]
    groups = [[t] for t in tasks if t not in PAIR] + ([paired_tasks] if paired_tasks else [])
    units = [(c, g, w, p, r) for c, memory in configs
             for w in workers for p in ([None] if memory else sorted(set(pools)))
             for r in range(1, reps + 1) for g in groups]
    rng.shuffle(units)
    return [(c, task, w, p, r) for c, g, w, p, r in units for task in rng.sample(g, len(g))]


def run_key(row):
    return (row["config"], row["task"], row["workers"], row["pool"], row["rep"])


def pending(planned, done):
    """Planned runs without a successful row; failed runs are tried again."""
    succeeded = {run_key(r) for r in done if "error" not in r}
    return [p for p in planned if p not in succeeded]


# --- one run ----------------------------------------------------------------

def psql(dsn, sql, timeout=120, stdin=False):
    """Output lines. With stdin, each statement commits on its own."""
    args = ["psql", dsn, "-X", "-q", "-tA", "-F", "|", "-v", "ON_ERROR_STOP=1"]
    args += ["-f", "-"] if stdin else ["-c", sql]
    r = subprocess.run(args, input=sql if stdin else None, capture_output=True, text=True,
                       timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"psql failed: {r.stderr.strip()}")
    return [line for line in r.stdout.splitlines() if line]


def psql_json(dsn, sql, **kwargs):
    """The single jsonb value `sql` selects (jsonb prints on one line)."""
    return json.loads("".join(psql(dsn, sql, **kwargs)) or "null")


PG_COUNTERS = """
SELECT to_jsonb(t) FROM (
  SELECT d.xact_commit, w.wal_records, w.wal_bytes, w.wal_write, w.wal_sync,
         w.wal_sync_time AS wal_sync_time_ms
  FROM pg_stat_wal w, pg_stat_database d WHERE d.datname = current_database()) t
"""

# COMMIT after each sample so the sampler never holds a snapshot open for the
# window, which would stop PostgreSQL pruning the queue's dead rows.
SAMPLER = """
CREATE TEMP TABLE waits (state text, wait text);
DO $$
DECLARE stop_at timestamptz := clock_timestamp() + interval '{seconds} seconds';
BEGIN
  WHILE clock_timestamp() < stop_at LOOP
    PERFORM pg_stat_clear_snapshot();
    INSERT INTO waits
      SELECT coalesce(state, 'unknown'), coalesce(wait_event_type || ':' || wait_event, 'CPU')
      FROM pg_stat_activity
      WHERE datname = current_database() AND backend_type = 'client backend'
        AND pid <> pg_backend_pid();
    COMMIT;
    PERFORM pg_sleep(0.1);
  END LOOP;
END $$;
SELECT coalesce(jsonb_agg(t ORDER BY t.samples DESC), '[]') FROM (
  SELECT state, wait, count(*) AS samples FROM waits GROUP BY state, wait) t;
"""

TOP_STATEMENTS = """
SELECT coalesce(jsonb_agg(t ORDER BY t.total_exec_time DESC), '[]') FROM (
  SELECT left(query, 120) AS query, calls, total_exec_time, mean_exec_time
  FROM public.pg_stat_statements
  WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  ORDER BY total_exec_time DESC LIMIT 10) t
"""


def process_cpu(proc):
    with open(f"/proc/{proc.pid}/stat") as f:
        return parse_proc_stat(f.read(), os.sysconf("SC_CLK_TCK"))


def snapshot(cluster, dsn, container):
    """Cumulative counters. Always read in this order, so each counter's
    start-to-end interval stays close to the window length."""
    s = {"host": bench_matrix.host_busy_seconds(),
         "coordinator": process_cpu(cluster.coordinator),
         "workers": sum(process_cpu(p) for p in cluster.processes.values()),
         "pg": psql_json(dsn, PG_COUNTERS) if dsn else None, "postgres": None}
    if container:
        r = subprocess.run(["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"],
                           capture_output=True, text=True, timeout=30, check=True)
        usec = parse_cpu_stat(r.stdout)
        s["postgres"] = None if usec is None else usec / 1e6
    return s


def fill_backlog(cluster, base_dsn, payload, count):
    """Queues `count` PENDING jobs and returns the largest job id."""
    if base_dsn:
        cluster.psql(f"INSERT INTO jobs (max_attempts, payload) "
                     f"SELECT {MAX_ATTEMPTS}, convert_to('{payload}', 'UTF8') "
                     f"FROM generate_series(1, {count})")
        cluster.psql("ANALYZE jobs")
        # Every run starts with the same (empty) set of dirty pages.
        psql(base_dsn, "CHECKPOINT")
        return int(cluster.psql("SELECT max(job_id) FROM jobs")[0])

    def submit(n):
        r = subprocess.run(
            [f"{cluster.bin}/epochflowctl", f"--coordinator={cluster.address}", "submit",
             f"--payload={payload}", f"--count={n}", f"--max-attempts={MAX_ATTEMPTS}"],
            capture_output=True, text=True, timeout=600, check=True)
        return max(map(int, r.stdout.split()))

    shares = [count // SUBMITTERS + (i < count % SUBMITTERS) for i in range(SUBMITTERS)]
    with concurrent.futures.ThreadPoolExecutor(SUBMITTERS) as pool:
        return max(pool.map(submit, [n for n in shares if n]))


def stop_workers(cluster):
    """SIGTERM every worker (each finishes its current job); returns how many
    had to be killed."""
    procs = list(cluster.processes.values())
    exited = sum(1 for p in procs if p.poll() is not None)
    if exited:
        raise RuntimeError(f"{exited} workers exited during the run")
    for p in procs:
        p.send_signal(signal.SIGTERM)
    killed = 0
    for p in procs:
        try:
            p.wait(STOP_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
            killed += 1
    return killed


def database_checks(cluster):
    # fill_backlog analyzed the tables while job_attempts was empty; with those
    # statistics the checker picks nested loops and takes minutes, not seconds.
    cluster.psql("ANALYZE")

    def scalar(sql):
        return int(cluster.psql(sql)[0])
    return {
        "retries": scalar("SELECT coalesce(sum(attempts) - count(*), 0) FROM jobs "
                          "WHERE attempts > 0"),
        "lease_expirations": scalar("SELECT count(*) FROM job_attempts "
                                    "WHERE outcome = 'LEASE_EXPIRED'"),
        "duplicate_ledger_entries": scalar("SELECT count(*) - count(DISTINCT job_id) "
                                           "FROM ledger_entries"),
        "invariant_violations": len(cluster.violations()),
    }


def other_cores(cpu):
    """Host CPU in the window not used by the coordinator, the workers, or
    PostgreSQL: other processes, plus the harness itself."""
    if cpu.get("host") is None:
        return None
    return cpu["host"] - sum(cpu.get(k) or 0 for k in ("coordinator", "workers", "postgres"))


def thread_churn(start_tids, seen_tids, seconds):
    """Summary of coordinator threads polled over `seconds`: how many existed at
    the start, and a lower bound on how many were created per second (a thread
    that starts and exits between two polls is never seen)."""
    return {"alive_at_start": len(start_tids), "distinct_seen": len(seen_tids),
            "created_per_s_min": round(len(seen_tids - start_tids) / seconds, 1)}


def sample_threads(pid, seconds, interval_s=0.002):
    """Polls /proc/<pid>/task for `seconds`; see thread_churn. Diagnostic only:
    the polling costs CPU on the measured host."""
    def tids():
        try:
            return set(os.listdir(f"/proc/{pid}/task"))
        except OSError:
            return set()
    start = tids()
    seen = set(start)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        seen |= tids()
        time.sleep(interval_s)
    return thread_churn(start, seen, seconds)


def measure(cluster, a, base_dsn, container, task, workers):
    cluster.start_coordinator()
    last_job = fill_backlog(cluster, base_dsn, PAYLOADS[task], a.backlog)
    diagnose = a.diagnose and base_dsn
    try:
        if diagnose:
            psql(base_dsn, "SELECT public.pg_stat_statements_reset()")
            psql(base_dsn, "ALTER SYSTEM SET track_wal_io_timing = on")
            psql(base_dsn, "SELECT pg_reload_conf()")
        t0 = time.time()
        for i in range(1, workers + 1):
            cluster.start_worker(f"w{i}")
        start, end = t0 + a.warmup_s, t0 + a.warmup_s + a.measure_s
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            time.sleep(max(0, start - time.time()))
            sampler = pool.submit(psql_json, base_dsn, SAMPLER.format(seconds=a.measure_s),
                                  timeout=a.measure_s + 60, stdin=True) if diagnose else None
            churn = pool.submit(sample_threads, cluster.coordinator.pid,
                                a.measure_s) if a.diagnose else None
            before = snapshot(cluster, base_dsn, container)
            time.sleep(max(0, end - time.time()))
            after = snapshot(cluster, base_dsn, container)
            # Jobs are claimed oldest first, so the newest still being PENDING
            # means the workers never ran out.
            exhausted = cluster.job(last_job)["state"] != "PENDING"
            waits = sampler.result() if sampler else None
            threads = churn.result() if churn else None
        statements = psql_json(base_dsn, TOP_STATEMENTS) if diagnose else None
        killed = stop_workers(cluster)
    finally:
        if diagnose:
            psql(base_dsn, "ALTER SYSTEM RESET track_wal_io_timing")
            psql(base_dsn, "SELECT pg_reload_conf()")

    events = [e for i in range(1, workers + 1) for e in parse_worker_log(cluster.log(f"w{i}"))]
    stats = log_stats(events, start, end)

    def cores(key):
        if before[key] is None or after[key] is None:
            return None
        return (after[key] - before[key]) / a.measure_s

    pg = None
    if base_dsn:
        pg = {k: after["pg"][k] - before["pg"][k] for k in before["pg"]}
        if not diagnose:
            pg["wal_sync_time_ms"] = None  # not timed unless track_wal_io_timing is on
        pg["commits_per_wal_sync"] = pg["xact_commit"] / pg["wal_sync"] if pg["wal_sync"] else None
    checks = database_checks(cluster) if base_dsn else dict.fromkeys(
        ("retries", "lease_expirations", "duplicate_ledger_entries", "invariant_violations"))
    row = {
        "backlog": a.backlog, "warmup_s": a.warmup_s, "measure_s": a.measure_s,
        "throughput_jobs_per_s": stats["completed_in_window"] / a.measure_s,
        **stats,
        "cpu_cores": {k: cores(k) for k in ("coordinator", "workers", "postgres", "host")},
        "pg": pg, "backlog_exhausted": exhausted, **checks, "workers_killed": killed,
    }
    row["cpu_cores"]["other"] = other_cores(row["cpu_cores"])
    if diagnose:
        row.update(wait_events=waits, top_statements=statements)
    if a.diagnose:
        row["coordinator_threads"] = threads
    return row


def run_one(a, config, task, workers, pool):
    """One run as a row dict; a failure becomes a row with "error"."""
    name, bin_dir, dsn = config
    options = a.pg_options.get(name)
    if a.diagnose and dsn:
        # The bench server sets track=none on its command line, which ALTER
        # SYSTEM cannot override; a connection option can, for this run only.
        options = " ".join(filter(None, [options, "-cpg_stat_statements.track=top"]))
    cluster = None
    try:
        cluster = Cluster(bin_dir, dsn, prefix="cap", lease_ms=LEASE_MS, reclaim_ms=RECLAIM_MS,
                          pool_size=pool if dsn else None, pg_options=options)
        result = measure(cluster, a, dsn, a.pg_container.get(name), task, workers)
    except Exception as e:  # recorded and retried on the next resume
        result = {"error": bench_matrix.redact(str(e).strip())[:500] or type(e).__name__}
    if cluster:
        try:
            cluster.close()
        except Exception as e:  # the measurement stands; a schema may be left behind
            result["cleanup_error"] = bench_matrix.redact(str(e).strip())[:500] or type(e).__name__
    return result


# --- run --------------------------------------------------------------------

def redact_argv(argv):
    """argv with every --config DSN replaced by $DSN."""
    def redact(value):
        head, comma, dsn = value.partition(",")
        return head + comma + (dsn if dsn == "memory" else "$DSN")

    out, expect = [], False
    for x in argv:
        if expect:
            out.append(redact(x))
        elif x.startswith("--config="):
            out.append("--config=" + redact(x[len("--config="):]))
        else:
            out.append(x)
        expect = x == "--config"
    return out


def describe_config(a, config):
    name, bin_dir, dsn = config
    info = {"bin": bin_dir, "build_type": bench_matrix.build_type(bin_dir),
            "store": "postgres" if dsn else "memory", "server_version": None, "settings": None,
            "pg_options": a.pg_options.get(name)}
    if dsn:
        merged = build_dsn(dsn, None, info["pg_options"])
        info["server_version"] = psql(dsn, "SHOW server_version")[0]
        info["settings"] = bench_matrix.durability_settings(merged)
    return info


def environment(a, configs):
    return {
        "command": " ".join(["scripts/bench_capacity.py"] + redact_argv(sys.argv[1:])),
        **bench_matrix.host_environment(a.out),
        "configs": {c[0]: describe_config(a, c) for c in configs},
        "parameters": {k: getattr(a, k) for k in FIXED + ("tasks", "workers", "pool", "reps")},
    }


def record_environment(a, configs, planned):
    """Writes environment.json, refusing to mix incomparable runs."""
    path = os.path.join(a.out, "environment.json")
    env = environment(a, configs)
    old = None
    if os.path.exists(path):
        with open(path) as f:
            old = json.load(f)
        for k in FIXED:
            if old["parameters"][k] != env["parameters"][k]:
                raise SystemExit(f"{k} differs from the recorded runs; use another --out")
        for name, info in env["configs"].items():
            if old["configs"].get(name, info) != info:
                raise SystemExit(f"config '{name}' differs from the recorded runs; "
                                 "use another --out")
    revisions = old["revisions"] if old else []
    if not revisions or revisions[-1]["command"] != env["command"]:
        revisions.append({"at": env["started_at"], "command": env["command"], "git": env["git"]})
    if old:
        env["started_at"] = old["started_at"]
        env["configs"] = {**old["configs"], **env["configs"]}
    keys = dict.fromkeys(map(tuple, (old or {}).get("planned", [])))
    keys.update(dict.fromkeys(planned))
    env.update(revisions=revisions, planned=list(keys))
    with open(path, "w") as f:
        json.dump(env, f, indent=2)


def cmd_run(a):
    configs = a.config
    names = [c[0] for c in configs]
    if len(set(names)) != len(names):
        raise SystemExit("--config names must be unique")
    for name, bin_dir, _ in configs:
        bench_matrix.require_release(bench_matrix.build_type(bin_dir), name, a.allow_debug)
    unknown = [t for t in a.tasks if t not in PAYLOADS]
    if unknown:
        raise SystemExit(f"unknown tasks: {', '.join(unknown)}")
    a.pg_container = dict(x.split("=", 1) for x in a.pg_container)
    a.pg_options = dict(x.split("=", 1) for x in a.pg_options)
    for name in list(a.pg_container) + list(a.pg_options):
        if name not in names:
            raise SystemExit(f"no --config named '{name}'")
    if a.diagnose:
        for dsn in {c[2] for c in configs if c[2]}:
            psql(dsn, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements SCHEMA public")

    os.makedirs(a.out, exist_ok=True)
    raw = os.path.join(a.out, "raw.jsonl")
    planned = plan([(n, d is None) for n, _, d in configs], a.tasks, a.workers, a.pool,
                   a.reps, a.order_seed)
    record_environment(a, configs, planned)
    by_name = {c[0]: c for c in configs}
    order = {key: i for i, key in enumerate(planned)}
    todo = pending(planned, bench_matrix.load_rows(raw))
    print(f"{len(todo)} runs to go", flush=True)
    for i, key in enumerate(todo, 1):
        name, task, workers, pool, rep = key
        bench_matrix.wait_for_memory()
        idle_load = bench_matrix.wait_for_quiet_host(a.quiet_host_cores)
        started = time.monotonic()
        result = run_one(a, by_name[name], task, workers, pool)
        row = {"config": name, "build_type": bench_matrix.build_type(by_name[name][1]),
               "store": "postgres" if by_name[name][2] else "memory", "task": task,
               "workers": workers, "pool": pool, "rep": rep, "order_index": order[key],
               "host_busy_cores_before": round(idle_load, 2),
               **result, "wall_s": round(time.monotonic() - started, 1)}
        with open(raw, "a") as f:
            f.write(json.dumps(row) + "\n")
        brief = row.get("error") or (f"throughput={row['throughput_jobs_per_s']:.0f} "
                                     f"exhausted={row['backlog_exhausted']} "
                                     f"violations={row['invariant_violations']}")
        print(f"[{i}/{len(todo)}] {name} {task} workers={workers} pool={pool} rep={rep} "
              f"{row['wall_s']}s {brief}", flush=True)
    return 0


# --- aggregate --------------------------------------------------------------

def incorrect(row):
    """A correctness failure; duplicates are what payment-naive is there to show."""
    return bool(row.get("invariant_violations")) or (
        row["task"] != "payment-naive" and bool(row.get("duplicate_ledger_entries")))


def overloaded(row):
    """Without chaos, any of these means a lease was outlived."""
    return any(row.get(k) for k in ("retries", "lease_expirations", "rejected_reports",
                                    "lease_lost"))


def contaminated(row):
    """More than the quiet-host budget of CPU in the window went to neither the
    coordinator, the workers, nor PostgreSQL. A flag, not an exclusion
    (methodology amendment 2): that remainder also holds the benchmark's own
    network and proxy overhead, which grows with throughput, and the
    diagnostic samplers."""
    other = other_cores(row.get("cpu_cores") or {})
    return other is not None and other > bench_matrix.QUIET_HOST_MAX_CORES


def exclusion(row):
    checks = (("backlog exhausted", row["backlog_exhausted"]),
              ("correctness failure", incorrect(row)), ("overloaded", overloaded(row)))
    return ", ".join(reason for reason, failed in checks if failed)


def successful(rows):
    """The last successful row of each run."""
    return list({run_key(r): r for r in rows if "error" not in r}.values())


def included(rows):
    """Successful runs that may enter throughput statistics."""
    return [r for r in successful(rows) if not exclusion(r)]


def cell_key(row):
    return (row["config"], row["task"], row["workers"], row["pool"])


def group(rows):
    cells = {}
    for r in rows:
        cells.setdefault(cell_key(r), []).append(r)
    return cells


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def summarize(rows):
    """{(config, task, workers, pool): statistics over its included runs}."""
    out = {}
    for key, runs in group(included(rows)).items():
        tput = [r["throughput_jobs_per_s"] for r in runs]
        out[key] = {
            "n": len(runs), "median": median(tput), "min": min(tput), "max": max(tput),
            "p50": median(r["acquired_to_reported_ms"]["p50"] for r in runs),
            "p95": median(r["acquired_to_reported_ms"]["p95"] for r in runs),
            "p99": median(r["acquired_to_reported_ms"]["p99"] for r in runs),
            **{c: median(r["cpu_cores"][c] for r in runs)
               for c in ("coordinator", "workers", "postgres")},
            "commits_per_wal_sync": median((r["pg"] or {}).get("commits_per_wal_sync")
                                           for r in runs),
        }
    return out


def sensitivity(rows):
    """Per cell with host-busy flagged runs: the median throughput with and
    without them, and the relative change."""
    out = {}
    for key, runs in group(included(rows)).items():
        quiet = [r["throughput_jobs_per_s"] for r in runs if not contaminated(r)]
        if len(quiet) == len(runs):
            continue
        m = median([r["throughput_jobs_per_s"] for r in runs])
        mq = median(quiet)
        out[key] = {"n": len(runs), "median": m, "n_quiet": len(quiet), "median_quiet": mq,
                    "change": None if mq is None or not m else (mq - m) / m}
    return out


def paired(rows):
    """Per (config, workers, pool): payment / payment-naive throughput ratio
    over reps where both runs are included."""
    ok = {run_key(r): r for r in included(rows)}
    cells = {}
    for (config, task, w, p, rep), e in ok.items():
        n = ok.get((config, "payment-naive", w, p, rep))
        if task != "payment" or n is None or not n["throughput_jobs_per_s"]:
            continue
        c = cells.setdefault((config, w, p),
                             {"ratios": [], "duplicates": 0, "naive_duplicates": 0})
        c["ratios"].append(e["throughput_jobs_per_s"] / n["throughput_jobs_per_s"])
        c["duplicates"] += e["duplicate_ledger_entries"] or 0
        c["naive_duplicates"] += n["duplicate_ledger_entries"] or 0
    for c in cells.values():
        ratios = c.pop("ratios")
        c.update(pairs=len(ratios), median=median(ratios), min=min(ratios), max=max(ratios))
    return cells


def fmt(value, digits=2):
    return "n/a" if value is None else f"{value:.{digits}f}"


def order_of(key):
    """Sort key for cells; a memory store's pool is None."""
    return tuple((x is not None, x if x is not None else 0) for x in key)


def pool_text(pool):
    return "n/a" if pool is None else str(pool)


def table(header, rows):
    return ["| " + " | ".join(header) + " |", "| " + " | ".join("---" for _ in header) + " |",
            *("| " + " | ".join(map(str, r)) + " |" for r in rows)]


def diagnose_section(rows):
    lines = []
    cells = group([r for r in successful(rows) if r.get("wait_events") is not None])
    for key in sorted(cells, key=order_of):
        waits, statements = {}, {}
        for r in cells[key]:
            for w in r["wait_events"]:
                k = (w["state"], w["wait"])
                waits[k] = waits.get(k, 0) + w["samples"]
            for s in r["top_statements"]:
                total = statements.setdefault(" ".join(s["query"].split()), [0, 0.0])
                total[0] += s["calls"]
                total[1] += s["total_exec_time"]
        samples = sum(waits.values())
        config, task, w, p = key
        lines += ["", f"### {config} {task} workers={w} pool={pool_text(p)}", ""]
        lines += table(["State", "Wait", "Share of samples"],
                       [[state, wait, f"{100 * n / samples:.1f}%"] for (state, wait), n in
                        sorted(waits.items(), key=lambda x: -x[1])[:6]])
        lines += [""]
        lines += table(["Statement", "Calls", "Total ms", "Mean ms"],
                       [[q.replace("|", "\\|"), calls, fmt(ms), fmt(ms / calls, 3)]
                        for q, (calls, ms) in
                        sorted(statements.items(), key=lambda x: -x[1][1])[:5]])
    churn = [r for r in successful(rows) if r.get("coordinator_threads")]
    if churn:
        lines += ["", "### Coordinator thread churn", "",
                  "Threads of the coordinator process polled every 2 ms during the window. "
                  "Created per second is a lower bound: a thread that lives between two "
                  "polls is missed.", ""]
        lines += table(["Config", "Task", "Workers", "Pool", "Throughput (jobs/s)",
                        "Threads at start", "Created per s (min)"],
                       [[r["config"], r["task"], r["workers"], pool_text(r["pool"]),
                         fmt(r["throughput_jobs_per_s"], 0),
                         r["coordinator_threads"]["alive_at_start"],
                         fmt(r["coordinator_threads"]["created_per_s_min"], 0)]
                        for r in sorted(churn, key=lambda r: order_of(
                            (r["config"], r["task"], r["workers"], r["pool"])))])
    return ["", "## Diagnosis", "", "Summed over the diagnostic runs of each cell, "
            "including excluded ones."] + lines if lines else []


def render(out):
    rows = bench_matrix.load_rows(os.path.join(out, "raw.jsonl"))
    with open(os.path.join(out, "environment.json")) as f:
        env = json.load(f)
    params = env.get("parameters", {})
    reps = params.get("reps", 0)
    lines = ["# Capacity benchmark", "",
             "Generated by `scripts/bench_capacity.py aggregate` from `raw.jsonl` (one JSON "
             "object per run). Saturated dispatch with zero simulated work and no chaos. These "
             "numbers describe this machine only."]
    if params.get("diagnose"):
        lines += ["", "Diagnostic run: statement tracking, WAL timing, and wait sampling "
                  "perturb the throughput measured."]
    lines += ["", "## Environment", "",
              f"- Command: `{env.get('command')}`",
              f"- Git commit: `{env.get('git')}`",
              f"- OS: {env.get('os')}",
              f"- CPU: {env.get('cpu')}",
              f"- Memory: {env.get('memory')}",
              "- Parameters: " + ", ".join(f"{k}={v}" for k, v in params.items())]
    for name, c in env.get("configs", {}).items():
        text = f"- Config `{name}`: build {c['build_type']}, store {c['store']}"
        if c.get("server_version"):
            text += f", PostgreSQL {c['server_version']}, " + ", ".join(
                f"{k}={v}" for k, v in c["settings"].items())
        if c.get("pg_options"):
            text += f", options `{c['pg_options']}`"
        lines.append(text)

    ok = {run_key(r): r for r in successful(rows)}
    failed = {run_key(r) for r in rows if "error" in r} - set(ok)
    planned = [tuple(p) for p in env.get("planned", [])]
    coverage = []
    for config, task in sorted({(p[0], p[1]) for p in planned}):
        keys = [p for p in planned if (p[0], p[1]) == (config, task)]
        done = [ok[k] for k in keys if k in ok]
        coverage.append([config, task, len(keys), len(done), sum(k in failed for k in keys),
                         sum(map(incorrect, done)), sum(map(overloaded, done)),
                         sum(r["backlog_exhausted"] for r in done),
                         sum(map(contaminated, done))])
    lines += ["", "## Coverage", ""]
    lines += table(["Config", "Task", "Planned", "Complete", "Failed", "Correctness failures",
                    "Overloaded", "Backlog exhausted", "Host busy (flag)"], coverage)
    dropped = [f"- {c} {t} workers={w} pool={pool_text(p)} rep={rep}: {exclusion(ok[k])}"
               for k in sorted(ok, key=order_of) if exclusion(ok[k])
               for c, t, w, p, rep in [k]]
    dropped += [f"- {c} {t} workers={w} pool={pool_text(p)} rep={rep}: failed"
                for c, t, w, p, rep in sorted(failed, key=order_of)]
    if dropped:
        lines += ["", "Not in the throughput statistics:", ""] + dropped

    summary = summarize(rows)
    for config, task in sorted({k[:2] for k in summary}):
        keys = [k for k in summary if k[:2] == (config, task)]
        pools = sorted({k[3] for k in keys}, key=lambda p: p or 0)
        matrix = []
        for w in sorted({k[2] for k in keys}):
            cells = [w]
            for p in pools:
                s = summary.get((config, task, w, p))
                cells.append("n/a" if s is None else fmt(s["median"], 0) +
                             (f" (n={s['n']})" if s["n"] < reps else ""))
            matrix.append(cells)
        lines += ["", f"## {config}: {task}", "",
                  "Median completed jobs per second (rows: workers, columns: database pool).", ""]
        lines += table(["Workers"] + [f"pool {pool_text(p)}" for p in pools], matrix)

    # Correctness totals cover every successful run, excluded ones too.
    everything = group(successful(rows))

    def total(key, field):
        values = [r[field] for r in everything[key] if r.get(field) is not None]
        return sum(values) if values else "n/a"

    lines += ["", "## Detail", "",
              "Latency is acquired to accepted report; CPU is average cores busy. Correctness "
              "columns are sums over all successful runs, including excluded ones.", ""]
    detail = []
    for key in sorted(everything, key=order_of):
        s = summary.get(key, {"n": 0})
        detail.append([key[0], key[1], key[2], pool_text(key[3]), s["n"],
                       *(fmt(s.get(k), 0) for k in ("median", "min", "max")),
                       *(fmt(s.get(k)) for k in ("p50", "p95", "p99", "coordinator", "workers",
                                                 "postgres", "commits_per_wal_sync")),
                       *(total(key, f) for f in (
                           "retries", "lease_expirations", "rejected_reports",
                           "duplicate_ledger_entries", "invariant_violations"))])
    lines += table(["Config", "Task", "Workers", "Pool", "n", "Jobs/s median", "Min", "Max",
                    "p50 ms", "p95 ms", "p99 ms", "Coordinator cores", "Worker cores", "PostgreSQL cores",
                    "Commits per WAL sync", "Retries", "Lease expirations", "Rejected reports",
                    "Duplicate entries", "Invariant violations"], detail)

    pairs = paired(rows)
    if pairs:
        lines += ["", "## Paired: payment / payment-naive", "",
                  "Throughput ratio of back-to-back runs (1.00 = equal).", ""]
        lines += table(["Config", "Workers", "Pool", "Pairs", "Ratio median", "Min", "Max",
                        "Duplicates, payment", "Duplicates, naive"],
                       [[c, w, pool_text(p), v["pairs"], fmt(v["median"]), fmt(v["min"]),
                         fmt(v["max"]), v["duplicates"], v["naive_duplicates"]]
                        for (c, w, p), v in sorted(pairs.items(), key=lambda x: order_of(x[0]))])
    sens = sensitivity(rows)
    if sens:
        changes = [abs(v["change"]) for v in sens.values() if v["change"] is not None]
        lines += ["", "## Sensitivity: host-busy flag", "",
                  f"Cells with runs where more than {bench_matrix.QUIET_HOST_MAX_CORES:g} core "
                  "of window CPU went to none of the measured components (methodology "
                  "amendment 2). Largest absolute change of a median: "
                  + (f"{100 * max(changes):.1f}%." if changes else "n/a."), ""]
        lines += table(["Config", "Task", "Workers", "Pool", "n", "Median", "n unflagged",
                        "Median unflagged", "Change"],
                       [[*k[:3], pool_text(k[3]), v["n"], fmt(v["median"], 0), v["n_quiet"],
                         fmt(v["median_quiet"], 0),
                         "n/a" if v["change"] is None else f"{100 * v['change']:+.1f}%"]
                        for k, v in sorted(sens.items(), key=lambda x: order_of(x[0]))])
    lines += diagnose_section(rows)
    return "\n".join(lines)


def cmd_aggregate(a):
    path = os.path.join(a.out, "summary.md")
    with open(path, "w") as f:
        f.write(render(a.out) + "\n")
    print(f"wrote {path}")
    return 0


def int_list(text):
    return [int(x) for x in text.split(",")]


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--out", required=True)
    r.add_argument("--config", type=parse_config, action="append", required=True,
                   metavar="NAME=BIN_DIR,DSN|memory")
    r.add_argument("--tasks", type=lambda t: t.split(","), default=list(PAYLOADS))
    r.add_argument("--workers", type=int_list, default=[1, 2, 4])
    r.add_argument("--pool", type=int_list, default=[1, 4, 16])
    r.add_argument("--reps", type=int, default=3)
    r.add_argument("--warmup-s", type=int, default=2)
    r.add_argument("--measure-s", type=int, default=8)
    r.add_argument("--backlog", type=int, default=40000)
    r.add_argument("--order-seed", type=int, default=1)
    r.add_argument("--diagnose", action="store_true")
    r.add_argument("--pg-container", action="append", default=[], metavar="NAME=CONTAINER",
                   help="container whose CPU time to record for that config")
    r.add_argument("--pg-options", action="append", default=[], metavar="NAME=-cname=value",
                   help="libpq options for that config's connections")
    r.add_argument("--quiet-host-cores", type=float,
                   default=bench_matrix.QUIET_HOST_MAX_CORES,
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
