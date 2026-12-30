"""Process-level control of an EpochFlow deployment for tests and benchmarks.

A Cluster owns one PostgreSQL schema, a coordinator, named workers, a provider
log, and their process logs, all removed by close(). Standard library only;
requires psql on PATH.
"""

import os
import re
import shutil
import signal
import subprocess
import tempfile
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKER = os.path.join(REPO, "scripts", "check-invariants.sql")
TIMEOUT_S = 30
# The invariant checker scans whole tables; capacity runs leave tens of thousands
# of attempt rows, which can take longer than an ordinary query.
CHECKER_TIMEOUT_S = 600


def build_dsn(base, schema, pg_options):
    """`base` plus the schema's search_path and `pg_options` ("-cname=value ...")
    in ONE options keyword: libpq keeps only the last duplicate keyword."""
    opts = [f"-csearch_path={schema}"] if schema else []
    if pg_options:
        opts.append(pg_options)
    return f"{base} options='{' '.join(opts)}'" if opts else base


class Cluster:
    """One coordinator, its workers, a private schema, and a provider log.

    With dsn=None the coordinator keeps state in memory: there is no schema,
    and psql() and violations() are unusable."""

    _counter = 0

    def __init__(self, bin_dir, dsn, prefix="cluster", lease_ms=1500, reclaim_ms=100,
                 pool_size=None, pg_options=None, coordinator_args=()):
        Cluster._counter += 1
        self.bin = bin_dir
        self.base_dsn = dsn
        self.lease_ms = lease_ms
        self.reclaim_ms = reclaim_ms
        self.schema = f"{prefix}_{os.getpid()}_{Cluster._counter}" if dsn else None
        self.coordinator_args = list(coordinator_args)
        self.worker_args = []  # given to every worker started from now on
        if pool_size is not None:
            self.coordinator_args.append(f"--db-pool-size={pool_size}")
        self.dir = tempfile.mkdtemp(prefix="epochflow-faults-")
        self.provider_log = os.path.join(self.dir, "provider.log")
        self.dsn = build_dsn(dsn, self.schema, pg_options) if dsn else None
        self.processes = {}
        self.retired = []  # replaced worker processes, still to be reaped
        self.files = []
        self.coordinator = None
        self.address = None
        if dsn:
            self.psql(f"CREATE SCHEMA {self.schema}", dsn=dsn)

    # --- processes -------------------------------------------------------

    def open(self, name, mode):
        f = open(os.path.join(self.dir, name), mode)
        self.files.append(f)
        return f

    def read(self, name):
        with open(os.path.join(self.dir, name)) as f:
            return f.read()

    def start_coordinator(self, listen="127.0.0.1:0"):
        self.coordinator = subprocess.Popen(
            [f"{self.bin}/epochflow-coordinator", f"--listen={listen}",
             *([f"--dsn={self.dsn}"] if self.dsn else []),
             f"--lease-ms={self.lease_ms}", f"--reclaim-interval-ms={self.reclaim_ms}",
             *self.coordinator_args],
            stdout=self.open("coordinator.out", "w"), stderr=self.open("coordinator.log", "a"))
        self.wait_for(lambda: "listening on" in self.read("coordinator.out"),
                      "coordinator to listen")
        self.address = re.search(r"listening on (\S+)", self.read("coordinator.out")).group(1)

    def kill_coordinator(self):
        self.coordinator.kill()
        self.coordinator.wait()

    def start_worker(self, name, fault=None, work_ms=0, work_after_effect_ms=0, extra_args=()):
        """Starts (or restarts, appending to the same log) worker `name`."""
        args = [f"{self.bin}/epochflow-worker", f"--coordinator={self.address}",
                f"--worker-id={name}", f"--provider-log={self.provider_log}",
                "--idle-backoff-ms=20", "--rpc-timeout-ms=500", f"--work-ms={work_ms}",
                f"--work-after-effect-ms={work_after_effect_ms}", *self.worker_args,
                *extra_args]
        if fault:
            args.append(f"--fault={fault}")
        proc = subprocess.Popen(args, stderr=self.open(f"{name}.log", "a"))
        if name in self.processes:
            self.retired.append(self.processes[name])
        self.processes[name] = proc
        return proc

    def log(self, name):
        return self.read(f"{name}.log")

    def state(self, name):
        """Kernel process state letter: 'T' when stopped by SIGSTOP."""
        return self.process_state(self.processes[name].pid)

    @staticmethod
    def process_state(pid):
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0]

    @staticmethod
    def stopped(pid):
        """True once every thread of `pid` is stopped. kill(SIGSTOP) returns
        before that: one thread starts the group stop when it next runs, and
        until then the others keep running."""
        try:
            threads = os.listdir(f"/proc/{pid}/task")
        except FileNotFoundError:
            return False
        for thread in threads:
            try:
                with open(f"/proc/{pid}/task/{thread}/stat") as f:
                    if f.read().rsplit(")", 1)[1].split()[0] not in ("T", "t"):
                        return False
            except FileNotFoundError:
                pass  # the thread has exited
        return True

    def task_pid(self, name):
        """The task process of worker `name` (--isolation=process), or None, also
        if the worker is gone."""
        pid = self.processes[name].pid
        try:
            for thread in os.listdir(f"/proc/{pid}/task"):
                with open(f"/proc/{pid}/task/{thread}/children") as f:
                    children = f.read().split()
                if children:
                    return int(children[0])
        except (FileNotFoundError, ProcessLookupError):
            pass  # the worker, or one of its threads, exited meanwhile
        return None

    def task_processes(self):
        """Live processes that carry the --parent-pid argument of one of this
        cluster's workers: tasks, and fixtures forked from them."""
        workers = [*self.processes.values(), *self.retired]
        markers = {f"--parent-pid={p.pid}".encode() for p in workers}
        found = []
        for entry in filter(str.isdigit, os.listdir("/proc")):
            try:
                with open(f"/proc/{entry}/cmdline", "rb") as f:
                    args = f.read().split(b"\0")
            except OSError:
                continue  # gone meanwhile
            if markers.intersection(args):
                found.append(int(entry))
        return found

    @staticmethod
    def group_members(pgid):
        """Pids of the processes in group `pgid`, zombies excluded."""
        found = []
        for entry in filter(str.isdigit, os.listdir("/proc")):
            try:
                with open(f"/proc/{entry}/stat") as f:
                    state, _, group = f.read().rsplit(")", 1)[1].split()[:3]
            except OSError:
                continue
            if int(group) == pgid and state != "Z":
                found.append(int(entry))
        return found

    def close(self):
        procs = list(self.processes.values()) + self.retired + (
            [self.coordinator] if self.coordinator else [])
        for p in procs:
            if p.poll() is None:
                os.kill(p.pid, signal.SIGCONT)
                p.kill()
            p.wait()
        for f in self.files:
            f.close()
        if self.base_dsn:
            self.psql(f"DROP SCHEMA IF EXISTS {self.schema} CASCADE", dsn=self.base_dsn)
        shutil.rmtree(self.dir, ignore_errors=True)

    def logs(self):
        out = []
        for name in sorted(os.listdir(self.dir)):
            if name.endswith(".log"):
                with open(os.path.join(self.dir, name)) as f:
                    out.append(f"--- {name}\n{f.read()[-4000:]}")
        return "\n".join(out)

    # --- client and database ----------------------------------------------

    def ctl(self, *args, check=True):
        r = subprocess.run([f"{self.bin}/epochflowctl", f"--coordinator={self.address}", *args],
                           capture_output=True, text=True, timeout=TIMEOUT_S)
        if check and r.returncode != 0:
            raise AssertionError(f"epochflowctl {args} failed ({r.returncode}): {r.stderr}")
        return r

    def submit(self, payload, count=1):
        return [int(x) for x in self.ctl("submit", f"--payload={payload}",
                                         f"--count={count}").stdout.split()]

    def job(self, job_id):
        fields = {}
        for line in self.ctl("get", str(job_id)).stdout.splitlines():
            key, _, value = line.partition("=")
            fields[key] = value
        return fields

    def wait_states(self, ids, states):
        self.wait_for(lambda: all(self.job(i)["state"] in states for i in ids),
                      f"jobs {ids} to reach {states}")

    def psql(self, sql, dsn=None):
        r = subprocess.run(["psql", dsn or self.dsn, "-X", "-q", "-tA", "-F", "|", "-c", sql],
                           capture_output=True, text=True, timeout=TIMEOUT_S)
        if r.returncode != 0:
            raise AssertionError(f"psql failed: {r.stderr}")
        return [line for line in r.stdout.splitlines() if line]

    def violations(self):
        # The server cancels the checker itself: killing only psql on a client
        # timeout leaves its backend running and holding locks that block the
        # DROP SCHEMA in close().
        env = dict(os.environ)
        env["PGOPTIONS"] = " ".join(filter(None, [
            env.get("PGOPTIONS"), f"-c statement_timeout={CHECKER_TIMEOUT_S * 1000}"]))
        r = subprocess.run(["psql", self.dsn, "-X", "-q", "-tA", "-F", "|", "-f", CHECKER],
                           capture_output=True, text=True, env=env,
                           timeout=CHECKER_TIMEOUT_S + TIMEOUT_S)
        if r.returncode != 0:
            raise AssertionError(f"invariant checker failed: {r.stderr}")
        return [line for line in r.stdout.splitlines() if line]

    def ledger_entries(self, operation_id):
        return self.psql(
            f"SELECT entry_id, generation FROM ledger_entries WHERE operation_id = '{operation_id}'")

    def trace(self, job_id):
        return self.psql(f"SELECT generation, worker_id, outcome FROM job_attempts "
                         f"WHERE job_id = {job_id} ORDER BY generation")

    def provider_charges(self, reference):
        if not os.path.exists(self.provider_log):
            return []
        with open(self.provider_log) as f:
            return [l.rstrip("\n").split("\t") for l in f if l.startswith(reference + "\t")]

    @staticmethod
    def wait_for(predicate, what, timeout=TIMEOUT_S):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.05)
        raise AssertionError(f"timed out waiting for {what}")
