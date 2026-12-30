#!/usr/bin/env python3
"""Fault-injection scenarios with real EpochFlow processes and PostgreSQL.

Each scenario starts a coordinator and workers in a fresh database schema,
injects one failure (worker --fault, SIGSTOP/SIGCONT, SIGKILL of the
coordinator), and checks the documented outcome plus every invariant in
scripts/check-invariants.sql. The Process* classes run every scenario with
--isolation=process, overriding those whose outcome differs. See
docs/testing.md.

Environment: EPOCHFLOW_BIN (directory with the binaries) and EPOCHFLOW_DSN.
Exits 77 (skipped) when EPOCHFLOW_DSN or psql is missing. Standard library only.
"""

import functools
import hashlib
import os
import shutil
import signal
import subprocess
import sys
import time
import unittest

BIN = os.environ.get("EPOCHFLOW_BIN", "")
DSN = os.environ.get("EPOCHFLOW_DSN", "")
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "scripts"))
from epochflow_cluster import TIMEOUT_S, Cluster  # noqa: E402

LEASE_MS = 1500


def with_cluster(test):
    """Runs a scenario with a fresh cluster; on failure, appends process logs."""

    @functools.wraps(test)
    def run(self):
        cluster = Cluster(BIN, DSN, prefix="faults", lease_ms=LEASE_MS)
        cluster.worker_args = list(self.worker_args)
        try:
            test(self, cluster)
            cluster.wait_for(lambda: not cluster.task_processes(), "no task process to remain")
            self.assertEqual(cluster.violations(), [], "invariant violations")
        except Exception as e:
            raise AssertionError(f"{e}\n{cluster.logs()}") from e
        finally:
            cluster.close()

    return run


def payment(op, cents=500, account="alice"):
    return f"task=payment;op={op};account={account};amount_cents={cents}"


def external(op, cents=500, account="alice"):
    return f"task=external;op={op};account={account};amount_cents={cents}"


class Scenarios(unittest.TestCase):
    """How a --fault that stops a worker is waited for and undone."""

    worker_args = ()

    def wait_paused(self, c, name):
        c.wait_for(lambda: c.state(name) == "T", f"worker {name} to stop")

    def resume(self, c, name):
        os.kill(c.processes[name].pid, signal.SIGCONT)


class ProcessIsolation:
    """A pause fault in a task stops the task and its worker: both count, and
    the task is resumed first."""

    worker_args = ("--isolation=process",)

    def wait_paused(self, c, name):
        def both():
            task = c.task_pid(name)
            return (c.state(name) == "T"
                    and (task is None or c.process_state(task) == "T"))

        c.wait_for(both, f"worker {name} and its task to stop")

    def resume(self, c, name):
        task = c.task_pid(name)
        if task is not None:
            os.kill(task, signal.SIGCONT)
        os.kill(c.processes[name].pid, signal.SIGCONT)


class FaultScenarios(Scenarios):

    @with_cluster
    def test_crash_before_work_is_reassigned(self, c):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        crashed = c.start_worker("crashed", fault="crash-before-work")
        self.assertEqual(crashed.wait(timeout=TIMEOUT_S), -signal.SIGKILL)

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        j = c.job(job)
        self.assertEqual((j["attempts"], j["generation"]), ("2", "2"))
        self.assertEqual(j["result"], "ledger_entry=1")
        self.assertEqual(c.trace(job), ["1|crashed|LEASE_EXPIRED", "2|rescuer|COMPLETED"])
        self.assertEqual(len(c.ledger_entries("order-1")), 1)

    @with_cluster
    def test_crash_after_effect_is_deduplicated(self, c):
        self.worker_dies_after_effect(c, "crash-after-effect")

    def worker_dies_after_effect(self, c, fault):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        crashed = c.start_worker("crashed", fault=fault)
        self.assertEqual(crashed.wait(timeout=TIMEOUT_S), -signal.SIGKILL)
        self.assertEqual(c.ledger_entries("order-1"), ["1|1"])  # effect happened

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        self.assertEqual(c.job(job)["result"], "ledger_entry=1;deduplicated=true")
        self.assertEqual(c.ledger_entries("order-1"), ["1|1"])  # and only once
        self.assertIn("deduplicated operation=order-1", c.log("coordinator"))

    def wait_stale_effect(self, c, job):
        c.wait_for(lambda: f"rejected operation=order-1 job={job} generation=1 status=STALE"
                   in c.log("coordinator"), "the stale effect to be rejected")

    @with_cluster
    def test_paused_worker_cannot_apply_effect_after_reassignment(self, c):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        c.start_worker("paused", fault="pause-before-effect")
        self.wait_paused(c, "paused")

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        self.assertEqual(c.ledger_entries("order-1"), ["1|2"])  # applied by generation 2

        self.resume(c, "paused")  # the stale worker resumes
        self.wait_stale_effect(c, job)
        self.assertEqual(c.ledger_entries("order-1"), ["1|2"])
        j = c.job(job)
        self.assertEqual((j["state"], j["generation"], j["result"]),
                         ("COMPLETED", "2", "ledger_entry=1"))
        self.assertIsNone(c.processes["paused"].poll(), "resumed worker should keep running")

    @with_cluster
    def test_paused_worker_cannot_commit_after_reassignment(self, c):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        c.start_worker("paused", fault="pause-before-report")
        self.wait_paused(c, "paused")

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        os.kill(c.processes["paused"].pid, signal.SIGCONT)
        c.wait_for(lambda: f"rejected completion job={job} generation=1 status=STALE"
                   in c.log("coordinator"), "the stale completion to be rejected")
        self.assertIn(f"reported success job={job} generation=1 status=STALE", c.log("paused"))
        j = c.job(job)
        self.assertEqual((j["generation"], j["result"]), ("2", "ledger_entry=1;deduplicated=true"))
        self.assertEqual(c.trace(job), ["1|paused|LEASE_EXPIRED", "2|rescuer|COMPLETED"])
        self.assertEqual(len(c.ledger_entries("order-1")), 1)

    @with_cluster
    def test_lost_report_acknowledgement_is_retried_idempotently(self, c):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        c.start_worker("lossy", fault="drop-report-ack")
        c.wait_states([job], {"COMPLETED"})
        c.wait_for(lambda: "status=ACCEPTED" in c.log("lossy"), "the retried report")
        log = c.log("lossy")
        self.assertIn("fault=drop-report-ack firing", log)
        self.assertIn("report attempt 1/3 failed", log)
        self.assertIn(f"reported success job={job} generation=1 status=ACCEPTED", log)
        self.assertEqual(c.trace(job), ["1|lossy|COMPLETED"])

    @with_cluster
    def test_duplicate_requests_create_one_effect(self, c):
        c.start_coordinator()
        first, second = c.submit(payment("order-dup"), count=2)
        [conflicting] = c.submit(payment("order-dup", cents=999))
        c.start_worker("w1")
        c.wait_states([first, second, conflicting], {"COMPLETED", "FAILED"})

        results = sorted(c.job(i)["result"] for i in (first, second))
        self.assertEqual(results, ["ledger_entry=1", "ledger_entry=1;deduplicated=true"])
        bad = c.job(conflicting)
        self.assertEqual(bad["state"], "FAILED")
        self.assertIn("conflicts with an earlier request", bad["error"])
        self.assertEqual(bad["attempts"], "1")  # not retried
        self.assertEqual(len(c.ledger_entries("order-dup")), 1)

    @with_cluster
    def test_coordinator_crash_mid_run_loses_and_duplicates_nothing(self, c):
        c.start_coordinator()
        listen = c.address
        ids = [c.submit(payment(f"bulk-{i}", cents=i + 1))[0] for i in range(60)]
        for name in ("w1", "w2", "w3"):
            c.start_worker(name, work_ms=40)  # ~0.8 s of work in total
        c.wait_for(lambda: c.psql("SELECT count(*) FROM jobs WHERE state = 'COMPLETED'") != ["0"],
                   "work to start")

        c.kill_coordinator()
        done_at_crash = int(c.psql("SELECT count(*) FROM jobs WHERE state = 'COMPLETED'")[0])
        self.assertLess(done_at_crash, 60, "the crash must interrupt work in progress")
        time.sleep(0.5)  # workers lose their connection mid-flight
        c.start_coordinator(listen=listen)
        c.wait_states(ids, {"COMPLETED"})

        self.assertEqual(c.psql("SELECT count(*), count(DISTINCT operation_id), sum(amount_cents) "
                                "FROM ledger_entries"), [f"60|60|{sum(range(1, 61))}"])

    @with_cluster
    def test_external_timeout_is_unknown_until_reconciled(self, c):
        c.start_coordinator()
        [job] = c.submit(external("charge-1"))
        c.start_worker("w1", fault="external-timeout")
        c.wait_states([job], {"UNKNOWN"})
        charges = c.provider_charges("charge-1")
        self.assertEqual(len(charges), 1)  # the provider did charge

        # Never retried, never reclaimed, however long we wait.
        time.sleep(2 * LEASE_MS / 1000)
        j = c.job(job)
        self.assertEqual((j["state"], j["attempts"]), ("UNKNOWN", "1"))
        self.assertIn("timed out", j["error"])
        self.assertEqual(len(c.provider_charges("charge-1")), 1)

        # The operator checks the provider's record and resolves the job and
        # its operation together; repeating the decision is harmless.
        confirmation = charges[0][2]
        job_only = c.ctl("reconcile", str(job), "--outcome=completed",
                         f"--detail={confirmation}", check=False)
        self.assertEqual(job_only.returncode, 1)
        self.assertIn("--operation", job_only.stderr)
        resolve = ["reconcile", str(job), "--operation=charge-1"]
        c.ctl(*resolve, "--outcome=completed", f"--detail={confirmation}")
        c.ctl(*resolve, "--outcome=completed", f"--detail={confirmation}")
        self.assertEqual(c.ctl(*resolve, "--outcome=failed", "--detail=x",
                               check=False).returncode, 1)
        j = c.job(job)
        self.assertEqual((j["state"], j["result"]), ("COMPLETED", confirmation))
        self.assertIn(f"reconciled job={job} outcome=COMPLETED operation=charge-1",
                      c.log("coordinator"))

    @with_cluster
    def test_lost_confirmation_is_unknown_not_completed(self, c):
        c.start_coordinator()
        [job] = c.submit(external("charge-3"))
        c.start_worker("w1", fault="lose-confirm")
        c.wait_states([job], {"UNKNOWN"})
        j = c.job(job)
        self.assertEqual((j["attempts"], j["generation"]), ("1", "1"))
        self.assertIn("not recorded", j["error"])
        self.assertEqual(len(c.provider_charges("charge-3")), 1)  # charged exactly once
        self.assertIn("fault=lose-confirm firing operation=charge-3", c.log("w1"))

        # The operator confirms the charge from the provider's record; a later
        # job reusing the operation id then completes from that evidence
        # instead of being in doubt, and the provider is not called again.
        confirmation = c.provider_charges("charge-3")[0][2]
        c.ctl("reconcile", str(job), "--operation=charge-3", "--outcome=completed",
              f"--detail={confirmation}")
        c.start_worker("w2")
        [again] = c.submit(external("charge-3"))
        c.wait_states([again], {"COMPLETED"})
        self.assertEqual(c.job(again)["result"], f"charge={confirmation};reused=true")
        self.assertEqual(len(c.provider_charges("charge-3")), 1)

    @with_cluster
    def test_crash_during_external_call_is_never_charged_twice(self, c):
        self.worker_dies_during_external_call(c, "crash-after-effect")

    def worker_dies_during_external_call(self, c, fault):
        c.start_coordinator()
        [job] = c.submit(external("charge-2"))
        crashed = c.start_worker("crashed", fault=fault)
        self.assertEqual(crashed.wait(timeout=TIMEOUT_S), -signal.SIGKILL)
        self.assertEqual(len(c.provider_charges("charge-2")), 1)  # charged, never confirmed

        c.start_worker("rescuer")
        c.wait_states([job], {"UNKNOWN"})
        j = c.job(job)
        self.assertEqual((j["attempts"], j["generation"]), ("2", "2"))
        self.assertIn("never confirmed", j["error"])
        self.assertEqual(len(c.provider_charges("charge-2")), 1)  # no blind retry
        self.assertIn("in doubt operation=charge-2", c.log("coordinator"))


    def stop_after_lease_loss(self, c, name, fault):
        """Asks worker `name` to stop, so it takes no further job, and waits
        until it has lost the lease of the one it holds and exited."""
        worker = c.processes[name]
        worker.terminate()
        self.assertEqual(worker.wait(timeout=TIMEOUT_S), 0)
        log = c.log(name)
        self.assertIn(f"fault={fault} firing", log)
        self.assertIn("lease lost job=", log)
        self.assertNotIn("reported ", log)

    @with_cluster
    def test_dropped_renewals(self, c):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        c.start_worker("cut-off", fault="drop-renewals", work_ms=60000)
        c.wait_for(lambda: f"acquired job={job}" in c.log("cut-off"), "the job to be taken")
        self.stop_after_lease_loss(c, "cut-off", "drop-renewals")

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        self.assertEqual(c.trace(job), ["1|cut-off|LEASE_EXPIRED", "2|rescuer|COMPLETED"])
        self.assertEqual(c.ledger_entries("order-1"), ["1|2"])


class ProcessFaultScenarios(ProcessIsolation, FaultScenarios):

    def wait_stale_effect(self, c, job):
        # The request the task had ready is fenced by the coordinator, or, if
        # the worker noticed the lost lease first, refused by its supervisor.
        c.wait_for(lambda: f"rejected operation=order-1 job={job} generation=1 status=STALE"
                   in c.log("coordinator")
                   or "ApplyLedger not forwarded after cancellation" in c.log("paused"),
                   "the stale effect to be rejected")

    @with_cluster
    def test_crash_after_effect_is_deduplicated(self, c):
        c.start_coordinator()
        first, second = (c.submit(payment(op))[0] for op in ("order-1", "order-2"))
        worker = c.start_worker("w1", fault="crash-after-effect")
        c.wait_states([first, second], {"COMPLETED"})
        # The task died, not the worker; the fault fired once.
        self.assertIsNone(worker.poll())
        self.assertEqual(c.log("w1").count("fault=crash-after-effect firing"), 1)
        self.assertIn(f"job={first} generation=1: task killed by signal 9", c.log("w1"))
        self.assertEqual(c.job(first)["result"], "ledger_entry=1;deduplicated=true")
        self.assertEqual(c.trace(first), ["1|w1|REQUEUED", "2|w1|COMPLETED"])
        self.assertEqual(c.trace(second), ["1|w1|COMPLETED"])
        self.assertEqual(len(c.ledger_entries("order-1")), 1)

    @with_cluster
    def test_crash_during_external_call_is_never_charged_twice(self, c):
        c.start_coordinator()
        [job] = c.submit(external("charge-2"))
        worker = c.start_worker("w1", fault="crash-after-effect")
        c.wait_states([job], {"UNKNOWN"})
        self.assertIsNone(worker.poll())
        j = c.job(job)
        self.assertEqual((j["attempts"], j["generation"]), ("1", "1"))
        self.assertIn("started and not confirmed: task killed by signal 9", j["error"])
        time.sleep(2 * LEASE_MS / 1000)
        self.assertEqual(c.job(job)["state"], "UNKNOWN")
        self.assertEqual(len(c.provider_charges("charge-2")), 1)


    def misbehaving_task(self, c, mode):
        """Worker arguments that run the fixture task with behaviour `mode`."""
        link = os.path.join(c.dir, mode)
        os.symlink(os.environ["EPOCHFLOW_FIXTURE_TASK"], link)
        return (f"--task-binary={link}",)

    @with_cluster
    def test_task_crash_is_retried_and_bounded(self, c):
        c.start_coordinator()
        [job] = [int(c.ctl("submit", "--payload=x", "--max-attempts=3").stdout)]
        worker = c.start_worker("w1", extra_args=self.misbehaving_task(c, "end-segv"))
        c.wait_states([job], {"FAILED"})
        self.assertIsNone(worker.poll())
        self.assertIn("task killed by signal 11 (SIGSEGV)", c.job(job)["error"])
        self.assertEqual(c.trace(job),
                         ["1|w1|REQUEUED", "2|w1|REQUEUED", "3|w1|FAILED"])

    @with_cluster
    def test_task_crash_with_open_intent_is_unknown(self, c):
        c.start_coordinator()
        [job] = c.submit(external("charge-3"))
        worker = c.start_worker("w1", extra_args=self.misbehaving_task(c, "begin-end-abrt"))
        c.wait_states([job], {"UNKNOWN"})
        self.assertIsNone(worker.poll())
        j = c.job(job)
        self.assertEqual((j["attempts"], j["generation"]), ("1", "1"))
        self.assertIn("started and not confirmed: task killed by signal 6", j["error"])


    @with_cluster
    def test_worker_sigkill_leaves_no_task(self, c):
        c.start_coordinator()
        [job] = c.submit(payment("order-1"))
        worker = c.start_worker("killed", work_after_effect_ms=60000)
        c.wait_for(lambda: c.ledger_entries("order-1") != [], "the effect")
        task = c.task_pid("killed")
        self.assertEqual(c.group_members(task), [task])
        worker.kill()
        worker.wait(timeout=TIMEOUT_S)
        c.wait_for(lambda: not c.group_members(task) and not c.task_processes(),
                   "the task to die with its worker")

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        self.assertEqual(c.job(job)["result"], "ledger_entry=1;deduplicated=true")
        self.assertEqual(c.trace(job), ["1|killed|LEASE_EXPIRED", "2|rescuer|COMPLETED"])
        self.assertEqual(c.ledger_entries("order-1"), ["1|1"])

    @with_cluster
    def test_worker_crash_after_effect_is_deduplicated(self, c):
        self.worker_dies_after_effect(c, "worker-crash-after-effect")

    @with_cluster
    def test_worker_crash_during_external_call_is_never_charged_twice(self, c):
        self.worker_dies_during_external_call(c, "worker-crash-after-effect")

    @with_cluster
    def test_lease_lost_mid_charge(self, c):
        """The provider call outlasts the grace: the task is killed with it."""
        c.lease_ms = 6000  # the loss, a third in, must not precede the charge
        c.start_coordinator()
        [job] = c.submit(external("job-1", cents=5, account="a"))  # as the fixture asks

        def charges():
            if not os.path.exists(c.provider_log):
                return []
            with open(c.provider_log) as f:
                return f.read().splitlines()

        # One renewal goes through: the loss is two thirds into the lease.
        c.start_worker("cut-off", fault="lose-lease",
                       extra_args=(*self.misbehaving_task(c, "begin-charge-hang"),
                                   "--fault-skip=1"))
        c.wait_for(lambda: charges() == ["job-1 charged"], "the provider call")
        self.stop_after_lease_loss(c, "cut-off", "lose-lease")
        self.assertIn("still running after the grace; SIGKILL", c.log("cut-off"))

        c.start_worker("rescuer")
        c.wait_states([job], {"UNKNOWN"})
        j = c.job(job)
        self.assertEqual((j["attempts"], j["generation"]), ("2", "2"))
        self.assertIn("never confirmed", j["error"])
        self.assertEqual(charges(), ["job-1 charged"])

    @with_cluster
    def test_grandchild_ignoring_sigterm(self, c):
        c.lease_ms = 6000  # the grandchildren must exist before the loss
        c.start_coordinator()
        pids = os.path.join(c.dir, "grandchildren")
        [job] = c.submit(pids)  # the fixture writes their pids there
        c.start_worker("cut-off", fault="drop-renewals",
                       extra_args=(*self.misbehaving_task(c, "ignore-sigterm-grandchildren"),
                                   "--fault-skip=1"))

        def written():
            if not os.path.exists(pids):
                return []
            with open(pids) as f:
                text = f.read()
            return [int(x) for x in text.split()] if text.endswith("\n") else []

        c.wait_for(written, "the grandchildren")
        task = c.task_pid("cut-off")
        self.assertEqual(sorted(c.group_members(task)), sorted([task, *written()]))
        self.stop_after_lease_loss(c, "cut-off", "drop-renewals")
        self.assertEqual(c.group_members(task), [])

        c.start_worker("rescuer")
        c.wait_states([job], {"COMPLETED"})
        self.assertEqual(c.job(job)["result"], f"processed:{pids}")
        self.assertEqual(c.trace(job), ["1|cut-off|LEASE_EXPIRED", "2|rescuer|COMPLETED"])

    @with_cluster
    def test_coordinator_killed_during_a_proxied_call(self, c):
        """The coordinator dies with the confirmation of a charge unrecorded."""
        c.lease_ms = 6000
        c.start_coordinator()
        listen = c.address
        [job] = c.submit(external("charge-4"))
        c.start_worker("w1", fault="pause-before-effect")
        self.wait_paused(c, "w1")  # the intent is recorded, the provider not called
        os.kill(c.coordinator.pid, signal.SIGSTOP)
        # It can answer nothing now; until then a thread could still record the
        # confirmation.
        c.wait_for(lambda: c.stopped(c.coordinator.pid), "the coordinator to stop")
        self.resume(c, "w1")
        c.wait_for(lambda: len(c.provider_charges("charge-4")) == 1, "the charge")
        c.kill_coordinator()
        c.wait_for(lambda: f"job={job} generation=1: " in c.log("w1"), "the task to end")

        # The confirmation reached the supervisor, and its forwarding failed.
        c.wait_for(lambda: "confirmation retry failed" in c.log("w1"), "the failed retries")
        c.start_coordinator(listen=listen)
        c.wait_states([job], {"UNKNOWN"})
        self.assertEqual(len(c.provider_charges("charge-4")), 1)
        self.assertEqual(c.psql("SELECT status FROM operations"), ["STARTED"])

    @with_cluster
    def test_task_binary_replaced_mid_run(self, c):
        """By an incompatible one: the running task is unaffected, the next job
        costs one attempt and the worker exits."""
        c.start_coordinator()
        binary = os.path.join(c.dir, "epochflow-task")
        shutil.copy(f"{BIN}/epochflow-task", binary)
        [first] = c.submit(payment("order-1"))
        worker = c.start_worker("w1", work_ms=5000,
                                extra_args=(f"--task-binary={binary}",
                                            "--artifact-failure-backoff-ms=100"))
        c.wait_for(lambda: f"started job={first}" in c.log("w1"), "the first task")
        [option] = self.misbehaving_task(c, "wrong-version")
        replacement = os.path.join(c.dir, "replacement")
        with open(replacement, "w") as f:
            f.write(f'#!/bin/sh\nexec "{option.partition("=")[2]}" "$@"\n')
        os.chmod(replacement, 0o755)
        os.rename(replacement, binary)
        self.assertEqual(c.job(first)["state"], "RUNNING")  # replaced under it
        [second] = c.submit(payment("order-2"))

        self.assertEqual(worker.wait(timeout=TIMEOUT_S), 1)
        self.assertEqual(c.job(first)["state"], "COMPLETED")
        j = c.job(second)
        self.assertEqual((j["state"], j["attempts"]), ("PENDING", "1"))
        c.start_worker("w2")
        c.wait_states([second], {"COMPLETED"})
        self.assertEqual(c.trace(second), ["1|w1|REQUEUED", "2|w2|COMPLETED"])
        for op in ("order-1", "order-2"):
            self.assertEqual(len(c.ledger_entries(op)), 1)


# --- checkpointed train jobs (task=train, --blob-dir) ------------------------

# 2 MiB, so a blob takes more than one write; saves at steps 10, 20, ..., 50.
TRAIN = "task=train;steps=60;state_mib=2;checkpoint_every=10;seed=7"
REFERENCE = {}  # payload -> result of an uninterrupted run, computed once


def blob_dir(c):
    return os.path.join(c.dir, "artifacts")


def start_store_coordinator(c, listen="127.0.0.1:0"):
    if not os.path.isdir(blob_dir(c)):
        os.mkdir(blob_dir(c))
        c.coordinator_args.append(f"--blob-dir={blob_dir(c)}")
    c.start_coordinator(listen=listen)


def start_train_worker(c, name, fault=None, skip=0, count=1):
    # No reserve, so a scenario does not depend on the free space in TMPDIR.
    extra = [f"--blob-dir={blob_dir(c)}", "--blob-reserve-bytes=0"]
    if skip:
        extra.append(f"--fault-skip={skip}")
    if count != 1:
        extra.append(f"--fault-count={count}")
    return c.start_worker(name, fault=fault, extra_args=extra)


def reference_result(c, payload):
    """Result of `payload` run uninterrupted and without checkpoints."""
    if payload not in REFERENCE:
        [job] = c.submit(payload)
        # Always in thread mode: what process mode has to match.
        worker_args, c.worker_args = c.worker_args, []
        worker = c.start_worker("reference")
        c.worker_args = worker_args
        c.wait_states([job], {"COMPLETED"})
        worker.terminate()
        worker.wait(timeout=TIMEOUT_S)
        REFERENCE[payload] = c.job(job)["result"]
    return REFERENCE[payload]


def checkpoints(c, job_id):
    """Recorded (step, generation, hex digest, size), newest first."""
    rows = c.psql(f"SELECT step, generation, encode(digest, 'hex'), size_bytes FROM checkpoints "
                  f"WHERE job_id = {job_id} ORDER BY step DESC")
    return [(int(s), int(g), d, int(n)) for s, g, d, n in (r.split("|") for r in rows)]


def blob_path(c, digest):
    return os.path.join(blob_dir(c), "sha256", digest[:2], digest)


def bad_references(c):
    """Recorded digests whose blob is missing, has another size, or does not verify."""
    bad = []
    for row in c.psql("SELECT encode(digest, 'hex'), size_bytes FROM checkpoints"):
        digest, size = row.split("|")
        try:
            with open(blob_path(c, digest), "rb") as f:
                data = f.read()
        except FileNotFoundError:
            bad.append(f"missing {digest}")
            continue
        if len(data) != int(size) or hashlib.sha256(data).hexdigest() != digest:
            bad.append(f"damaged {digest}")
    return bad


def stored_blobs(c):
    """{name: whether the content matches it} for every file under sha256/."""
    out = {}
    for folder, _, names in os.walk(os.path.join(blob_dir(c), "sha256")):
        for name in names:
            with open(os.path.join(folder, name), "rb") as f:
                out[name] = hashlib.sha256(f.read()).hexdigest() == name
    return out


class CheckpointFaultScenarios(Scenarios):

    def assert_completed_like_reference(self, c, job, expected, attempts):
        c.wait_states([job], {"COMPLETED"})
        j = c.job(job)
        self.assertEqual((j["result"], j["attempts"]), (expected, str(attempts)))
        self.assertEqual(bad_references(c), [])

    def crash_and_resume(self, c, fault, skip, resume_step):
        """A worker dies at `fault`; a second one resumes from `resume_step`."""
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        crashed = start_train_worker(c, "crashed", fault=fault, skip=skip)
        self.assertEqual(crashed.wait(timeout=TIMEOUT_S), -signal.SIGKILL)
        self.assertIn(f"fault={fault} firing", c.log("crashed"))
        self.assertEqual(c.job(job)["progress_step"], str(resume_step))
        self.assertEqual(bad_references(c), [])
        start_train_worker(c, "rescuer")
        self.assert_completed_like_reference(c, job, expected, attempts=2)
        self.assertIn(f"resumed from step={resume_step}", c.log("rescuer"))

    @with_cluster
    def test_crash_mid_put(self, c):
        self.crash_and_resume(c, "crash-mid-put", skip=1, resume_step=10)
        # The torn write stayed under tmp/; no final name holds partial data.
        self.assertTrue(all(stored_blobs(c).values()), stored_blobs(c))
        torn = os.listdir(os.path.join(blob_dir(c), "tmp"))
        self.assertEqual(len(torn), 1, torn)

    @with_cluster
    def test_crash_before_commit(self, c):
        self.crash_and_resume(c, "crash-before-commit", skip=1, resume_step=10)

    @with_cluster
    def test_crash_after_commit(self, c):
        self.crash_and_resume(c, "crash-after-commit", skip=1, resume_step=20)

    def wait_stale_commit(self, c, job):
        c.wait_for(lambda: f"rejected checkpoint job={job} generation=1 step=10 status=STALE"
                   in c.log("coordinator"), "the stale checkpoint to be rejected")

    @with_cluster
    def test_stale_checkpoint_after_reassignment(self, c):
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        start_train_worker(c, "paused", fault="pause-before-commit")
        self.wait_paused(c, "paused")

        start_train_worker(c, "rescuer")
        self.assert_completed_like_reference(c, job, expected, attempts=2)
        self.resume(c, "paused")
        self.wait_stale_commit(c, job)
        c.wait_for(lambda: "assignment no longer current" in c.log("paused"), "the task to stop")
        self.assertEqual([r for r in checkpoints(c, job) if r[1] == 1], [])
        self.assertIsNone(c.processes["paused"].poll(), "resumed worker should keep running")

    def lose_worker_after_two_commits(self, c):
        crashed = start_train_worker(c, "crashed", fault="crash-before-commit", skip=2)
        self.assertEqual(crashed.wait(timeout=TIMEOUT_S), -signal.SIGKILL)

    def damage_and_resume(self, c, damage, newest, resume_log):
        """Two checkpoints are committed and the worker dies; `damage` is applied
        to the `newest` most recent blobs before a second worker runs."""
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        self.lose_worker_after_two_commits(c)
        rows = checkpoints(c, job)
        self.assertEqual([r[0] for r in rows], [20, 10])
        for row in rows[:newest]:
            damage(blob_path(c, row[2]))
        start_train_worker(c, "rescuer")
        self.assert_completed_like_reference(c, job, expected, attempts=2)
        for row in rows[:newest]:
            self.assertIn(f"checkpoint step={row[0]} unusable", c.log("rescuer"))
        self.assertIn(resume_log, c.log("rescuer"))

    @with_cluster
    def test_corrupt_checkpoint_falls_back(self, c):
        self.damage_and_resume(c, flip_byte, newest=1, resume_log="resumed from step=10")

    @with_cluster
    def test_both_checkpoints_corrupt_start_from_scratch(self, c):
        self.damage_and_resume(c, flip_byte, newest=2,
                               resume_log="no valid checkpoint; starting from step 0")

    @with_cluster
    def test_missing_checkpoints_start_from_scratch(self, c):
        self.damage_and_resume(c, os.remove, newest=2,
                               resume_log="no valid checkpoint; starting from step 0")

    def saves_fail_for_a_window(self, c, fault, error):
        """Saves 2 and 3 of 5 fail; the job completes on its first attempt."""
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        start_train_worker(c, "w1", fault=fault, skip=1, count=2)
        self.assert_completed_like_reference(c, job, expected, attempts=1)
        log = c.log("w1")
        self.assertIn(f"fault={fault} firing", log)
        for step in (20, 30):
            self.assertRegex(log, f"skipped checkpoint step={step}: .*{error}")
        self.assertIn("skipped_checkpoints=2", log)
        self.assertEqual([r[0] for r in checkpoints(c, job)], [50, 40])
        self.assertEqual(os.listdir(os.path.join(blob_dir(c), "tmp")), [])

    @with_cluster
    def test_disk_full_job_completes(self, c):
        self.saves_fail_for_a_window(c, "disk-full", "No space left on device")

    @with_cluster
    def test_reserve_reached_job_completes(self, c):
        self.saves_fail_for_a_window(c, "reserve-reached", "free space reserve")

    @with_cluster
    def test_second_coordinator_refuses_to_start(self, c):
        start_store_coordinator(c)
        second = subprocess.run(
            [f"{BIN}/epochflow-coordinator", "--listen=127.0.0.1:0", f"--dsn={c.dsn}",
             f"--blob-dir={blob_dir(c)}"], capture_output=True, text=True, timeout=TIMEOUT_S)
        self.assertNotEqual(second.returncode, 0, second.stderr)
        self.assertNotIn("listening on", second.stdout)
        self.assertIn("lock", second.stderr)
        # The first one is unaffected.
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        start_train_worker(c, "w1")
        self.assert_completed_like_reference(c, job, expected, attempts=1)

    @with_cluster
    def test_unusable_worker_exits(self, c):
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        marker = os.path.join(blob_dir(c), "epochflow-blobstore")
        os.rename(marker, marker + ".away")
        unusable = start_train_worker(c, "unusable")
        self.assertEqual(unusable.wait(timeout=TIMEOUT_S), 1)
        self.assertIn("--blob-dir: not a blob store", c.log("unusable"))
        j = c.job(job)
        self.assertEqual((j["state"], j["attempts"]), ("PENDING", "0"))
        os.rename(marker + ".away", marker)
        start_train_worker(c, "w1")
        self.assert_completed_like_reference(c, job, expected, attempts=1)

    @with_cluster
    def test_coordinator_killed_jobs_complete(self, c):
        payload = "task=train;steps=300;state_mib=2;checkpoint_every=10;seed=11"
        start_store_coordinator(c)
        listen = c.address
        expected = reference_result(c, payload)
        ids = c.submit(payload, count=3)
        for name in ("w1", "w2"):
            start_train_worker(c, name)
        c.wait_for(lambda: any(c.job(i)["progress_step"] for i in ids), "a checkpoint")
        c.kill_coordinator()
        self.assertNotEqual(c.psql("SELECT count(*) FROM jobs WHERE state = 'COMPLETED'"), ["3"],
                            "the crash must interrupt work in progress")
        start_store_coordinator(c, listen=listen)
        c.wait_states(ids, {"COMPLETED"})
        self.assertEqual([c.job(i)["result"] for i in ids], [expected] * 3)
        self.assertEqual(bad_references(c), [])

    @with_cluster
    def test_gc_racing_commit_never_leaves_dangling_ref(self, c):
        # A grace far below the supported floor, only to provoke the race.
        c.coordinator_args += ["--blob-gc-interval-ms=10", "--blob-gc-grace-ms=100",
                               "--test-only-allow-short-gc-grace"]
        payload = "task=train;steps=300;state_mib=2;checkpoint_every=5;seed=13"
        start_store_coordinator(c)
        expected = reference_result(c, payload)
        [job] = c.submit(payload)
        start_train_worker(c, "w1", fault="pause-before-commit", skip=1)
        self.wait_paused(c, "w1")
        # Only the first checkpoint is referenced; wait for the other blob to go.
        [(_, _, first, _)] = checkpoints(c, job)
        c.wait_for(lambda: set(stored_blobs(c)) == {first}, "the uncommitted blob to be collected")
        self.resume(c, "w1")

        dangling = []

        def completed():
            # A row can be superseded and its blob collected between the query
            # and the read, so only a digest that is still referenced counts.
            for problem in bad_references(c):
                digest = problem.split()[1]
                if problem in bad_references(c) and c.psql(
                        f"SELECT 1 FROM checkpoints WHERE digest = decode('{digest}', 'hex')"):
                    dangling.append(problem)
            return c.job(job)["state"] == "COMPLETED"

        c.wait_for(completed, "the job to complete")
        self.assertEqual(dangling, [])
        self.assert_completed_like_reference(c, job, expected, attempts=1)
        self.assertRegex(c.log("coordinator"),
                         f"rejected checkpoint job={job} generation=1 step=10: no ")
        self.assertRegex(c.log("coordinator"), "deleted_blobs=[1-9]")

    @with_cluster
    def test_no_checkpoint_over_unresolved_charge(self, c):
        start_store_coordinator(c)
        [job] = c.submit(external("charge-ckpt"))
        start_train_worker(c, "w1", fault="checkpoint-over-charge")
        c.wait_states([job], {"UNKNOWN"})
        self.assertIn(f"fault=checkpoint-over-charge firing job={job} generation=1 "
                      "checkpoint=conflict", c.log("w1"))
        self.assertIn(f"rejected checkpoint job={job} generation=1 step=1 status=CONFLICT",
                      c.log("coordinator"))
        self.assertEqual(checkpoints(c, job), [])
        time.sleep(2 * LEASE_MS / 1000)  # never retried, however long we wait
        j = c.job(job)
        self.assertEqual((j["state"], j["attempts"], j["progress_step"]), ("UNKNOWN", "1", ""))
        self.assertEqual(len(c.provider_charges("charge-ckpt")), 1)


class ProcessCheckpointFaultScenarios(ProcessIsolation, CheckpointFaultScenarios):

    def crash_and_resume(self, c, fault, skip, resume_step):
        """The task dies at `fault`; the worker reports it, and its next task,
        which is not faulted, resumes from `resume_step`."""
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        worker = start_train_worker(c, "w1", fault=fault, skip=skip)
        self.assert_completed_like_reference(c, job, expected, attempts=2)
        self.assertIsNone(worker.poll())
        log = c.log("w1")
        self.assertEqual(log.count(f"fault={fault} firing"), 1)
        self.assertIn(f"job={job} generation=1: task killed by signal 9", log)
        self.assertIn(f"resumed from step={resume_step}", log)
        self.assertEqual(c.trace(job), ["1|w1|REQUEUED", "2|w1|COMPLETED"])

    def kill_paused_task(self, c, name, drain=False):
        """SIGKILLs the task of the paused worker `name` and resumes the worker.
        With `drain` the worker is asked to stop first, so it reports the attempt
        and takes no further job."""
        worker = c.processes[name]
        task = c.task_pid(name)
        if drain:
            worker.terminate()  # pending until the worker is resumed
        os.kill(task, signal.SIGKILL)
        # Exited before the worker looks again, so that nothing the task sent is
        # handled as coming from a live one.
        c.wait_for(lambda: c.process_state(task) == "Z", "the task to exit")
        os.kill(worker.pid, signal.SIGCONT)
        if drain:
            self.assertEqual(worker.wait(timeout=TIMEOUT_S), 0)

    @with_cluster
    def test_task_crash_resumes_from_checkpoint(self, c):
        """The task is killed from outside after its first commit."""
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        worker = start_train_worker(c, "w1", fault="pause-before-commit", skip=1)
        self.wait_paused(c, "w1")
        self.assertEqual([r[0] for r in checkpoints(c, job)], [10])
        self.kill_paused_task(c, "w1")
        self.assert_completed_like_reference(c, job, expected, attempts=2)
        self.assertIsNone(worker.poll())
        self.assertEqual(c.trace(job), ["1|w1|REQUEUED", "2|w1|COMPLETED"])
        log = c.log("w1")
        self.assertIn(f"job={job} generation=1: task killed by signal 9", log)
        self.assertIn("resumed from step=10", log)

    @with_cluster
    def test_commit_buffered_at_task_exit_is_kept(self, c):
        """The commit of step 20 is sent while the worker is stopped, and its
        task dies before the worker reads it."""
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        [job] = c.submit(TRAIN)
        start_train_worker(c, "w1", fault="pause-before-commit", skip=1)
        self.wait_paused(c, "w1")
        task = c.task_pid("w1")
        os.kill(task, signal.SIGCONT)
        # It sends the commit and then sleeps, waiting for the reply.
        time.sleep(0.2)
        c.wait_for(lambda: c.process_state(task) == "S", "the task to wait for the reply")
        self.assertEqual([r[0] for r in checkpoints(c, job)], [10])
        self.kill_paused_task(c, "w1")
        self.assert_completed_like_reference(c, job, expected, attempts=2)
        self.assertEqual(c.trace(job), ["1|w1|REQUEUED", "2|w1|COMPLETED"])
        self.assertIn("resumed from step=20", c.log("w1"))

    @with_cluster
    def test_progress_before_a_task_crash_resets_the_stall_count(self, c):
        start_store_coordinator(c)
        expected = reference_result(c, TRAIN)
        job = int(c.ctl("submit", f"--payload={TRAIN}", "--stall-limit=2").stdout)

        def stalled():
            return c.psql(f"SELECT stalled_attempts FROM jobs WHERE job_id = {job}")

        # No commit, then one commit: without the reset the second crash would
        # reach the limit and fail the job.
        for name, skip, count in (("stalled", 0, "1"), ("progressed", 1, "0")):
            start_train_worker(c, name, fault="pause-before-commit", skip=skip)
            self.wait_paused(c, name)
            self.kill_paused_task(c, name, drain=True)
            self.assertEqual((c.job(job)["state"], stalled()), ("PENDING", [count]))
        start_train_worker(c, "w1")
        self.assert_completed_like_reference(c, job, expected, attempts=3)
        self.assertIn("resumed from step=10", c.log("w1"))

    def lose_worker_after_two_commits(self, c):
        # A dead task would be retried by its own worker at once: lose the
        # whole worker, frozen before its third commit, instead.
        worker = start_train_worker(c, "crashed", fault="pause-before-commit", skip=2)
        self.wait_paused(c, "crashed")
        worker.kill()
        worker.wait(timeout=TIMEOUT_S)

    def wait_stale_commit(self, c, job):
        c.wait_for(lambda: f"rejected checkpoint job={job} generation=1 step=10 status=STALE"
                   in c.log("coordinator")
                   or "CommitCheckpoint not forwarded after lease loss" in c.log("paused"),
                   "the stale checkpoint to be rejected")


def flip_byte(path):
    with open(path, "r+b") as f:
        byte = f.read(1)
        f.seek(0)
        f.write(bytes([byte[0] ^ 0xFF]))


if __name__ == "__main__":
    if not DSN or not BIN or shutil.which("psql") is None:
        print("SKIP: needs EPOCHFLOW_DSN, EPOCHFLOW_BIN and psql")
        sys.exit(77)
    unittest.main(verbosity=2)
