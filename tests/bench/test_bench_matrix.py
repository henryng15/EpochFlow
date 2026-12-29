#!/usr/bin/env python3
"""Aggregation and resume logic of scripts/bench_matrix.py (no database)."""

import argparse
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))
import bench  # noqa: E402
import bench_matrix  # noqa: E402
from epochflow_cluster import Cluster  # noqa: E402


def row(seed, mode, workers=3, jobs=200, **metrics):
    base = {"seed": seed, "mode": mode, "workers": workers, "jobs": jobs,
            "jobs_completed": jobs, "throughput_jobs_per_s": 10.0, "recovery_samples_s": [],
            "retries": 0, "stale_requests_rejected": 0, "effects_deduplicated": 0,
            "duplicate_ledger_entries": 0, "overcharged_cents": 0, "invariant_violations": 0}
    base.update(metrics)
    return base


def chaos_args(*extra):
    return bench.build_parser().parse_args(["--bin", "b", "--dsn", "d", *extra])


class ChaosTest(unittest.TestCase):
    def test_process_mode_adds_task_kills_to_the_same_schedule(self):
        thread = bench.chaos_schedule(chaos_args(), random.Random(1))
        process = bench.chaos_schedule(chaos_args("--isolation=process"), random.Random(1))
        self.assertEqual({a for _, a, _ in thread}, {"kill", "pause"})
        self.assertEqual({a for _, a, _ in process}, {"kill", "pause", "task-kill"})
        # Same instants and victims: only the actions differ.
        self.assertEqual([(d, w) for d, _, w in thread], [(d, w) for d, _, w in process])

    def test_pause_stops_the_worker_and_its_task_group(self):
        # A "worker" whose "task" leads its own group and has a child in it.
        script = ("import subprocess, sys, time; "
                  "subprocess.Popen([sys.executable, '-c', 'import subprocess, sys, time; "
                  "subprocess.Popen([\"sleep\", \"60\"]); time.sleep(60)'], "
                  "process_group=0); time.sleep(60)")
        worker = subprocess.Popen([sys.executable, "-c", script])
        cluster = Cluster(".", None)
        cluster.processes["w1"] = worker
        group = []

        def members():
            task = cluster.task_pid("w1")
            group[:] = cluster.group_members(task) if task else []
            return len(group) == 2

        try:
            cluster.wait_for(members, "the task and its child")
            chaos = bench.Chaos(cluster, chaos_args("--isolation=process"), [])
            chaos.pause("w1")
            states = lambda: {cluster.process_state(p) for p in [worker.pid, *group]}
            cluster.wait_for(lambda: states() == {"T"}, "everything to stop")
            chaos.resume_due(everything=True)
            cluster.wait_for(lambda: "T" not in states(), "everything to resume")
        finally:
            for pid in group:
                os.kill(pid, signal.SIGKILL)
            worker.kill()
            worker.wait()
            cluster.close()


# A "worker" that starts a "task" leading its own group, with a child in it.
FAKE_WORKER = ("import subprocess, sys, time; "
               "subprocess.Popen([sys.executable, '-c', 'import subprocess, sys, time; "
               "subprocess.Popen([\"sleep\", \"60\"]); time.sleep(60)'], "
               "process_group=0); time.sleep(60)")


def process_chaos(cluster, schedule=()):
    return bench.Chaos(cluster, chaos_args("--isolation=process"), list(schedule))


class ChaosEventTest(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster(".", None)
        self.addCleanup(self.cluster.close)
        self.cluster.processes["w1"] = self.spawn("-c", "import time; time.sleep(60)")

    def spawn(self, *args):
        proc = subprocess.Popen([sys.executable, *args])
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        return proc

    def test_an_event_is_timed_before_its_action(self):
        chaos = process_chaos(self.cluster, [(0, "pause", "w1")])
        acted = []

        def pause(name):
            time.sleep(0.02)
            acted.append(time.time() - 0.02)
            return True

        chaos.pause = pause
        chaos.run()
        [(at, name, action)] = chaos.events
        self.assertLessEqual(at, acted[0])
        self.assertEqual((name, action), ("w1", "pause"))

    def test_an_action_not_applied_is_not_an_event(self):
        chaos = process_chaos(self.cluster, [(0, "pause", "w1"), (0, "task-kill", "w1")])
        chaos.pause = lambda name: False
        chaos.run()  # the "worker" has no task to kill
        self.assertEqual(chaos.events, [])

    def test_a_worker_that_exited_by_itself_is_not_paused(self):
        worker = self.cluster.processes["w1"] = self.spawn("-c", "pass")
        os.waitid(os.P_PID, worker.pid, os.WEXITED | os.WNOWAIT)  # exited, not reaped
        chaos = process_chaos(self.cluster)
        self.assertFalse(chaos.pause("w1"))
        self.assertEqual(chaos.paused, {})
        self.assertIsNone(self.cluster.task_pid("w1"))  # reaped by now
        self.assertFalse(chaos.kill_task("w1"))

    def test_a_chaos_thread_that_died_fails_the_run(self):
        chaos = process_chaos(self.cluster, [(0, "pause", "w1")])
        chaos.pause = mock.Mock(side_effect=FileNotFoundError("gone"))
        with mock.patch("threading.excepthook"):
            chaos.start()
            chaos.join()
        with self.assertRaisesRegex(RuntimeError, "chaos.*gone"):
            chaos.finish()

    def test_only_a_task_that_runs_a_job_and_is_alive_is_killed(self):
        self.cluster.processes["w1"] = self.spawn("-c", FAKE_WORKER)
        self.cluster.wait_for(lambda: self.cluster.task_pid("w1"), "the task")
        task = self.cluster.task_pid("w1")
        self.cluster.wait_for(lambda: len(self.cluster.group_members(task)) == 2, "its child")
        [child] = set(self.cluster.group_members(task)) - {task}
        self.addCleanup(os.kill, child, signal.SIGKILL)
        chaos = process_chaos(self.cluster)
        with self.cluster.open("w1.log", "w") as log:
            log.write("worker=w1 starting\n")
        self.assertFalse(chaos.kill_task("w1"))  # no job yet: the self-check, say
        with self.cluster.open("w1.log", "a") as log:
            log.write(f"worker=w1 task pid={task} started job=1 generation=1\n")
        self.assertTrue(chaos.kill_task("w1"))
        # The "worker" never reaps it: a zombie takes a signal but is no hit.
        self.cluster.wait_for(lambda: self.cluster.process_state(task) == "Z", "it to die")
        self.assertFalse(chaos.kill_task("w1"))


class BenchInterfaceTest(unittest.TestCase):
    def test_task_kill_ratio_is_a_ratio_and_needs_process_isolation(self):
        for bad in ("-0.1", "1.5", "nan"):
            with self.assertRaises(SystemExit), mock.patch("sys.stderr"):
                chaos_args("--isolation=process", f"--task-kill-ratio={bad}")
        with self.assertRaisesRegex(ValueError, "--isolation=process"):
            bench.check_task_kill_ratio(chaos_args("--task-kill-ratio=0.5"))
        for good in (["--isolation=process", "--task-kill-ratio=1"], []):
            bench.check_task_kill_ratio(chaos_args(*good))
        always = chaos_args("--isolation=process", "--task-kill-ratio=1")
        self.assertEqual({a for _, a, _ in bench.chaos_schedule(always, random.Random(1))},
                         {"task-kill"})

    def test_process_isolation_keeps_the_cluster_worker_arguments(self):
        cluster = mock.Mock(worker_args=["--x"])
        cluster.start_coordinator.side_effect = OSError("stop here")
        cluster.logs.return_value = ""
        with mock.patch.object(bench, "Cluster", return_value=cluster):
            with self.assertRaises(RuntimeError):
                bench.run(chaos_args("--isolation=process"), "epochflow", 1)
        self.assertEqual(cluster.worker_args, ["--x", "--isolation=process"])

    def run_matrix(self, out, *extra):
        """`bench_matrix.py run` for one seed with the runs themselves faked."""
        seen = []

        def run(args, mode, seed):
            seen.append(args)
            return {"throughput_jobs_per_s": 1, "duplicate_ledger_entries": 0,
                    "invariant_violations": 0}

        argv = ["bench_matrix.py", "run", "--bin=b", "--dsn=d", f"--out={out}", "--seeds=1",
                "--workers=1", "--jobs=1", "--allow-debug", *extra]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(bench, "run", run), \
                mock.patch.object(bench_matrix, "wait_for_memory"), \
                mock.patch.object(bench_matrix, "wait_for_quiet_host", return_value=0.0), \
                mock.patch.object(bench_matrix, "environment", return_value={
                    "command": "c", "git": "g", "started_at": "t"}), \
                mock.patch("sys.stdout"):
            bench_matrix.main()
        with open(os.path.join(out, "raw.jsonl")) as f:
            return seen, [json.loads(line) for line in f]

    def test_matrix_rows_name_their_isolation_and_pass_the_ratio_on(self):
        with tempfile.TemporaryDirectory() as out:
            seen, rows = self.run_matrix(out, "--isolation=process", "--task-kill-ratio=0.5")
            self.assertEqual({a.task_kill_ratio for a in seen}, {0.5})
            self.assertEqual({r["isolation"] for r in rows}, {"process"})
        with tempfile.TemporaryDirectory() as out:
            seen, rows = self.run_matrix(out)
            self.assertEqual({r["isolation"] for r in rows}, {"thread"})
        with tempfile.TemporaryDirectory() as out:
            with self.assertRaises(SystemExit):
                self.run_matrix(out, "--task-kill-ratio=0.5")


class PlanTest(unittest.TestCase):
    def test_plan_covers_every_cell_and_mode_seed_by_seed(self):
        plan = bench_matrix.plan(seeds=[1, 2], workers=[1, 3], jobs=[200])
        self.assertEqual(len(plan), 2 * 2 * 1 * 2)
        self.assertEqual(plan[0], (1, 1, 200, "epochflow"))
        self.assertEqual(plan[1], (1, 1, 200, "naive"))  # pairs run back to back
        self.assertEqual({p[0] for p in plan[:4]}, {1})  # one seed at a time

    def test_runs_already_recorded_are_skipped(self):
        plan = bench_matrix.plan(seeds=[1, 2], workers=[3], jobs=[200])
        done = [row(1, "epochflow"), row(1, "naive")]
        self.assertEqual(bench_matrix.pending(plan, done),
                         [(2, 3, 200, "epochflow"), (2, 3, 200, "naive")])

    def test_failed_runs_are_retried_on_resume(self):
        plan = bench_matrix.plan(seeds=[1], workers=[3], jobs=[200])
        done = [row(1, "epochflow"), {**row(1, "naive"), "error": "timed out"}]
        self.assertEqual(bench_matrix.pending(plan, done), [(1, 3, 200, "naive")])


class DesignTest(unittest.TestCase):
    DESIGN = {"main": {"seeds": [1, 2], "cells": [[1, 200], [3, 200]]},
              "stress": [{"workers": 1, "jobs": 1000, "seeds": [1]}]}

    def test_excluded_cell_runs_only_as_a_stress_test(self):
        design = bench_matrix.design(seeds=[1, 2], workers=[1, 3], jobs=[200, 1000],
                                     exclude=[(1, 1000)], stress=[(1, 1000, [1])])
        self.assertEqual(design["main"]["cells"], [[1, 200], [3, 200], [3, 1000]])
        planned = bench_matrix.plan_design(design)
        self.assertEqual(len(planned), (2 * 3 + 1) * 2)
        stress = [p for p in planned if (p[1], p[2]) == (1, 1000)]
        self.assertEqual(stress, [(1, 1, 1000, "epochflow"), (1, 1, 1000, "naive")])

    def test_coverage_reports_every_planned_cell_and_runs_outside_the_design(self):
        rows = [row(1, m, workers=1) for m in ("epochflow", "naive")]
        rows += [row(1, "epochflow", workers=3), {**row(1, "naive", workers=3), "error": "x"}]
        rows += [row(5, m, workers=1, jobs=1000) for m in ("epochflow", "naive")]  # seed 5
        cov = {(c["group"], c["workers"], c["jobs"]): c
               for c in bench_matrix.coverage(self.DESIGN, rows)}
        self.assertEqual(cov[("main", 1, 200)]["complete_pairs"], 1)
        self.assertEqual(cov[("main", 1, 200)]["planned_pairs"], 2)
        self.assertEqual(cov[("main", 3, 200)]["complete_pairs"], 0)
        self.assertEqual(cov[("main", 3, 200)]["failed_runs"], 1)
        self.assertEqual(cov[("stress", 1, 1000)]["complete_pairs"], 0)
        self.assertEqual(cov[("outside design", 1, 1000)]["runs"], 2)

    def test_stress_rows_never_enter_the_main_statistics(self):
        rows = [row(1, "epochflow", workers=1, jobs=1000, throughput_jobs_per_s=1.0),
                row(1, "epochflow", workers=1, throughput_jobs_per_s=9.0)]
        main = bench_matrix.summarize(bench_matrix.select(rows, self.DESIGN, "main"))
        self.assertEqual(list(main), [(1, 200, "epochflow")])
        stress = bench_matrix.select(rows, self.DESIGN, "stress")
        self.assertEqual([r["jobs"] for r in stress], [1000])

    def test_paired_comparison_uses_only_complete_pairs(self):
        rows = [row(1, "epochflow", throughput_jobs_per_s=30.0),
                row(1, "naive", throughput_jobs_per_s=20.0, duplicate_ledger_entries=3),
                row(2, "epochflow", throughput_jobs_per_s=10.0)]  # naive missing
        pairs = bench_matrix.paired(rows)[(3, 200)]
        self.assertEqual(pairs["pairs"], 1)
        self.assertEqual(pairs["throughput_ratio"]["median"], 1.5)
        self.assertEqual(pairs["naive_duplicates_total"], 3)
        self.assertEqual(pairs["epochflow_duplicates_total"], 0)


class BuildGuardTest(unittest.TestCase):
    def run_args(self, d, allow_debug):
        os.makedirs(os.path.join(d, "bin"))
        with open(os.path.join(d, "CMakeCache.txt"), "w") as f:
            f.write("CMAKE_BUILD_TYPE:STRING=Debug\n")
        return argparse.Namespace(bin=os.path.join(d, "bin"), allow_debug=allow_debug,
                                  out=os.path.join(d, "out"))

    def test_debug_build_is_refused_before_anything_is_written(self):
        with tempfile.TemporaryDirectory() as d:
            args = self.run_args(d, allow_debug=False)
            with self.assertRaisesRegex(SystemExit, "Debug.*--allow-debug"):
                bench_matrix.cmd_run(args)
            self.assertFalse(os.path.exists(args.out))

    def test_report_states_build_type_and_durability_settings(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "environment.json"), "w") as f:
                json.dump({"build_type": "Release", "durability": {"fsync": "on"},
                           "design": {"main": {"seeds": [1], "cells": []}, "stress": []}}, f)
            report = bench_matrix.render(d)
        self.assertIn("Build type: Release", report)
        self.assertIn("fsync=on", report)


class RedactionTest(unittest.TestCase):
    """The recorded command must not claim a database it did not use (E5 was
    recorded as the tmpfs test database while it ran on the bench database)."""

    def test_dsn_is_redacted_without_naming_a_database(self):
        saved = sys.argv
        try:
            for argv in (["x", "--dsn", "host=h password=secret"],
                         ["x", "--dsn=host=h password=secret"]):
                sys.argv = argv
                self.assertEqual(bench_matrix._redacted_argv(), ["--dsn=$DSN"])
        finally:
            sys.argv = saved

    def test_database_identity_keeps_host_port_and_name_only(self):
        self.assertEqual(
            bench_matrix.database_identity(
                "host=127.0.0.1 port=15433 user=epochflow password=epochflow dbname=epochflow_bench"),
            {"host": "127.0.0.1", "port": "15433", "dbname": "epochflow_bench"})
        self.assertEqual(bench_matrix.database_identity("dbname=x"), {"dbname": "x"})


class SummarizeTest(unittest.TestCase):
    def test_statistics_per_cell_and_mode(self):
        rows = [row(s, "epochflow", throughput_jobs_per_s=t, recovery_samples_s=r)
                for s, t, r in [(1, 10.0, [1.0, 2.0]), (2, 20.0, [3.0]), (3, 30.0, [])]]
        rows += [row(1, "naive", duplicate_ledger_entries=4, overcharged_cents=400)]
        summary = bench_matrix.summarize(rows)

        e = summary[(3, 200, "epochflow")]
        self.assertEqual(e["runs"], 3)
        self.assertEqual(e["metrics"]["throughput_jobs_per_s"],
                         {"median": 20.0, "p95": 30.0, "min": 10.0, "max": 30.0})
        # Recovery latency pools every sample of every run.
        self.assertEqual(e["metrics"]["recovery_latency_s"],
                         {"median": 2.0, "p95": 3.0, "min": 1.0, "max": 3.0})
        n = summary[(3, 200, "naive")]
        self.assertEqual(n["metrics"]["duplicate_ledger_entries"]["max"], 4)
        self.assertEqual(n["runs_with_duplicates"], 1)
        self.assertEqual(e["runs_with_duplicates"], 0)

    def test_incomplete_jobs_and_failed_runs_are_counted(self):
        rows = [row(1, "epochflow", jobs_completed=198), {**row(2, "epochflow"), "error": "x"}]
        e = bench_matrix.summarize(rows)[(3, 200, "epochflow")]
        self.assertEqual(e["runs"], 1)
        self.assertEqual(e["failed_runs"], 1)
        self.assertEqual(e["metrics"]["incomplete_jobs"]["max"], 2)

    def test_markdown_report_states_environment_and_command(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "raw.jsonl"), "w") as f:
                for r in (row(1, "epochflow"), row(1, "naive", duplicate_ledger_entries=2)):
                    f.write(json.dumps(r) + "\n")
                f.write(json.dumps(row(2, "epochflow", workers=1, jobs=1000)) + "\n")
            with open(os.path.join(d, "environment.json"), "w") as f:
                json.dump({"command": "scripts/bench_matrix.py run ...", "postgres": "16.4",
                           "cpu": "test cpu", "os": "Linux", "git": "abc123",
                           "settings": {"lease_ms": 1000},
                           "design": {"main": {"seeds": [1], "cells": [[3, 200]]},
                                      "stress": [{"workers": 1, "jobs": 1000, "seeds": [2]}]},
                           "revisions": [{"at": "t0", "command": "first ..."}]}, f)
            report = bench_matrix.render(d)
        for text in ("scripts/bench_matrix.py run ...", "16.4", "test cpu", "abc123",
                     "| 3 | 200 | epochflow |", "lease_ms", "first ...", "## Coverage",
                     "## Single-worker stress test", "## Limitations"):
            self.assertIn(text, report)
        main, stress = report.split("## Single-worker stress test")
        self.assertNotIn("| 1 | 1000 |", main.split("## Coverage")[1].split("## Correctness")[1])
        self.assertIn("| 2 | epochflow |", stress)

    def test_count_medians_are_not_shown_as_measurements(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "raw.jsonl"), "w") as f:
                for seed, retries in ((1, 2), (2, 3)):
                    for mode in ("epochflow", "naive"):
                        f.write(json.dumps(row(seed, mode, retries=retries)) + "\n")
            with open(os.path.join(d, "environment.json"), "w") as f:
                json.dump({"design": {"main": {"seeds": [1, 2], "cells": [[3, 200]]},
                                      "stress": []}}, f)
            report = bench_matrix.render(d)
        retries = report.split("### Retries")[1].split("###")[0]
        self.assertIn("| 3 | 200 | epochflow | 2.5 | 3 | 2 | 3 |", retries)
        dedup = report.split("### Effects deduplicated")[1].split("###")[0]
        self.assertIn("| 3 | 200 | epochflow | 0 | 0 | 0 | 0 |", dedup)
        throughput = report.split("### Throughput")[1].split("###")[0]
        self.assertIn("| 3 | 200 | epochflow | 10.00 | 10.00 | 10.00 | 10.00 |", throughput)


if __name__ == "__main__":
    unittest.main()
