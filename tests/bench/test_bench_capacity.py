#!/usr/bin/env python3
"""Parsing, planning, and aggregation logic of scripts/bench_capacity.py (no
database, no processes)."""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))
import bench_capacity as cap  # noqa: E402
import bench_matrix  # noqa: E402
import epochflow_cluster  # noqa: E402

T = "2026-12-26T12:00:{}Z"


def ts(seconds):
    return cap.parse_ts(T.format(seconds))


def acquired(at, job, worker="w1", generation=1):
    return f"{T.format(at)} worker={worker} acquired job={job} generation={generation} attempt=1"


def reported(at, job, status="ACCEPTED", kind="success", worker="w1", generation=1):
    return (f"{T.format(at)} worker={worker} reported {kind} job={job} "
            f"generation={generation} status={status}")


class LogTest(unittest.TestCase):
    def test_timestamp_has_millisecond_resolution_and_is_utc(self):
        self.assertEqual(cap.parse_ts("1970-01-01T00:00:01.250Z"), 1.25)
        self.assertAlmostEqual(ts("01.500") - ts("00.000"), 1.5)

    def test_lines_are_parsed(self):
        a = cap.parse_log_line(acquired("00.000", 5))
        self.assertEqual((a["event"], a["job"], a["generation"], a["worker"]),
                         ("acquired", 5, 1, "w1"))
        r = cap.parse_log_line(reported("00.100", 5, status="STALE", kind="failure"))
        self.assertEqual((r["event"], r["kind"], r["status"]), ("reported", "failure", "STALE"))
        lost = cap.parse_log_line(
            f"{T.format('00.200')} worker=w1 lease lost job=5 generation=2; result discarded")
        self.assertEqual((lost["event"], lost["job"], lost["generation"]), ("lease_lost", 5, 2))
        self.assertIsNone(cap.parse_log_line(f"{T.format('00.000')} worker=w1 started"))
        self.assertIsNone(cap.parse_log_line("garbage"))

    def test_window_includes_its_start_and_excludes_its_end(self):
        events = cap.parse_worker_log("\n".join(
            [reported("01.999", 1), reported("02.000", 2), reported("09.999", 3),
             reported("10.000", 4), reported("05.000", 5, status="STALE")]))
        stats = cap.log_stats(events, ts("02.000"), ts("10.000"))
        self.assertEqual(stats["completed_in_window"], 2)
        self.assertEqual(stats["rejected_reports"], 1)

    def test_latency_pairs_acquire_and_report_of_the_same_assignment(self):
        events = cap.parse_worker_log("\n".join([
            acquired("01.000", 1),             # before the window, reported inside it
            acquired("02.000", 2), acquired("02.000", 2, generation=2),
            reported("02.010", 1), reported("02.030", 2, generation=2),
            acquired("09.990", 3), reported("10.010", 3),  # reported after the window
            reported("03.000", 9),             # never acquired: not paired
        ]))
        ms = cap.log_stats(events, ts("02.000"), ts("10.000"))["acquired_to_reported_ms"]
        self.assertEqual(ms, {"p50": 30.0, "p95": 1010.0, "p99": 1010.0})

    def test_problem_lines_are_counted_over_the_whole_log(self):
        events = cap.parse_worker_log("\n".join([
            reported("00.000", 1, kind="failure"), reported("00.000", 2, kind="unknown"),
            reported("00.000", 3, status="CONFLICT"),
            f"{T.format('00.000')} worker=w1 lease lost job=4 generation=1; result discarded"]))
        stats = cap.log_stats(events, ts("02.000"), ts("10.000"))
        self.assertEqual((stats["failures"], stats["rejected_reports"], stats["lease_lost"]),
                         (2, 1, 1))
        self.assertEqual(stats["completed_in_window"], 0)
        self.assertEqual(stats["acquired_to_reported_ms"],
                         {"p50": None, "p95": None, "p99": None})

    def test_percentile_is_nearest_rank(self):
        self.assertEqual(cap.percentiles([5, 1, 4, 2, 3]), {"p50": 3, "p95": 5, "p99": 5})


class ProcTest(unittest.TestCase):
    def test_cpu_seconds_from_stat_with_spaces_and_parentheses_in_comm(self):
        fields = ["S"] + ["0"] * 10 + ["250", "150"] + ["0"] * 20  # fields 3..; 14, 15
        line = "123 (a ) (weird) name) " + " ".join(fields)
        self.assertEqual(cap.parse_proc_stat(line, ticks=100), 4.0)

    def test_cgroup_usage(self):
        self.assertEqual(cap.parse_cpu_stat("usage_usec 35703428\nuser_usec 1\n"), 35703428)
        self.assertIsNone(cap.parse_cpu_stat("user_usec 1\n"))


    def test_reaped_children_count_as_cpu_of_the_process(self):
        # A worker running --isolation=process spends most of its CPU in task
        # processes it has reaped: cutime and cstime (fields 16 and 17).
        pid = os.fork()
        if pid == 0:
            start = os.times()
            while os.times().user - start.user < 0.3:
                pass
            os._exit(0)
        os.waitpid(pid, 0)
        with open("/proc/self/stat") as f:
            stat = f.read()
        ticks = os.sysconf("SC_CLK_TCK")
        own = sum(os.times()[:2])
        self.assertGreaterEqual(cap.parse_proc_stat(stat, ticks) - own, 0.2)

    def test_cpu_seconds_include_the_children_fields(self):
        line = "7 (a) S " + " ".join(["0"] * 10) + " 100 50 30 20 0"
        self.assertEqual(cap.parse_proc_stat(line, 100), 2.0)


class BuildTypeTest(unittest.TestCase):
    def test_read_from_the_cmake_cache_above_bin(self):
        with tempfile.TemporaryDirectory() as d:
            os.mkdir(os.path.join(d, "bin"))
            self.assertEqual(bench_matrix.build_type(os.path.join(d, "bin")), "unknown")
            with open(os.path.join(d, "CMakeCache.txt"), "w") as f:
                f.write("FOO:STRING=1\nCMAKE_BUILD_TYPE:STRING=Release\n")
            self.assertEqual(bench_matrix.build_type(os.path.join(d, "bin")), "Release")

    def test_only_release_runs_unless_debug_is_allowed(self):
        bench_matrix.require_release("Release", "rel", allow_debug=False)
        bench_matrix.require_release("Debug", "dev", allow_debug=True)
        for build in ("Debug", "unknown", ""):
            with self.assertRaisesRegex(SystemExit, "dev.*--allow-debug"):
                bench_matrix.require_release(build, "dev", allow_debug=False)


class ConfigTest(unittest.TestCase):
    def test_dsn_keeps_its_spaces_and_memory_means_no_dsn(self):
        self.assertEqual(cap.parse_config("rel=build/bin,host=h port=1 password=p"),
                         ("rel", "build/bin", "host=h port=1 password=p"))
        self.assertEqual(cap.parse_config("mem=build/bin,memory"), ("mem", "build/bin", None))

    def test_dsns_are_redacted_from_the_recorded_command(self):
        argv = ["run", "--config", "a=bin,host=h password=secret", "--config=b=bin,memory",
                "--config=c=bin,password=secret"]
        self.assertEqual(cap.redact_argv(argv),
                         ["run", "--config", "a=bin,$DSN", "--config=b=bin,memory",
                          "--config=c=bin,$DSN"])

    def test_libpq_options_are_merged_into_one_keyword(self):
        build = epochflow_cluster.build_dsn
        self.assertEqual(build("host=h", "s", None), "host=h options='-csearch_path=s'")
        self.assertEqual(build("host=h", "s", "-csynchronous_commit=off"),
                         "host=h options='-csearch_path=s -csynchronous_commit=off'")
        self.assertEqual(build("host=h", None, "-cfoo=bar"), "host=h options='-cfoo=bar'")
        self.assertEqual(build("host=h", None, None), "host=h")
        self.assertIsNone(build(None, None, None))


class PlanTest(unittest.TestCase):
    CONFIGS = [("pg", False), ("mem", True)]
    TASKS = ["echo", "payment", "payment-naive"]

    def plan(self, seed=1):
        return cap.plan(self.CONFIGS, self.TASKS, [1, 2], [4, 1], 3, seed)

    def test_memory_configs_use_one_pool_value_recorded_as_none(self):
        plan = self.plan()
        self.assertEqual(len(plan), 3 * (2 * 2 * 3) + 3 * (2 * 1 * 3))
        self.assertEqual(len(set(plan)), len(plan))
        self.assertEqual({p[3] for p in plan if p[0] == "mem"}, {None})
        self.assertEqual({p[3] for p in plan if p[0] == "pg"}, {1, 4})

    def test_order_is_seeded_with_paired_tasks_adjacent(self):
        plan = self.plan()
        self.assertEqual(plan, self.plan())
        self.assertNotEqual(plan, self.plan(seed=2))
        first = set()
        for i, (c, task, w, p, r) in enumerate(plan):
            if task != "payment":
                continue
            other = (c, "payment-naive", w, p, r)
            j = plan.index(other)
            self.assertEqual(abs(i - j), 1)
            first.add(i < j)
        self.assertEqual(first, {True, False})  # the order within a pair varies

    def test_resume_skips_successful_rows_and_retries_failed_ones(self):
        plan = [("pg", "echo", 1, 1, 1), ("pg", "echo", 2, 1, 1), ("mem", "echo", 1, None, 1)]
        done = [row(), row(workers=2, error="boom"), row(config="mem", pool=None)]
        self.assertEqual(cap.pending(plan, done), [("pg", "echo", 2, 1, 1)])


def row(config="pg", task="echo", workers=1, pool=1, rep=1, tput=100.0, **extra):
    base = {"config": config, "task": task, "workers": workers, "pool": pool, "rep": rep,
            "throughput_jobs_per_s": tput, "backlog_exhausted": False,
            "invariant_violations": 0, "duplicate_ledger_entries": 0, "retries": 0,
            "lease_expirations": 0, "rejected_reports": 0,
            "acquired_to_reported_ms": {"p50": 1.0, "p95": 2.0, "p99": 3.0},
            "cpu_cores": {"coordinator": 0.5, "workers": 0.25, "postgres": None},
            "pg": {"commits_per_wal_sync": 2.0}}
    base.update(extra)
    return base


class AggregateTest(unittest.TestCase):
    def test_exhausted_and_incorrect_runs_are_excluded_from_statistics(self):
        rows = [row(rep=1, tput=10.0), row(rep=2, tput=999.0, backlog_exhausted=True),
                row(rep=3, tput=999.0, invariant_violations=1),
                row(rep=4, tput=999.0, duplicate_ledger_entries=2),
                row(rep=5, tput=30.0, invariant_violations=None, duplicate_ledger_entries=None)]
        self.assertEqual([r["rep"] for r in cap.included(rows)], [1, 5])
        cell = cap.summarize(rows)[("pg", "echo", 1, 1)]
        self.assertEqual((cell["n"], cell["median"], cell["min"], cell["max"]),
                         (2, 20.0, 10.0, 30.0))

    def test_overloaded_runs_are_excluded_from_statistics(self):
        # No chaos: any of these means the system was loaded past its lease.
        rows = [row(rep=1), row(rep=2, retries=1), row(rep=3, lease_expirations=1),
                row(rep=4, rejected_reports=1), row(rep=5, lease_lost=1)]
        self.assertEqual([r["rep"] for r in cap.included(rows)], [1])

    def test_duplicates_are_expected_from_the_naive_mode(self):
        self.assertEqual(len(cap.included([row(task="payment-naive",
                                               duplicate_ledger_entries=2)])), 1)

    def test_paired_ratio_uses_only_complete_included_pairs(self):
        rows = [row(task="payment", rep=1, tput=30.0),
                row(task="payment-naive", rep=1, tput=20.0, duplicate_ledger_entries=3),
                row(task="payment", rep=2, tput=10.0),
                row(task="payment-naive", rep=2, tput=20.0),
                row(task="payment", rep=3, tput=10.0),  # naive missing
                row(task="payment", rep=4, tput=10.0),
                row(task="payment-naive", rep=4, tput=20.0, backlog_exhausted=True)]
        cell = cap.paired(rows)[("pg", 1, 1)]
        self.assertEqual((cell["pairs"], cell["median"], cell["min"], cell["max"]),
                         (2, 1.0, 0.5, 1.5))
        self.assertEqual((cell["duplicates"], cell["naive_duplicates"]), (0, 3))

    def test_report(self):
        rows = [row(rep=1, tput=100.4), row(rep=2, error="timed out"),
                row(task="payment", tput=30.0), row(task="payment-naive", tput=20.0),
                row(workers=2, backlog_exhausted=True,
                    wait_events=[{"state": "active", "wait": "IO:WalSync", "samples": 3},
                                 {"state": "idle", "wait": "Client:ClientRead", "samples": 1}],
                    top_statements=[{"query": "UPDATE jobs\n SET a | b", "calls": 5,
                                     "total_exec_time": 12.0, "mean_exec_time": 2.4}])]
        planned = [["pg", "echo", 1, 1, 1], ["pg", "echo", 1, 1, 2], ["pg", "echo", 2, 1, 1],
                   ["pg", "payment", 1, 1, 1], ["pg", "payment-naive", 1, 1, 1]]
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "raw.jsonl"), "w") as f:
                f.writelines(json.dumps(r) + "\n" for r in rows)
            with open(os.path.join(d, "environment.json"), "w") as f:
                json.dump({"command": "cmd", "git": "abc", "planned": planned,
                           "parameters": {"reps": 2, "warmup_s": 2, "measure_s": 8},
                           "configs": {"pg": {"build_type": "Release", "store": "postgres",
                                              "server_version": "16.15",
                                              "settings": {"fsync": "on"}}}}, f)
            report = cap.render(d)
        for text in ("this machine only", "Release", "fsync=on", "16.15",
                     # planned, complete, failed, incorrect, overloaded, exhausted
                     "| pg | echo | 3 | 2 | 1 | 0 | 0 | 1 |",
                     "| 1 | 100 (n=1) |", "1.50", "IO:WalSync", "75.0%",
                     "UPDATE jobs SET a \\| b", "pg echo workers=2 pool=1 rep=1: backlog"):
            self.assertIn(text, report)



class ThreadChurnTest(unittest.TestCase):
    def test_counts_threads_created_after_the_first_poll_as_a_rate(self):
        churn = cap.thread_churn({"1", "2"}, {"1", "2", "3", "4", "5"}, 2)
        self.assertEqual(churn, {"alive_at_start": 2, "distinct_seen": 5,
                                 "created_per_s_min": 1.5})

    def test_sampling_an_exited_process_reports_no_threads(self):
        churn = cap.sample_threads(2 ** 31 - 1, 0.01)
        self.assertEqual(churn["distinct_seen"], 0)


class HostLoadTest(unittest.TestCase):
    def test_proc_stat_busy_excludes_idle_and_iowait(self):
        hz = os.sysconf("SC_CLK_TCK")
        busy, total = bench_matrix.parse_proc_stat(
            "cpu  100 10 50 1000 40 5 5 2 0 0\ncpu0 1 1 1 1 1 1 1 1 0 0\n")
        self.assertAlmostEqual(busy, 172 / hz)
        self.assertAlmostEqual(total, 1212 / hz)

    def test_other_cores_is_host_minus_measured_components(self):
        self.assertAlmostEqual(cap.other_cores(
            {"host": 5.0, "coordinator": 1.0, "workers": 0.5, "postgres": 2.0}), 1.5)
        self.assertAlmostEqual(cap.other_cores(
            {"host": 2.0, "coordinator": 1.0, "workers": 0.5, "postgres": None}), 0.5)
        self.assertIsNone(cap.other_cores({"host": None, "coordinator": 1.0}))

    def test_a_busy_host_is_flagged_but_not_excluded(self):
        # Amendment 2: the benchmark's own unattributed CPU grows with throughput,
        # so in-window "other" CPU is reported, not used to drop runs.
        busy = row(cpu_cores={"host": 6.0, "coordinator": 1.0, "workers": 1.0, "postgres": 2.0})
        self.assertTrue(cap.contaminated(busy))
        self.assertEqual(cap.exclusion(busy), "")
        busy["cpu_cores"]["host"] = 4.5
        self.assertFalse(cap.contaminated(busy))

    def test_sensitivity_compares_medians_without_flagged_runs(self):
        cores = {"coordinator": 1.0, "workers": 1.0, "postgres": 2.0}
        rows = [row(rep=1, tput=100.0, cpu_cores={**cores, "host": 4.0}),
                row(rep=2, tput=200.0, cpu_cores={**cores, "host": 9.0}),
                row(rep=3, tput=300.0, cpu_cores={**cores, "host": 4.0}),
                row(workers=2, tput=50.0, cpu_cores={**cores, "host": 4.0})]
        self.assertEqual(cap.sensitivity(rows), {
            ("pg", "echo", 1, 1): {"n": 3, "median": 200.0, "n_quiet": 2, "median_quiet": 200.0,
                                   "change": 0.0}})
        rows[2]["cpu_cores"]["host"] = 9.0
        cell = cap.sensitivity(rows)[("pg", "echo", 1, 1)]
        self.assertEqual((cell["n_quiet"], cell["median_quiet"], cell["change"]),
                         (1, 100.0, -0.5))
        rows[0]["cpu_cores"]["host"] = 9.0
        cell = cap.sensitivity(rows)[("pg", "echo", 1, 1)]
        self.assertEqual((cell["n_quiet"], cell["median_quiet"], cell["change"]), (0, None, None))


class CleanupTest(unittest.TestCase):
    """Measurement hygiene around the database (fakes; no database)."""

    def test_checks_refresh_planner_statistics_first(self):
        # The backlog is analyzed while job_attempts is empty; checking with
        # those statistics took 43 s instead of 0.6 s on 40k attempts.
        calls = []

        class FakeCluster:
            def psql(self, sql):
                calls.append(sql)
                return ["0"]

            def violations(self):
                calls.append("checker")
                return []

        checks = cap.database_checks(FakeCluster())
        self.assertEqual(calls[0], "ANALYZE")
        self.assertEqual(calls[-1], "checker")
        self.assertEqual(checks["invariant_violations"], 0)

    def test_a_failed_cleanup_keeps_the_measurement(self):
        class FakeCluster:
            def __init__(self, *args, **kwargs):
                pass

            def close(self):
                raise RuntimeError("DROP SCHEMA timed out")

        saved = (cap.Cluster, cap.measure)
        cap.Cluster, cap.measure = FakeCluster, lambda *args: {"throughput_jobs_per_s": 5.0}
        try:
            class A:
                pg_options, pg_container, diagnose = {}, {}, False
            result = cap.run_one(A(), ("pg", "bin", "dsn"), "echo", 1, 1)
        finally:
            cap.Cluster, cap.measure = saved
        self.assertEqual(result["throughput_jobs_per_s"], 5.0)
        self.assertIn("DROP SCHEMA timed out", result["cleanup_error"])
        self.assertNotIn("error", result)

    def test_error_rows_never_record_a_password(self):
        class FakeCluster:
            def __init__(self, *args, **kwargs):
                raise RuntimeError("psql 'host=h password=s3cret dbname=d' timed out")

        saved = cap.Cluster
        cap.Cluster = FakeCluster
        try:
            class A:
                pg_options, pg_container, diagnose = {}, {}, False
            result = cap.run_one(A(), ("pg", "bin", "dsn"), "echo", 1, 1)
        finally:
            cap.Cluster = saved
        self.assertNotIn("s3cret", result["error"])
        self.assertIn("password=***", result["error"])

    def test_checker_is_cancelled_by_the_server_when_it_times_out(self):
        # Killing psql leaves its backend running and holding locks, which
        # then blocks DROP SCHEMA; a server-side timeout ends both.
        seen = {}

        def fake_run(argv, **kwargs):
            seen.update(kwargs)

            class R:
                returncode, stdout, stderr = 0, "", ""
            return R()

        cluster = epochflow_cluster.Cluster.__new__(epochflow_cluster.Cluster)
        cluster.dsn = "dsn"
        saved = epochflow_cluster.subprocess.run
        epochflow_cluster.subprocess.run = fake_run
        try:
            self.assertEqual(cluster.violations(), [])
        finally:
            epochflow_cluster.subprocess.run = saved
        self.assertIn(f"-c statement_timeout={epochflow_cluster.CHECKER_TIMEOUT_S * 1000}",
                      seen["env"]["PGOPTIONS"])
        self.assertGreater(seen["timeout"], epochflow_cluster.CHECKER_TIMEOUT_S)

if __name__ == "__main__":
    unittest.main()
