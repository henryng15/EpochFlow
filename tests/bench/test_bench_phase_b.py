#!/usr/bin/env python3
"""Plan, resume, parsing, aggregation, and verdict logic of
scripts/bench_phase_b.py (no database, no processes). Every row here is
synthetic."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))
import bench_matrix  # noqa: E402
import bench_phase_b as pb  # noqa: E402

TS = "2026-12-29T12:00:00.{:03d}Z"


def row(experiment, cell, arm, rep=1, **fields):
    base = {"experiment": experiment, "cell": cell, "arm": arm, "rep": rep, "excluded": "",
            "retries": 0, "lease_expirations": 0, "rejected_reports": 0, "lease_lost": 0,
            "wrong_results": 0, "invariant_violations": 0, "duplicate_effects": 0,
            "extra_charges": 0, "dangling": {}, "orphans": 0}
    base.update(fields)
    return base


def passing_row(experiment, cell, arm, rep):
    """A row of a run that meets every criterion."""
    fields = {
        "e-b0": {"throughput_jobs_per_s": 100.0},
        "e-b1": {"recovery_ms": 40.0 if arm == "process" else 1000.0},
        "e-b2a": {"throughput_jobs_per_s": 100.0,
                  "p50_ms": 6.0 if arm == "process" else 2.0},
        "e-b2b": {"throughput_jobs_per_s": 9.9 if arm == "process" else 10.0, "p50_ms": 101.0},
        "e-b2c": {"throughput_jobs_per_s": 1.0, "p50_ms": 1000.0},
        "e-b3": {"fd_after_first": 12, "fd_final": 12, "fd_samples": [12] * 8,
                 "rss_after_first_kib": 9000, "rss_final_kib": 9500, "zombies": 0, "leftovers": 0},
        "e-b4": {"cancel_ms": 100.0, "reclaim_to_reaped_ms": [50.0], "in_flight": "in-flight" in cell},
        "e-b5": {"passed": True, "checks": {"c": True},
                 "overshoot_ms": 20.0 if "allocate" not in cell else None},
        "e-b6": {"passed": True, "checks": {"c": True}, "reclaim_to_reaped_ms": [200.0]},
        "e-b6-chaos": {"reclaim_to_reaped_ms": [300.0], "jobs": 200, "jobs_completed": 200,
                       "jobs_failed": 0, "overcharged_cents": 0,
                       "bench_mode": cell.rsplit("mode=")[-1]},
    }[experiment]
    return row(experiment, cell, arm, rep, **fields)


def passing_data():
    env = {"build_type": {"phase-b": "Release"}, "smoke": False, "database": {"port": "15433"},
           "durability": {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on"},
           "postgres": "16.4 (Debian 16.4-1)", "order_seed": 1, "parameters": {}}
    data = {}
    for e in pb.EXPERIMENTS:
        p = pb.params_for(e, smoke=False)
        planned = pb.plan(e, p)
        data[e] = ({**env, "parameters": p, "planned": planned,
                    **({"baseline_git": "763a000"} if e == "e-b0" else {})},
                   [passing_row(e, *key) for key in planned])
    return data


def verdicts(data):
    return {i: v for i, v, _ in pb.criteria(data)}


class PlanTest(unittest.TestCase):
    def test_seeded_order_is_stable_and_depends_on_the_seed(self):
        for experiment in pb.EXPERIMENTS:
            p = pb.params_for(experiment, smoke=False)
            self.assertEqual(pb.plan(experiment, p, 1), pb.plan(experiment, p, 1), experiment)
            self.assertNotEqual(pb.plan(experiment, p, 1), pb.plan(experiment, p, 2), experiment)

    def test_methodology_run_counts(self):
        counts = {e: len(pb.plan(e, pb.params_for(e, smoke=False))) for e in pb.EXPERIMENTS}
        self.assertEqual(counts, {
            "e-b0": 2 * 2 * 2 * 5, "e-b1": 3 * 2 * 2 * 20, "e-b2a": 2 * 2 * 2 * 5,
            "e-b2b": 2 * 2 * 2 * 5, "e-b2c": 2 * 2 * 2 * 5, "e-b3": 2 * 3, "e-b4": 2 * 4 * 20,
            "e-b5": 4 * 20, "e-b6": len(pb.FAULTS) * 20,
            # Both isolation modes of the Phase 2 matrix: five main cells with
            # seeds 1-20 and the stress cell with seeds 1-3, two bench modes.
            "e-b6-chaos": 2 * 2 * (5 * 20 + 3)})

    def test_methodology_parameters(self):
        full = {e: pb.params_for(e, smoke=False) for e in pb.EXPERIMENTS}
        for e in ("e-b0", "e-b2a", "e-b2b"):
            self.assertEqual((full[e]["workers"], full[e]["pool"], full[e]["warmup_s"],
                              full[e]["measure_s"], full[e]["backlog"]),
                             ([1, 16], 16, 2, 8, 60000), e)
        self.assertEqual((full["e-b0"]["work_ms"], full["e-b2a"]["work_ms"],
                          full["e-b2b"]["work_ms"]), (0, 0, 100))
        self.assertEqual(full["e-b1"]["leases"], [[1000, 100], [10000, 1000]])
        self.assertEqual(full["e-b3"]["jobs"], 10000)
        self.assertEqual(full["e-b5"]["memory_mb"], [256, 1024])

    def test_every_fault_of_the_matrix_has_a_scenario(self):
        self.assertEqual(sorted(pb.SCENARIOS), sorted(pb.FAULTS))

    def test_compared_arms_run_back_to_back(self):
        for experiment in ("e-b0", "e-b1", "e-b2a", "e-b2b", "e-b2c", "e-b3", "e-b6-chaos"):
            planned = pb.plan(experiment, pb.params_for(experiment, smoke=False))
            for i in range(0, len(planned), 2):
                pair = planned[i:i + 2]
                self.assertEqual(len({(c, r) for c, _, r in pair}), 1, pair)
                self.assertEqual(len({a for _, a, _ in pair}), 2, pair)

    def test_resume_skips_finished_runs_and_retries_errored_ones(self):
        planned = [("c", "thread", 1), ("c", "process", 1), ("c", "thread", 2),
                   ("c", "process", 2)]
        done = [row("e-b1", "c", "thread"),
                row("e-b1", "c", "process", excluded="the job finished before the kill"),
                {"cell": "c", "arm": "thread", "rep": 2, "error": "timed out"}]
        self.assertEqual(pb.pending(planned, done),
                         [("c", "thread", 2), ("c", "process", 2)])


class ExclusionTest(unittest.TestCase):
    def test_excluded_runs_keep_a_reason(self):
        self.assertEqual(pb.exclusion(row("e-b2a", "c", "process", backlog_exhausted=True)),
                         "backlog exhausted")
        self.assertIn("without a fault",
                      pb.exclusion(row("e-b2a", "c", "thread", retries=1)))
        self.assertIn("without a fault",
                      pb.exclusion(row("e-b0", "c", "baseline", rejected_reports=1)))
        self.assertIn("before the kill", pb.exclusion(row("e-b1", "c", "thread", killed=False)))

    def test_anomalies_of_process_mode_and_of_fault_runs_stay_in(self):
        self.assertEqual(pb.exclusion(row("e-b2a", "c", "process", retries=3)), "")
        self.assertEqual(pb.exclusion(row("e-b6", "task_kill", "process", retries=1)), "")
        self.assertEqual(pb.exclusion(row("e-b1", "c", "thread", lease_expirations=1,
                                          killed=True)), "")
        self.assertEqual(pb.exclusion({"error": "x"}), "")

    def test_blocking_results(self):
        self.assertEqual(pb.blocking(row("e-b6", "c", "process")), [])
        self.assertEqual(pb.blocking(row("e-b6", "c", "process", orphans=1, extra_charges=1)),
                         ["extra_charges", "orphans"])


class LogTest(unittest.TestCase):
    def test_task_lines(self):
        started = pb.parse_line(TS.format(1) + " worker=w1 task pid=42 started job=3 generation=2")
        self.assertEqual((started["event"], started["pid"], started["job"],
                          started["generation"], started["worker"]),
                         ("task_start", 42, 3, 2, "w1"))
        cancelling = pb.parse_line(TS.format(2) + " worker=w1 task pid=42: cancelling "
                                   "(lease lost); SIGTERM")
        self.assertEqual((cancelling["event"], cancelling["cause"], cancelling["pid"]),
                         ("cancelling", "lease lost", 42))
        end = pb.parse_line(TS.format(9) + " worker=w1 task pid=42 job=3 generation=2: task "
                            "cancelled: timeout (peak RSS 12 MiB, CPU 7 ms, memory limit 256 MiB)")
        self.assertEqual((end["event"], end["how"], end["peak_rss_mib"], end["cpu_ms"]),
                         ("task_end", "task cancelled: timeout", 12, 7))
        self.assertAlmostEqual(end["ts"] - cancelling["ts"], 0.007, places=6)
        self.assertEqual(pb.parse_line(TS.format(1) + " worker=w1 acquired job=3 generation=1 "
                                       "attempt=1")["event"], "acquired")
        self.assertIsNone(pb.parse_line("something else"))

    def test_task_start_is_the_line_before_the_handler_in_each_mode(self):
        events = [{"event": "acquired", "job": 1, "generation": 2, "ts": 5.0},
                  {"event": "task_start", "job": 1, "generation": 2, "ts": 5.5}]
        self.assertEqual(pb.task_start(events, "thread", 1, 2), 5.0)
        self.assertEqual(pb.task_start(events, "process", 1, 2), 5.5)
        self.assertIsNone(pb.task_start(events, "process", 1, 3))

    def test_lease_lost_time_is_the_line_the_fault_logs(self):
        log = "\n".join([
            TS.format(1) + " fault=lose-lease firing job=1 generation=1",
            TS.format(9) + " worker=w1 task pid=4: cancelling (lease lost); SIGTERM"])
        cancel = pb.parse_line(log.splitlines()[1])
        self.assertAlmostEqual(cancel["ts"] - pb.lease_lost_at(log, "lose-lease"), 0.008,
                               places=6)
        self.assertIsNone(pb.lease_lost_at(log, "drop-renewals"))

    def test_orphans_are_found_by_their_parent_marker(self):
        def argv(*args):
            return b"".join(a.encode() + b"\0" for a in args)
        cmdlines = {1: argv("epochflow-task", "--parent-pid=7"),
                    2: argv("epochflow-task", "--parent-pid=70"),
                    3: argv("bash", "-c", "x")}
        self.assertEqual(pb.marked(cmdlines, [7]), [1])


class AggregateTest(unittest.TestCase):
    def test_all_passing_data_meets_every_criterion_and_the_gate(self):
        data = passing_data()
        got = verdicts(data)
        self.assertEqual(sorted(got), sorted(f"AC-B{i}" for i in range(1, 13)))
        for i in range(1, 12):
            self.assertEqual(got[f"AC-B{i}"], "met", (i, pb.criteria(data)))
        self.assertIs(pb.gate(pb.criteria(data)), True)

    def change(self, experiment, predicate, **fields):
        data = passing_data()
        for r in data[experiment][1]:
            if predicate(r):
                r.update(fields)
        return data

    def test_each_threshold(self):
        cases = [
            ("AC-B2", "e-b0", lambda r: r["arm"] == "thread",
             {"throughput_jobs_per_s": 94.0}),
            ("AC-B3", "e-b2b", lambda r: r["arm"] == "process",
             {"throughput_jobs_per_s": 9.4}),
            ("AC-B4", "e-b2a", lambda r: r["arm"] == "process" and r["cell"].endswith("workers=1"),
             {"p50_ms": 12.1}),
            ("AC-B5", "e-b1", lambda r: r["arm"] == "process", {"recovery_ms": 251.0}),
            ("AC-B6", "e-b4", lambda r: "cooperating" in r["cell"], {"cancel_ms": 201.0}),
            ("AC-B6", "e-b4", lambda r: "grandchildren" in r["cell"], {"cancel_ms": 1201.0}),
            ("AC-B6", "e-b4", lambda r: "in-flight" in r["cell"], {"cancel_ms": 1701.0}),
            ("AC-B6", "e-b6", lambda r: True, {"reclaim_to_reaped_ms": [1201.0]}),
            ("AC-B7", "e-b5", lambda r: "spin" in r["cell"], {"overshoot_ms": 1201.0}),
            ("AC-B7", "e-b5", lambda r: "allocate" in r["cell"], {"passed": False}),
            ("AC-B8", "e-b3", lambda r: True, {"fd_final": 17}),
            ("AC-B8", "e-b3", lambda r: True, {"rss_final_kib": 9000 + 21 * 1024}),
            ("AC-B8", "e-b3", lambda r: True, {"zombies": 1}),
            ("AC-B9", "e-b1", lambda r: r["rep"] == 1, {"duplicate_effects": 1}),
            ("AC-B10", "e-b4", lambda r: r["rep"] == 1, {"orphans": 1}),
        ]
        for criterion, experiment, predicate, fields in cases:
            with self.subTest(criterion=criterion, fields=fields):
                data = self.change(experiment, predicate, **fields)
                self.assertEqual(verdicts(data)[criterion], "not met")
                self.assertIs(pb.gate(pb.criteria(data)), criterion not in pb.GATE)

    def test_boundaries_are_met(self):
        data = self.change("e-b1", lambda r: r["arm"] == "process", recovery_ms=250.0)
        for r in data["e-b4"][1]:
            r["cancel_ms"] = (200.0 if "cooperating" in r["cell"]
                              else 1700.0 if "in-flight" in r["cell"] else 1200.0)
        self.assertEqual((verdicts(data)["AC-B5"], verdicts(data)["AC-B6"]), ("met", "met"))

    def test_missing_or_errored_runs_are_inconclusive(self):
        data = passing_data()
        data["e-b2b"][1].pop()
        data["e-b5"][1][0] = {**data["e-b5"][1][0], "error": "boom"}
        got = verdicts(data)
        self.assertEqual((got["AC-B3"], got["AC-B7"], got["AC-B11"]),
                         ("inconclusive", "inconclusive", "not met"))
        self.assertIs(pb.gate(pb.criteria(data)), False)
        del data["e-b1"]
        self.assertEqual(verdicts(data)["AC-B5"], "inconclusive")

    def test_a_violation_counts_even_when_runs_are_missing(self):
        data = self.change("e-b1", lambda r: r["rep"] == 1, orphans=1)
        data["e-b1"][1].pop()
        self.assertEqual(verdicts(data)["AC-B10"], "not met")

    def test_a_rising_descriptor_count_within_the_limit_is_inconclusive(self):
        data = self.change("e-b3", lambda r: True, fd_samples=[12, 12, 12, 12, 13, 13, 14, 14],
                           fd_final=14)
        self.assertEqual(verdicts(data)["AC-B8"], "inconclusive")

    def test_excluded_runs_leave_statistics_but_not_correctness(self):
        data = self.change("e-b2b", lambda r: r["arm"] == "process" and r["rep"] == 1,
                           excluded="backlog exhausted", throughput_jobs_per_s=1.0,
                           wrong_results=1)
        self.assertEqual(verdicts(data)["AC-B3"], "met")
        data = self.change("e-b4", lambda r: r["rep"] == 1, excluded="x", wrong_results=1)
        self.assertEqual(verdicts(data)["AC-B9"], "not met")

    def test_smoke_or_debug_runs_do_not_meet_the_protocol(self):
        for key, value in (("smoke", True), ("build_type", {"phase-b": "Debug"}),
                           ("durability", {"fsync": "off"}), ("database", {"port": "15432"})):
            data = passing_data()
            data["e-b1"][0][key] = value
            self.assertEqual(verdicts(data)["AC-B1"], "not met", key)

    def test_summaries_are_written_from_the_rows(self):
        data = passing_data()
        data["e-b2a"][1][0]["excluded"] = "backlog exhausted"
        data["e-b1"][1][0]["host_flag"] = True
        with tempfile.TemporaryDirectory() as out:
            pb.write_summaries(out, data)
            with open(os.path.join(out, "summary.md")) as f:
                top = f.read()
            with open(os.path.join(out, "e-b2a", "summary.md")) as f:
                cost = f.read()
            for e in pb.EXPERIMENTS:
                self.assertTrue(os.path.getsize(os.path.join(out, e, "summary.md")), e)
        self.assertLess(top.index("| AC-B1 |"), top.index("## Default-mode gate"))
        self.assertIn("zero-work", top)
        self.assertIn("| HB5 |", top)
        self.assertIn("[E-B6-CHAOS](e-b6-chaos/summary.md) | 412 | 412 | 0 | 0 | 0 |", top)
        self.assertIn("backlog exhausted", cost)


class OutcomeTest(unittest.TestCase):
    """A run whose expected outcome never came is a result, not an error that a
    passing retry replaces."""

    def replaced_error(self, explanation=None):
        data = passing_data()
        env, rows = data["e-b4"]
        error = {**rows[0], "error": "psql failed: connection refused", "error_id": "e1"}
        rows.insert(0, error)
        if explanation:
            env["explanations"] = {"e1": explanation}
        return data

    def test_a_replaced_error_without_an_explanation_is_inconclusive(self):
        got = verdicts(self.replaced_error())
        self.assertEqual([got[f"AC-B{i}"] for i in (6, 9, 10, 11)], ["inconclusive"] * 4)
        self.assertEqual(got["AC-B5"], "met")  # another experiment's
        self.assertIs(pb.gate(pb.criteria(self.replaced_error())), False)
        got = verdicts(self.replaced_error("the database container was restarted"))
        self.assertEqual([got[f"AC-B{i}"] for i in (6, 9, 10, 11)], ["met"] * 4)

    def test_replaced_errors_are_shown_in_the_top_summary(self):
        text = pb.summary(self.replaced_error())
        section = text[text.index("## Errored attempts"):text.index("## Experiments")]
        self.assertIn("psql failed: connection refused", section)
        self.assertIn("| e-b4 |", section)

    def test_a_failed_outcome_in_cancellation_is_not_met(self):
        data = passing_data()
        data["e-b4"][1][0].update(passed=False, checks={"outcome": False})
        self.assertEqual(verdicts(data)["AC-B6"], "not met")

    def test_a_timeout_is_recorded_as_a_completed_failed_row(self):
        def never(*_):
            raise pb.Missed("the task to be reaped", 60, "log tail")
        ctx = SimpleNamespace(experiment="e-b4", a=SimpleNamespace(pg_container=None))
        with mock.patch.dict(pb.RUNNERS, {"e-b4": never}):
            got = pb.measured(ctx, "fault=lose-lease,task=cooperating", "process", 1)
        self.assertNotIn("error", got)
        self.assertEqual((got["passed"], got["timed_out"], got["cancel_ms"]), (False, True, 60000))
        self.assertEqual(got["checks"], {"outcome: the task to be reaped": False})
        self.assertEqual(pb.exclusion(row("e-b4", "fault=lose-lease,task=in-flight", "process",
                                          **got)), "")

    def test_a_second_charge_is_counted_and_does_not_block(self):
        with tempfile.TemporaryDirectory() as d:
            log = os.path.join(d, "provider.log")
            os.mkfifo(log)

            def charge(text):
                with open(log, "a") as f:
                    f.write(text)
            first = threading.Thread(target=charge, args=("job-1 first\n",), daemon=True)
            first.start()
            time.sleep(0.1)  # blocked opening the FIFO
            release = pb.ProviderFifo(log)
            release.open()
            second = threading.Thread(target=charge, args=("job-1 second\n",), daemon=True)
            second.start()
            second.join(5)
            self.assertFalse(second.is_alive())
            release.drain(5)
            release.close()
            first.join(5)
            with open(log) as f:
                self.assertEqual(sorted(f.read().split("\n")[:-1]),
                                 ["job-1 first", "job-1 second"])


class InFlightTest(unittest.TestCase):
    CELL = "fault=lose-lease,task=in-flight"

    def data(self, **fields):
        data = passing_data()
        r = next(r for r in data["e-b4"][1] if r["cell"] == self.CELL)
        r.update(fields)
        return data

    def test_a_run_without_a_call_in_flight_is_kept_under_the_no_call_limit(self):
        self.assertEqual(pb.exclusion(row("e-b4", self.CELL, "process", in_flight=False)), "")
        self.assertEqual(verdicts(self.data(in_flight=False, cancel_ms=201.0))["AC-B6"],
                         "not met")
        self.assertEqual(verdicts(self.data(in_flight=False, cancel_ms=200.0))["AC-B6"], "met")
        self.assertEqual(verdicts(self.data(cancel_ms=1700.0))["AC-B6"], "met")

    def test_any_excluded_cancellation_run_is_inconclusive(self):
        data = self.data(excluded="some reason", cancel_ms=5000.0)
        self.assertEqual(verdicts(data)["AC-B6"], "inconclusive")

    def test_a_cell_without_values_is_inconclusive(self):
        data = passing_data()
        for r in data["e-b4"][1]:
            if r["cell"] == self.CELL:
                r["cancel_ms"] = None
        self.assertEqual(verdicts(data)["AC-B6"], "inconclusive")


class LimitFixtureTest(unittest.TestCase):
    TWICE = ["REQUEUED", "FAILED"]

    def test_classification_needs_the_specified_trace_and_end(self):
        def classified(name, trace, state, result="", error=""):
            return pb.classified(name, trace, state, result, error)
        for name, error in (("spin", "task cancelled: timeout"),
                            ("allocate-256", "allocation failed"),
                            ("allocate-1024", "task killed by signal 6 (SIGABRT)")):
            self.assertTrue(classified(name, self.TWICE, "FAILED", error=error), name)
            self.assertFalse(classified(name, ["FAILED"], "FAILED", error=error), name)
            self.assertFalse(classified(name, self.TWICE, "COMPLETED", error=error), name)
        for error in ("task killed by signal 9 (SIGKILL)", "task killed by signal 11 (SIGSEGV)",
                      "task cancelled: timeout"):
            self.assertFalse(classified("allocate-256", self.TWICE, "FAILED", error=error), error)
        self.assertTrue(classified("success-after-timeout", ["COMPLETED"], "COMPLETED",
                                   "finished"))
        self.assertFalse(classified("success-after-timeout", self.TWICE, "COMPLETED", "finished"))


class ExhaustionTest(unittest.TestCase):
    """A chaos job FAILED only because injected faults used up its attempts is
    reported apart from AC-B9 (amendment 2, item 32)."""

    JOB = {"state": "FAILED", "attempts": 3, "max_attempts": 3, "open_external": 0,
           "error": "task killed by signal 9 (SIGKILL)"}
    ATTEMPTS = [("w1", 10.0, 11.5, "LEASE_EXPIRED"), ("w2", 12.0, 12.4, "REQUEUED"),
                ("w3", 13.0, 13.4, "FAILED")]
    EVENTS = [(10.1, "w1", "kill"), (12.3, "w2", "task-kill"), (13.3, "w3", "task-kill")]

    def why(self, job=(), attempts=None, events=None):
        return pb.not_exhaustion({**self.JOB, **dict(job)},
                                 self.ATTEMPTS if attempts is None else attempts,
                                 self.EVENTS if events is None else events, 1.0)

    def test_every_attempt_ended_by_an_injected_fault(self):
        self.assertEqual(self.why(), "")
        expired = [*self.ATTEMPTS[:2], ("w3", 13.0, 15.0, "LEASE_EXPIRED")]
        self.assertEqual(self.why({"error": "lease expired; no attempts left"}, expired,
                                  [*self.EVENTS[:2], (13.3, "w3", "pause")]), "")
        # An acquire in flight when the worker was killed starts just after it.
        self.assertEqual(self.why(events=[(9.99, "w1", "kill"), *self.EVENTS[1:]]), "")

    def test_anything_else_is_not_exhaustion(self):
        for job in ({"attempts": 2}, {"state": "UNKNOWN"}, {"open_external": 1},
                    {"error": "account is closed"}):
            self.assertTrue(self.why(job), job)
        self.assertTrue(self.why(attempts=self.ATTEMPTS[1:]), "a missing attempt")
        for i in range(3):  # an attempt no fault explains
            self.assertTrue(self.why(events=self.EVENTS[:i] + self.EVENTS[i + 1:]), i)
        # A worker kill does not explain a reported failure.
        self.assertTrue(self.why(events=[*self.EVENTS[:2], (13.3, "w3", "kill")]))
        for outcome in ("", "UNKNOWN", "COMPLETED"):
            attempts = [("w1", 10.0, 11.5, outcome), *self.ATTEMPTS[1:]]
            self.assertTrue(self.why(attempts=attempts), outcome)

    def psql(self, sql):
        if "job_attempts" in sql:
            return [f"{w}|{start}|{end}|{outcome}" for w, start, end, outcome in self.ATTEMPTS]
        if "operations" in sql:
            return ["FAILED|3|3|0|task killed by signal 9 (SIGKILL)"]
        return ["7"]

    def test_the_history_is_read_from_the_run_database(self):
        self.assertEqual(pb.failed_jobs(self.psql, self.EVENTS, 1.0), [{"job": 7, "why": ""}])

    def test_an_unreadable_history_is_not_exhaustion_and_says_why(self):
        def broken(sql):
            if "job_attempts" in sql:
                raise AssertionError("psql failed: boom")
            return self.psql(sql)
        [job] = pb.failed_jobs(broken, self.EVENTS, 1.0)
        self.assertIn("history unreadable", job["why"])
        self.assertIn("boom", job["why"])

        def down(sql):
            raise AssertionError("psql failed: down")
        [job] = pb.failed_jobs(down, self.EVENTS, 1.0)
        self.assertIsNone(job["job"])
        self.assertIn("down", job["why"])


class ChaosTest(unittest.TestCase):
    def chaos(self, arm="process", **fields):
        data = passing_data()
        r = next(r for r in data["e-b6-chaos"][1]
                 if r["arm"] == arm and r["bench_mode"] == "epochflow")
        r.update(fields)
        return data, r

    EXHAUSTED = {"jobs_failed": 1, "jobs_completed": 199, "jobs_exhausted": 1,
                 "failed_jobs": [{"job": 7, "why": ""}]}

    def test_an_exhaustion_failure_is_reported_apart_from_ac_b9(self):
        for arm in ("thread", "process"):
            data, r = self.chaos(arm, **self.EXHAUSTED)
            self.assertEqual(verdicts(data)["AC-B9"], "met", arm)
            text = pb.summary(data)
            section = text[text.index("## Chaos jobs failed by attempt exhaustion"):]
            runs = [x for x in data["e-b6-chaos"][1]
                    if (x["arm"], x["cell"]) == (arm, r["cell"])]
            jobs = sum(x["jobs"] for x in runs)
            self.assertIn(f"| {arm} | {r['cell']} | 1 | {jobs} | {100 / jobs:.3f}% |", section)
            self.assertRegex(section, rf"\| {arm} \| all \| 1 \| \d+ \|")

    def test_other_failures_still_count_and_say_why(self):
        for why in ("attempt 1 REQUEUED: no injected fault explains it",
                    "history unreadable: psql failed"):
            data, _ = self.chaos(jobs_failed=1, jobs_completed=199, jobs_exhausted=0,
                                 failed_jobs=[{"job": 7, "why": why}])
            self.assertEqual(verdicts(data)["AC-B9"], "not met", why)
            self.assertIn(why, pb.summary(data))

    def test_exhaustion_excuses_nothing_else(self):
        for fields in ({"overcharged_cents": 100}, {"jobs_completed": 198},
                       {"jobs_failed": 2, "jobs_completed": 198},
                       {"duplicate_effects": 1}, {"invariant_violations": 1}):
            data, _ = self.chaos(**{**self.EXHAUSTED, **fields})
            self.assertEqual(verdicts(data)["AC-B9"], "not met", fields)

    def test_the_phase_2_checks_count(self):
        for fields in ({"jobs_failed": 5}, {"overcharged_cents": 100}, {"jobs_completed": 199}):
            for arm in ("thread", "process"):
                data = passing_data()
                r = next(r for r in data["e-b6-chaos"][1]
                         if r["arm"] == arm and r["bench_mode"] == "epochflow")
                r.update(fields)
                got = verdicts(data)
                self.assertEqual(got["AC-B9"], "not met", (fields, arm))
                hb5 = [h for h in pb.hypotheses(data, pb.criteria(data)) if h[0] == "HB5"]
                self.assertEqual(hb5[0][2], "contradicted", (fields, arm))

    def test_the_naive_mode_is_not_held_to_them(self):
        data = passing_data()
        for r in data["e-b6-chaos"][1]:
            if r["bench_mode"] == "naive":
                r.update(overcharged_cents=100, jobs_failed=1)
        self.assertEqual(verdicts(data)["AC-B9"], "met")


class ChaosReclaimTest(unittest.TestCase):
    def test_the_harness_pause_is_subtracted(self):
        events = [{"event": "task_end", "job": 1, "generation": 1, "worker": "w1", "ts": 12.0},
                  {"event": "task_end", "job": 2, "generation": 1, "worker": "w2", "ts": 12.0}]
        expired = [(1, 1, "10.0"), (2, 1, "10.0")]
        # w1 was paused from 9 to 11.5: 1.5 s of the 2 s after the reclaim.
        chaos = [(9.0, "w1", "pause"), (9.5, "w2", "task-kill"), (12.5, "w1", "pause")]
        freezes = pb.freezes(chaos, [(11.5, "w1"), (13.0, "w1")])
        self.assertEqual(freezes, [("w1", 9.0, 11.5), ("w1", 12.5, 13.0)])
        self.assertEqual(pb.reclaim_to_reaped(expired, events), [2000.0, 2000.0])
        self.assertEqual(pb.reclaim_to_reaped(expired, events, freezes), [500.0, 2000.0])

    def test_it_is_reported_beside_the_criterion_and_not_applied(self):
        data = passing_data()
        for r in data["e-b6-chaos"][1]:
            r.update(reclaim_to_reaped_ms=[1500.0], reclaim_to_reaped_unfrozen_ms=[700.0])
        _, verdict, evidence = next(c for c in pb.criteria(data) if c[0] == "AC-B6")
        self.assertEqual(verdict, "not met")
        self.assertRegex(evidence, r"E-B6 chaos reclaim to reaped max of \d+: 1500\.0 \(<= 1200\)")
        self.assertRegex(evidence, r"reclaim to reaped max of \d+: 200\.0 \(<= 1200\)")
        text = pb.summary(data)
        section = text[text.index("## Reported beside AC-B6"):]
        self.assertRegex(section, r"700\.0 ms \(limit 2200\)")


class ResourceTest(unittest.TestCase):
    def data(self, predicate=lambda r: True, **fields):
        data = passing_data()
        for r in data["e-b3"][1]:
            if predicate(r):
                r.update(fields)
        return data

    def verdict(self, **kwargs):
        return verdicts(self.data(**kwargs))["AC-B8"]

    def test_the_two_modes_must_change_alike(self):
        def process(r):
            return r["arm"] == "process"
        self.assertEqual(self.verdict(predicate=process, fd_final=16), "met")
        data = self.data(predicate=process, fd_final=16)
        for r in data["e-b3"][1]:
            if r["arm"] == "thread":
                r["fd_final"] = 11
        self.assertEqual(verdicts(data)["AC-B8"], "not met")

    def test_too_few_samples_or_a_dead_sampler_is_inconclusive(self):
        self.assertEqual(self.verdict(fd_samples=[]), "inconclusive")
        self.assertEqual(self.verdict(fd_samples=[12] * 7), "inconclusive")
        self.assertEqual(self.verdict(sampler_error="KeyError('x')"), "inconclusive")
        self.assertEqual(self.verdict(sampler_error="KeyError('x')", zombies=1), "not met")

    def test_one_descriptor_more_is_a_running_task_not_a_trend(self):
        self.assertEqual(self.verdict(fd_samples=[12] * 4 + [13] * 4), "met")
        self.assertEqual(self.verdict(fd_samples=[12] * 4 + [14] * 4), "inconclusive")

    def test_a_failed_run_is_not_met(self):
        data = passing_data()
        data["e-b3"][1][0] = row("e-b3", "jobs=10000", data["e-b3"][1][0]["arm"],
                                 data["e-b3"][1][0]["rep"], passed=False,
                                 outcome_failure="timeout")
        self.assertEqual(verdicts(data)["AC-B8"], "not met")

    def test_the_sampler_records_its_death(self):
        def sample():
            raise KeyError("VmRSS")
        sampler = pb.WorkerSampler(sample, interval=0.001)
        sampler.start()
        time.sleep(0.05)
        self.assertEqual(sampler.finish(), [])
        self.assertIn("VmRSS", sampler.error)


class SettingsTest(unittest.TestCase):
    ENV = {"order_seed": 1, "smoke": False, "build_type": {"phase-b": "Release"},
           "database": {"port": "15433"}, "git": "abc1234", "durability": {"fsync": "on"},
           "binaries": {"phase-b": {"epochflow-worker": "aa"}}, "postgres": "16.4",
           "parameters": {"reps": 5}, "command": "first", "kernel": "6.1"}

    def test_protocol_needs_the_server_seed_and_baseline(self):
        for experiment, key, value in (("e-b1", "postgres", "15.8"), ("e-b1", "order_seed", 2),
                                       ("e-b0", "baseline_git", "9fa374a")):
            data = passing_data()
            data[experiment][0][key] = value
            self.assertEqual(verdicts(data)["AC-B1"], "not met", key)

    def test_fewer_runs_than_the_methodology_are_not_all_accounted_for(self):
        data = passing_data()
        env, rows = data["e-b1"]
        env["planned"] = [k for k in env["planned"] if k[2] <= 2]
        data["e-b1"] = (env, [r for r in rows if r["rep"] <= 2])
        self.assertEqual(verdicts(data)["AC-B11"], "not met")

    def test_a_resume_with_other_code_or_settings_is_refused(self):
        for key, value in (("git", "def5678"), ("durability", {"fsync": "off"}),
                           ("binaries", {"phase-b": {"epochflow-worker": "bb"}}),
                           ("postgres", "17.0"), ("bench_settings", {"lease_ms": 2000})):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as out:
                pb.record_environment(out, self.ENV, [("c", "thread", 1)])
                with self.assertRaisesRegex(SystemExit, key):
                    pb.record_environment(out, {**self.ENV, key: value}, [("c", "thread", 1)])

    def test_a_resume_keeps_the_first_environment_and_records_what_changed(self):
        with tempfile.TemporaryDirectory() as out:
            pb.record_environment(out, self.ENV, [("c", "thread", 1)])
            pb.record_environment(out, {**self.ENV, "kernel": "6.2", "command": "second"},
                                  [("c", "thread", 2)])
            with open(os.path.join(out, "environment.json")) as f:
                got = json.load(f)
        self.assertEqual((got["kernel"], got["command"]), ("6.1", "first"))
        self.assertEqual(got["revisions"][-1]["changed"], {"kernel": "6.2"})
        self.assertEqual(got["planned"], [["c", "thread", 1], ["c", "thread", 2]])

    def test_repetitions_and_seed_are_fixed_outside_smoke(self):
        for reps, seed in ((2, 1), (None, 7)):
            with self.assertRaises(SystemExit):
                pb.check_design(SimpleNamespace(smoke=False, reps=reps, order_seed=seed))
            pb.check_design(SimpleNamespace(smoke=True, reps=reps, order_seed=seed))
        pb.check_design(SimpleNamespace(smoke=False, reps=None, order_seed=1))

    def test_the_chaos_settings_are_recorded(self):
        got = pb.bench_settings()
        self.assertEqual((got["lease_ms"], got["kill_ratio"], got["chaos_interval_ms"]),
                         (1000, 0.6, 500))
        self.assertEqual(got["task_kill_ratio"], 0.25)  # not given: bench.py's default


class TornLineTest(unittest.TestCase):
    def write(self, directory, text):
        path = os.path.join(directory, "raw.jsonl")
        with open(path, "w") as f:
            f.write(text)
        return path

    def test_a_torn_last_line_does_not_block_loading(self):
        with tempfile.TemporaryDirectory() as d:
            path = self.write(d, '{"a": 1}\n{"a": 2')
            self.assertEqual(bench_matrix.load_rows(path), [{"a": 1}])
            with self.assertRaises(ValueError):
                bench_matrix.load_rows(self.write(d, '{"a": \n{"a": 2}\n'))

    def test_it_is_set_aside_before_more_rows_are_appended(self):
        with tempfile.TemporaryDirectory() as d:
            path = self.write(d, '{"a": 1}\n{"a": 2')
            pb.repair_raw(path)
            pb.append_row(path, {"a": 3})
            self.assertEqual(bench_matrix.load_rows(path), [{"a": 1}, {"a": 3}])
            self.assertEqual(pb.torn_lines(path), ['{"a": 2'])

    def test_it_is_flagged_until_explained(self):
        data = passing_data()
        data["e-b4"][0]["torn"] = ['{"experiment": "e-b4", "ce']
        self.assertEqual(verdicts(data)["AC-B6"], "inconclusive")
        self.assertIn("torn line 1", pb.summary(data))
        data["e-b4"][0]["explanations"] = {"torn line 1": "the host was rebooted"}
        self.assertEqual(verdicts(data)["AC-B6"], "met")


class RunCleanupTest(unittest.TestCase):
    def test_marked_processes_left_behind_are_killed(self):
        script = "import time; time.sleep(30)"
        child = subprocess.Popen([sys.executable, "-c", script, "--parent-pid=999999999"])
        try:
            deadline = time.monotonic() + 5
            while not pb.marked(pb.proc_cmdlines(), [999999999]) and time.monotonic() < deadline:
                time.sleep(0.01)
            pb.kill_marked([999999999])
            self.assertEqual(child.wait(5), -signal.SIGKILL)
        finally:
            child.kill()

    def test_a_run_that_samples_artifacts_starts_the_sampler(self):
        for sample, calls in ((True, 1), (False, 0)):
            run = pb.Run.__new__(pb.Run)
            run.cluster, run.sampler, run.sample = mock.Mock(), mock.Mock(), sample
            run.__enter__()
            self.assertEqual(run.sampler.start.call_count, calls)


class EstimateTest(unittest.TestCase):
    def test_every_experiment_has_a_run_count_and_a_duration(self):
        for e in pb.EXPERIMENTS:
            p = pb.params_for(e, smoke=False)
            runs, seconds = pb.estimate(e, p)
            self.assertEqual(runs, len(pb.plan(e, p)), e)
            self.assertGreater(seconds, runs, e)


if __name__ == "__main__":
    unittest.main()
