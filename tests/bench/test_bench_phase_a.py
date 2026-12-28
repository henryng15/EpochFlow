#!/usr/bin/env python3
"""Plan, resume, parsing, and verdict logic of scripts/bench_phase_a.py (no
database, no processes)."""

import hashlib
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))
import bench_phase_a as pa  # noqa: E402

TS = "2026-12-27T12:00:00.000Z"


def row(experiment, cell, arm, rep=1, **fields):
    base = {"experiment": experiment, "cell": cell, "arm": arm, "rep": rep, "excluded": "",
            "retries": 0, "lease_expirations": 0, "digest_mismatches": 0,
            "invariant_violations": 0, "duplicate_effects": 0, "dangling": {}}
    base.update(fields)
    return base


class PlanTest(unittest.TestCase):
    def test_seeded_order_is_stable_and_depends_on_the_seed(self):
        for experiment in pa.EXPERIMENTS:
            p = pa.params_for(experiment, smoke=False)
            self.assertEqual(pa.plan(experiment, p, 1), pa.plan(experiment, p, 1))
            self.assertNotEqual(pa.plan(experiment, p, 1), pa.plan(experiment, p, 2))

    def test_methodology_run_counts(self):
        counts = {e: len(pa.plan(e, pa.params_for(e, smoke=False))) for e in pa.EXPERIMENTS}
        self.assertEqual(counts, {"e-a0": 2 * 2 * 5, "e-a1": 4 * 4 * 5, "e-a2": 2 * 2 * 20,
                                  "e-a3": 2 * 3 * 10, "e-a4": len(pa.FAULTS) * 20})

    def test_compared_arms_run_back_to_back(self):
        for experiment, arms in (("e-a0", 2), ("e-a1", 4), ("e-a2", 2), ("e-a3", 3)):
            planned = pa.plan(experiment, pa.params_for(experiment, smoke=False))
            for i in range(0, len(planned), arms):
                unit = planned[i:i + arms]
                self.assertEqual(len({(c, r) for c, _, r in unit}), 1, unit)
                self.assertEqual(len({a for _, a, _ in unit}), arms, unit)

    def test_resume_skips_finished_runs_and_retries_errored_ones(self):
        planned = [("c", "off", 1), ("c", "on", 1), ("c", "off", 2), ("c", "on", 2)]
        done = [row("e-a2", "c", "off"),
                row("e-a2", "c", "on", excluded="the job finished before the kill"),
                {"cell": "c", "arm": "off", "rep": 2, "error": "timed out"}]
        self.assertEqual(pa.pending(planned, done), [("c", "off", 2), ("c", "on", 2)])


class ClassificationTest(unittest.TestCase):
    def test_retries_exclude_only_runs_without_checkpointing_or_faults(self):
        self.assertIn("retries", pa.exclusion(row("e-a1", "mib=1", "off", retries=1)))
        self.assertIn("retries", pa.exclusion(row("e-a0", "workers=1", "baseline",
                                                  lease_expirations=1)))
        self.assertEqual(pa.exclusion(row("e-a1", "mib=1", "5s", retries=1)), "")
        self.assertEqual(pa.exclusion(row("e-a3", "period=10s", "off", retries=9)), "")

    def test_other_exclusion_reasons(self):
        self.assertEqual(pa.exclusion(row("e-a0", "workers=1", "phase-a",
                                          backlog_exhausted=True)), "backlog exhausted")
        self.assertIn("before the kill", pa.exclusion(row("e-a2", "mib=16", "on", kills=[])))
        self.assertEqual(pa.exclusion(row("e-a2", "mib=16", "on", kills=[{}])), "")
        self.assertEqual(pa.exclusion({"error": "x"}), "")

    def test_blocking_results(self):
        self.assertEqual(pa.blocking(row("e-a3", "c", "on")), [])
        self.assertEqual(pa.blocking(row("e-a3", "c", "on", digest_mismatches=1,
                                         dangling={"ab": "wrong size"})),
                         ["digest_mismatches", "dangling"])


class LogTest(unittest.TestCase):
    def parse(self, text):
        return pa.parse_line(f"{TS} worker=w1 {text}")

    def test_worker_lines(self):
        train = "train job=3 generation=2 "
        saved = self.parse(train + "saved step=40 bytes=1048664 serialize_ms=1.500 "
                                   "hash_ms=0.800 put_ms=2.250 commit_ms=3.000")
        self.assertEqual((saved["event"], saved["step"], saved["bytes"], saved["hash_ms"]),
                         ("saved", 40, 1048664, 0.8))
        self.assertEqual((saved["job"], saved["generation"], saved["worker"]), (3, 2, "w1"))
        self.assertEqual(self.parse(train + "step=41")["event"], "step")
        resumed = self.parse(train + "resumed from step=40 load_ms=12.500")
        self.assertEqual((resumed["event"], resumed["step"], resumed["load_ms"]),
                         ("resumed", 40, 12.5))
        scratch = self.parse(train + "no valid checkpoint; starting from step 0 load_ms=0.100")
        self.assertEqual((scratch["event"], scratch["load_ms"]), ("from_scratch", 0.1))
        self.assertEqual(self.parse(train + "skipped checkpoint step=10: disk full")["event"],
                         "skipped")
        self.assertEqual(self.parse(train + "checkpoint step=10 unusable: no file")["event"],
                         "unusable")
        self.assertIsNone(self.parse(train + "skipped_checkpoints=2"))
        self.assertEqual(self.parse("acquired job=3 generation=2 attempt=2")["event"], "acquired")
        self.assertIsNone(self.parse("signal 15 received; finishing current job"))

    def test_coordinator_counts(self):
        log = (f"{TS} blob gc: pruned=2 deleted_blobs=3 deleted_temps=1 skipped=0 deferred=4\n"
               f"{TS} blob gc: pruned=0 deleted_blobs=1 deleted_temps=0 skipped=0 deferred=0 "
               "stopped short: x\n"
               f"{TS} rejected checkpoint job=1 generation=1 step=10: no /d/sha256/ab/ab\n"
               f"{TS} rejected checkpoint job=1 generation=1 step=10 status=STALE\n")
        self.assertEqual(pa.coordinator_counts(log), {
            "gc_deleted": 4, "gc_deleted_temps": 1, "gc_deferred": 4, "reputs": 1})

    def test_recomputed_steps_and_time_to_resume(self):
        def event(event, generation, ts, **fields):
            return {"event": event, "job": 1, "generation": generation, "ts": ts,
                    "worker": "w", **fields}
        events = [event("acquired", 1, 0.0)]
        events += [event("step", 1, i / 10, step=i) for i in range(1, 16)]
        events += [event("acquired", 2, 12.0), event("resumed", 2, 12.1, step=10, load_ms=5.0),
                   event("step", 2, 12.2, step=11)]
        k = pa.kill_metrics({"ts": 2.0, "job": 1, "generation": 1}, pa.attempts_of(events))
        self.assertEqual(k, {"job": 1, "generation": 1, "recomputed": 5, "detection_s": 10.0,
                             "load_ms": 5.0, "resume_s": 10.2, "valid_newest": True})

    def test_a_kill_of_a_job_that_never_runs_again_has_no_recomputed_count(self):
        events = [{"event": "step", "job": 1, "generation": 1, "ts": 1.0, "step": 1,
                   "worker": "w"}]
        k = pa.kill_metrics({"ts": 2.0, "job": 1, "generation": 1}, pa.attempts_of(events))
        self.assertIsNone(k["recomputed"])

    def test_busy_workers_ignore_the_killed_process(self):
        events = [{"event": "acquired", "worker": "w1", "job": 1, "generation": 1},
                  {"event": "acquired", "worker": "w2", "job": 2, "generation": 1},
                  {"event": "reported", "worker": "w2", "job": 2, "generation": 1}]
        self.assertEqual(pa.busy_workers(events, {}), {"w1": (1, 1)})
        self.assertEqual(pa.busy_workers(events, {"w1": 3}), {})


class ArtifactTest(unittest.TestCase):
    def test_referenced_blob_checks(self):
        with tempfile.TemporaryDirectory() as root:
            digest = hashlib.sha256(b"state").hexdigest()
            path = pa.blob_path(root, digest)
            os.makedirs(os.path.dirname(path))
            self.assertIsNotNone(pa.blob_problem(root, digest, 5))
            with open(path, "wb") as f:
                f.write(b"state")
            self.assertIsNone(pa.blob_problem(root, digest, 5))
            self.assertEqual(pa.blob_problem(root, digest, 6), "wrong size")
            self.assertEqual(pa.misnamed_blobs(root), [])
            with open(path, "wb") as f:
                f.write(b"statX")
            self.assertEqual(pa.blob_problem(root, digest, 5), "digest mismatch")
            self.assertEqual(pa.misnamed_blobs(root), [digest])

    def test_directory_bytes_leaves_out_the_store_marker(self):
        with tempfile.TemporaryDirectory() as root:
            with open(os.path.join(root, pa.STORE_MARKER), "wb") as f:
                f.write(b"x" * 83)
            os.makedirs(os.path.join(root, "tmp"))
            with open(os.path.join(root, "tmp", "partial"), "wb") as f:
                f.write(b"y" * 7)
            self.assertEqual(pa.directory_bytes(root), 7)

    def test_excess_over_referenced_and_recently_written_bytes(self):
        writes = [(100.0, 30), (200.0, 10)]
        self.assertEqual(pa.artifact_excess([(200.0, 100, 40)], writes, window_s=40), 50)
        self.assertEqual(pa.artifact_excess([(110.0, 70, 40)], writes, window_s=40), 0)
        self.assertIsNone(pa.artifact_excess([], writes, window_s=40))


ENV = {"build_type": {"phase-a": "Release"}, "artifact_fdatasync_ms": 1.0,
       "artifact_filesystem": "ext4", "smoke": False}


def data_for(experiment, rows):
    planned = [list(pa.run_key(r)) for r in rows]
    return {experiment: ({**ENV, "planned": planned}, rows)}


def verdicts(data):
    return {i: v for i, v, _ in pa.criteria(data)}


class CriteriaTest(unittest.TestCase):
    def test_no_data_is_never_a_pass(self):
        got = verdicts({})
        for criterion in ("AC-A1", "AC-A2", "AC-A3", "AC-A4", "AC-A5", "AC-A6", "AC-A7",
                          "AC-A8", "AC-A9", "AC-A10"):
            self.assertEqual(got[criterion], "no data", criterion)

    def test_capacity_ratio_threshold(self):
        for tput, want in ((96, "met"), (94, "not met")):
            rows = [row("e-a0", "workers=1", "baseline", throughput_jobs_per_s=100),
                    row("e-a0", "workers=1", "phase-a", throughput_jobs_per_s=tput)]
            self.assertEqual(verdicts(data_for("e-a0", rows))["AC-A2"], want)

    def test_recovery_thresholds_ignore_kills_without_a_valid_newest_checkpoint(self):
        kill = {"recomputed": 11, "load_ms": 1200.0, "valid_newest": False}
        rows = [row("e-a2", "mib=64", "on", K=10, unusable_checkpoints=0, kills=[kill])]
        self.assertEqual(verdicts(data_for("e-a2", rows))["AC-A4"], "no data")
        kill["valid_newest"] = True
        got = verdicts(data_for("e-a2", rows))
        self.assertEqual((got["AC-A4"], got["AC-A5"]), ("not met", "not met"))

    def test_goodput_needs_both_thresholds_at_the_main_period(self):
        for on, off, want in ((0.9, 0.5, "met"), (0.9, 0.7, "not met"), (0.7, 0.1, "not met")):
            rows = [row("e-a3", "period=10s", "on", goodput=on, gc_deleted=1),
                    row("e-a3", "period=10s", "off", goodput=off, gc_deleted=0),
                    row("e-a3", "period=3s", "on", goodput=0.0, gc_deleted=1)]
            data = data_for("e-a3", [{**r, "state_mib": 16, "max_checkpoint_rows": 2,
                                      "worker_peak_rss_kib": 1000, "artifact_excess_bytes": 0}
                                     for r in rows])
            self.assertEqual(verdicts(data)["AC-A6"], want)

    def test_an_on_run_without_a_gc_deletion_is_inconclusive(self):
        r = row("e-a3", "period=10s", "on", goodput=1.0, gc_deleted=0, state_mib=16,
                max_checkpoint_rows=2, worker_peak_rss_kib=1000, artifact_excess_bytes=0)
        self.assertEqual(verdicts(data_for("e-a3", [r]))["AC-A9"], "inconclusive")

    def test_marker_counted_by_older_rows_is_not_excess(self):
        base = dict(goodput=1.0, gc_deleted=1, state_mib=16, max_checkpoint_rows=2,
                    worker_peak_rss_kib=1000)
        # Rows written before the fix counted the 83-byte marker in every sample.
        legacy = row("e-a3", "period=10s", "on", artifact_excess_bytes=83,
                     artifact_samples=[[1.0, 83, 0], [2.0, 1083, 1000]], **base)
        got = {i: (v, e) for i, v, e in pa.criteria(data_for("e-a3", [legacy]))}["AC-A9"]
        self.assertEqual(got[0], "met")
        self.assertIn("1 runs over only by the store marker", got[1])
        # Beyond the marker it is still excess.
        legacy["artifact_excess_bytes"] = 84
        self.assertEqual(verdicts(data_for("e-a3", [legacy]))["AC-A9"], "not met")
        # Newer rows leave the marker out already, so nothing is subtracted.
        fixed = row("e-a3", "period=10s", "on", artifact_excess_bytes=83, marker_excluded=True,
                    artifact_samples=[[1.0, 0, 0]], **base)
        self.assertEqual(verdicts(data_for("e-a3", [fixed]))["AC-A9"], "not met")

    def test_correctness_and_dangling_are_counted_over_excluded_runs_too(self):
        rows = [row("e-a2", "mib=16", "on", excluded="x", digest_mismatches=1,
                    dangling={"ab": "gone"}, kills=[], K=1)]
        got = verdicts(data_for("e-a2", rows))
        self.assertEqual((got["AC-A7"], got["AC-A8"]), ("not met", "not met"))

    def test_dangling_under_a_short_grace_is_reported_separately(self):
        r = row("e-a4", "gc_race", "fault", passed=True, dangling_short_grace={"ab": "gone"})
        evidence = {i: (v, e) for i, v, e in pa.criteria(data_for("e-a4", [r]))}["AC-A8"]
        self.assertEqual(evidence[0], "met")
        self.assertIn("1 dangling under a sub-floor grace", evidence[1])


class AggregateTest(unittest.TestCase):
    def test_excluded_and_errored_runs_are_listed_with_their_reason(self):
        kill = {"recomputed": 3, "resume_s": 1.0, "detection_s": 0.9, "load_ms": 4.0,
                "valid_newest": True}
        rows = [row("e-a2", "mib=16", "on", K=10, goodput=0.9, kills=[kill]),
                row("e-a2", "mib=16", "off", excluded="the job finished before the kill"),
                {"cell": "mib=16", "arm": "on", "rep": 2, "error": "boom\ntrace"}]
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "e-a2"))
            env = {**ENV, "planned": [["mib=16", "on", 1], ["mib=16", "off", 1],
                                      ["mib=16", "on", 2], ["mib=16", "off", 2]]}
            with open(os.path.join(out, "e-a2", "environment.json"), "w") as f:
                json.dump(env, f)
            with open(os.path.join(out, "e-a2", "raw.jsonl"), "w") as f:
                f.writelines(json.dumps(r) + "\n" for r in rows)
            pa.cmd_aggregate(type("Args", (), {"out": out}))
            with open(os.path.join(out, "e-a2", "summary.md")) as f:
                summary = f.read()
            with open(os.path.join(out, "summary.md")) as f:
                overall = f.read()
        self.assertIn("- mib=16 off rep=1: the job finished before the kill", summary)
        self.assertIn("- mib=16 on rep=2: boom", summary)
        self.assertIn("| [E-A2](e-a2/summary.md) | 4 | 2 | 1 | 1 | 1 |", overall)

    def test_resume_refuses_different_parameters(self):
        env = {"order_seed": 1, "smoke": False, "build_type": {}, "database": {},
               "command": "c", "git": "g", "started_at": "t",
               "parameters": {"reps": 1, "job_s": 60}}
        with tempfile.TemporaryDirectory() as out:
            pa.record_environment(out, env, [("c", "off", 1)])
            pa.record_environment(out, {**env, "parameters": {"reps": 2, "job_s": 60}},
                                  [("c", "off", 2)])
            with open(os.path.join(out, "environment.json")) as f:
                self.assertEqual(len(json.load(f)["planned"]), 2)
            with self.assertRaises(SystemExit):
                pa.record_environment(out, {**env, "parameters": {"reps": 1, "job_s": 5}}, [])


if __name__ == "__main__":
    unittest.main()
