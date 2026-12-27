#!/usr/bin/env python3
"""Scales and SVG output of scripts/plot_stage0.py, on fixture rows."""

import os
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts"))
import plot_stage0 as plot  # noqa: E402

META = {"reps": 1, "window_s": 8}


def row(config="rel-persistent", task="echo", workers=1, pool=16, rep=1, tput=100.0,
        exhausted=False, store="postgres"):
    return {"config": config, "store": store, "task": task, "workers": workers,
            "pool": pool, "rep": rep, "throughput_jobs_per_s": tput,
            "backlog_exhausted": exhausted, "duplicate_ledger_entries": 0,
            "invariant_violations": 0, "retries": 0, "lease_expirations": 0,
            "rejected_reports": 0, "lease_lost": 0,
            "acquired_to_reported_ms": {"p50": 1, "p95": 2, "p99": 3},
            "cpu_cores": {"coordinator": 0.5, "workers": 0.25, "postgres": 1.0,
                          "host": 3.0},
            "pg": None}


def texts(svg):
    """Every text and tooltip of a well-formed document."""
    return [e.text for e in ET.fromstring(svg).iter()
            if e.tag.split("}")[1] in ("text", "title") and e.text]


class ScaleTest(unittest.TestCase):
    def test_linear_scale_maps_the_domain_onto_the_range(self):
        y = plot.linear_scale(0, 100, 400, 0)
        self.assertEqual((y(0), y(25), y(100)), (400, 300, 0))

    def test_log2_scale_spaces_doublings_equally(self):
        x = plot.log2_scale(1, 64, 0, 600)
        for i, v in enumerate((1, 2, 4, 8, 16, 32, 64)):
            self.assertAlmostEqual(x(v), 100 * i)

    def test_ticks_are_round_and_cover_the_maximum(self):
        self.assertEqual(plot.nice_ticks(4008), [0, 1000, 2000, 3000, 4000, 5000])
        self.assertEqual(plot.nice_ticks(8.4), [0, 2, 4, 6, 8, 10])
        self.assertEqual(plot.nice_ticks(100), [0, 20, 40, 60, 80, 100])


class ChartTest(unittest.TestCase):
    def test_throughput_has_labels_and_omits_excluded_runs(self):
        rows = [row(task=t, workers=w, pool=p, tput=100.0 * w)
                for t in ("echo", "payment") for w in (1, 2) for p in (1, 16)]
        rows.append(row(workers=64, pool=16, tput=987654, exhausted=True))
        found = texts(plot.e1_throughput(rows, META))
        for label in ("echo", "payment", "pool 1", "pool 16", "Workers"):
            self.assertIn(label, found)
        self.assertNotIn("987,654", " ".join(found))

    def test_a_cell_short_of_runs_is_marked_and_footnoted(self):
        found = " ".join(texts(plot.e1_throughput([row()], {"reps": 3, "window_s": 8})))
        self.assertIn("Hollow marker", found)

    def test_cpu_stack_prints_the_sum_of_the_component_medians(self):
        found = texts(plot.e1_cpu([row(task="echo"), row(task="payment")], META))
        self.assertIn("3.0", found)
        for label in ("coordinator", "workers", "PostgreSQL", "other"):
            self.assertIn(label, found)

    def test_clipped_memory_bar_prints_its_true_value(self):
        pg = [row(task=t, workers=w, tput=200.0)
              for t in ("echo", "payment") for w in (1, 16)]
        memory = [row(config="rel-memory", store="memory", pool=None, task=t, workers=w,
                      tput=23565.0)
                  for t in ("echo", "payment") for w in (1, 16)]
        svg = plot.e3_ablation(pg, memory, META)
        self.assertIn("23,565", texts(svg))
        self.assertIn('class="break"', svg)

    def test_paired_rows_show_ratio_and_pair_count(self):
        rows = [row(task="payment", tput=110.0), row(task="payment-naive", tput=100.0)]
        found = " ".join(texts(plot.e2_paired(rows, META)))
        self.assertIn("1.10", found)
        self.assertIn("1 pair", found)

    def test_main_writes_the_four_figures_from_the_committed_data(self):
        with tempfile.TemporaryDirectory() as out:
            self.assertEqual(plot.main(["--out", out]), 0)
            names = sorted(os.listdir(out))
            self.assertEqual(names, ["e1-cpu.svg", "e1-throughput.svg", "e2-paired.svg",
                                     "e3-ablation.svg"])
            for name in names:
                ET.parse(os.path.join(out, name))


if __name__ == "__main__":
    unittest.main()
