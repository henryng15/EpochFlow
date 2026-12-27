#!/usr/bin/env python3
"""Draws the Stage 0 figures as static SVG from the committed raw.jsonl files.

Every statistic comes from bench_capacity, so a figure agrees with summary.md
and an excluded run never enters one. Standard library only.

  scripts/plot_stage0.py [--out docs/benchmarks/stage-0/figures]
"""

import argparse
import json
import math
import os
import sys
from xml.sax.saxutils import escape, quoteattr

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bench_capacity as cap  # noqa: E402
import bench_matrix  # noqa: E402

STAGE0 = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                      "docs", "benchmarks", "stage-0")

INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e8e8e8", "#bdbdbd"
BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"
# Pool size is an ordered magnitude: one blue ramp, light to dark.
POOL_RAMP = {1: "#80b2ed", 2: "#5598e2", 4: "#2f7fd4", 8: "#1c66b8", 16: "#124e95",
             32: "#0a356b"}
TASKS = ("echo", "payment")
WIDTH = 1120


# --- scales -----------------------------------------------------------------

def linear_scale(d0, d1, r0, r1):
    return lambda v: r0 + (v - d0) / (d1 - d0) * (r1 - r0)


def log2_scale(d0, d1, r0, r1):
    linear = linear_scale(math.log2(d0), math.log2(d1), r0, r1)
    return lambda v: linear(math.log2(v))


def nice_ticks(hi, target=5):
    """Round ticks from 0 to the first one at or above `hi`."""
    raw = hi / target
    magnitude = 10 ** math.floor(math.log10(raw))
    step = next(m * magnitude for m in (1, 2, 2.5, 5, 10) if m * magnitude >= raw)
    count = math.ceil(hi / step - 1e-9)
    return [int(v) if v == int(v) else v for v in (step * i for i in range(count + 1))]


# --- primitives -------------------------------------------------------------

def num(v):
    return f"{v:.2f}".rstrip("0").rstrip(".")


def thousands(v):
    return f"{v:,.0f}"


def element(tag, tooltip=None, body="", **attrs):
    """One SVG element; `cls` is class, underscores become hyphens."""
    text = "".join(
        f" {'class' if k == 'cls' else k.replace('_', '-')}="
        f"{quoteattr(num(v) if isinstance(v, (int, float)) else v)}"
        for k, v in attrs.items())
    if tooltip:
        body = f"<title>{escape(tooltip)}</title>{body}"
    return f"<{tag}{text}>{body}</{tag}>" if body else f"<{tag}{text}/>"


def text(x, y, content, size=12, fill=INK, anchor="start", **attrs):
    return element("text", body=escape(content), x=x, y=y, font_size=size, fill=fill,
                   text_anchor=anchor, **attrs)


def line(x1, y1, x2, y2, stroke=GRID, width=1, **attrs):
    return element("line", x1=x1, y1=y1, x2=x2, y2=y2, stroke=stroke, stroke_width=width,
                   **attrs)


def column_path(x, y, w, h, r):
    """A column whose top (data end) is rounded."""
    r = min(r, h, w / 2)
    return (f"M{num(x)} {num(y + h)}V{num(y + r)}Q{num(x)} {num(y)} {num(x + r)} {num(y)}"
            f"H{num(x + w - r)}Q{num(x + w)} {num(y)} {num(x + w)} {num(y + r)}"
            f"V{num(y + h)}Z")


def bar_path(x, y, w, h, r):
    """A horizontal bar whose right (data) end is rounded."""
    r = min(r, w, h / 2)
    return (f"M{num(x)} {num(y)}H{num(x + w - r)}Q{num(x + w)} {num(y)} {num(x + w)} "
            f"{num(y + r)}V{num(y + h - r)}Q{num(x + w)} {num(y + h)} {num(x + w - r)} "
            f"{num(y + h)}H{num(x)}Z")


def legend(x, y, items):
    """items: (label, color) in order; one row of swatches."""
    out = []
    for label, color in items:
        out.append(element("rect", x=x, y=y - 9, width=10, height=10, rx=2, fill=color))
        out.append(text(x + 15, y, label, fill=MUTED))
        x += 15 + 7 * len(label) + 22
    return "".join(out)


def document(width, height, title, subtitle, body, notes, sources):
    head = text(32, 34, title, 18, font_weight="600") + text(32, 56, subtitle, 12.5, MUTED)
    foot = [text(32, height - 16 - 16 * (len(notes) - i), note, 11, MUTED)
            for i, note in enumerate(notes)]
    source = " and ".join(f"docs/benchmarks/stage-0/{d}/raw.jsonl" for d in sources)
    foot.append(text(32, height - 14, f"Source: {source} · scripts/plot_stage0.py", 10.5,
                     MUTED))
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}" role="img" '
            f'aria-label={quoteattr(title)} font-family="Inter, Helvetica, Arial, sans-serif">'
            f'<rect width="{width}" height="{height}" fill="#ffffff"/>'
            f'{head}{body}{"".join(foot)}</svg>\n')


def y_grid(x0, x1, y, ticks, labels=True):
    out = []
    for t in ticks:
        out.append(line(x0, y(t), x1, y(t), AXIS if t == 0 else GRID))
        if labels:
            out.append(text(x0 - 8, y(t) + 4, f"{t:,}", 11, MUTED, "end",
                            style="font-variant-numeric:tabular-nums"))
    return "".join(out)


def y_title(x, y, label):
    return text(x, y, label, 12, MUTED, "middle", transform=f"rotate(-90 {num(x)} {num(y)})")


def spread(positions, gap):
    """Label baselines at least `gap` apart, moving as little as needed upward."""
    out = {}
    floor = math.inf
    for key, y in sorted(positions.items(), key=lambda kv: -kv[1]):
        floor = out[key] = min(y, floor - gap)
    return out


def conditions(meta):
    return f"zero simulated work, {meta['window_s']} s window"


def runs_text(meta):
    return f"n = {meta['reps']} run{'s' if meta['reps'] != 1 else ''}"


# --- charts -----------------------------------------------------------------

def line_panel(cells, task, x, y, x0, x1, top, bottom, workers, reps):
    """One line per pool size over worker counts, labelled at its right end."""
    out = [text(x0, top - 14, task, 14, font_weight="600")]
    for w in workers:
        out.append(line(x(w), bottom, x(w), bottom + 4, AXIS))
        out.append(text(x(w), bottom + 18, str(w), 11, MUTED, "middle"))
    out.append(text((x0 + x1) / 2, bottom + 38, "Workers", 12, MUTED, "middle"))
    ends, marks = {}, []
    for pool, color in POOL_RAMP.items():
        points = [(w, cells[("rel-persistent", task, w, pool)]) for w in workers
                  if ("rel-persistent", task, w, pool) in cells]
        if not points:
            continue
        out.append(element(
            "polyline", points=" ".join(f"{num(x(w))},{num(y(s['median']))}"
                                        for w, s in points),
            fill="none", stroke=color, stroke_width=2, stroke_linejoin="round",
            stroke_linecap="round"))
        for w, s in points:
            tip = (f"{task}, {w} workers, pool {pool}: {thousands(s['median'])} jobs/s "
                   f"(min {thousands(s['min'])}, max {thousands(s['max'])}, n={s['n']})")
            short = s["n"] < reps
            marks.append(element(
                "circle", tip, cx=x(w), cy=y(s["median"]), r=4 if short else 5,
                fill="#ffffff" if short else color,
                stroke=color if short else "#ffffff", stroke_width=2))
        ends[pool] = (x(points[-1][0]), y(points[-1][1]["median"]))
    baselines = spread({p: py + 4 for p, (_, py) in ends.items()}, 14)
    for pool, (px, _) in ends.items():
        out.append(text(px + 11, baselines[pool], f"pool {pool}", 11))
    return "".join(out + marks)


def e1_throughput(rows, meta):
    cells = cap.summarize(rows)
    workers = sorted({k[2] for k in cells})
    ticks = nice_ticks(max(s["median"] for s in cells.values()))
    top, bottom = 138, 558
    y = linear_scale(0, ticks[-1], bottom, top)
    body = [legend(32, 88, [(f"pool {p}", c) for p, c in POOL_RAMP.items()
                            if any(k[3] == p for k in cells)])]
    body.append(y_title(24, (top + bottom) / 2, "Completed jobs per second (median)"))
    for task, x0 in zip(TASKS, (86, 626)):
        x1 = x0 + 420
        x = log2_scale(1, max(workers[-1], 2), x0 + 12, x1)
        body.append(y_grid(x0, x1 + 8, y, ticks, labels=True))
        body.append(line_panel(cells, task, x, y, x0, x1, top, bottom, workers, meta["reps"]))
    notes = ["Workers on a log2 axis. Pool: coordinator PostgreSQL connections "
             "(--db-pool-size)."]
    if any(s["n"] < meta["reps"] for s in cells.values()):
        notes.append(f"Hollow marker: fewer than the {meta['reps']} planned runs "
                     "entered the median.")
    return document(
        WIDTH, 660, "Dispatch capacity by worker count and database pool size",
        f"Release build, persistent PostgreSQL 16, {conditions(meta)}, "
        f"{runs_text(meta)} per point", "".join(body), notes, ["e1-capacity"])


CPU_PARTS = (("coordinator", "coordinator", BLUE), ("workers", "workers", ORANGE),
             ("postgres", "PostgreSQL", AQUA), ("other", "other", YELLOW))


def cpu_medians(rows):
    """{(task, workers): ({component: median cores}, n)} at pool 16."""
    out = {}
    for (_, task, workers, pool), runs in cap.group(cap.included(rows)).items():
        if pool != 16:
            continue
        cores = [dict(r["cpu_cores"], other=cap.other_cores(r["cpu_cores"])) for r in runs]
        out[(task, workers)] = ({key: cap.median(c[key] for c in cores) or 0
                                 for key, _, _ in CPU_PARTS}, len(runs))
    return out


def stacked_panel(cells, task, y, x0, width, top, bottom, workers):
    """A stacked column per worker count, with the values tabulated below."""
    out = [text(x0, top - 14, task, 14, font_weight="600")]
    slot = width / len(workers)
    row_y = {key: bottom + 62 + 18 * i for i, (key, _, _) in enumerate(reversed(CPU_PARTS))}
    for key, label, color in CPU_PARTS:
        out.append(element("rect", x=x0 - 14, y=row_y[key] - 9, width=9, height=9, rx=2,
                           fill=color, tooltip=label))
    for i, w in enumerate(workers):
        center = x0 + slot * (i + 0.5)
        out.append(text(center, bottom + 18, str(w), 11, MUTED, "middle"))
        if (task, w) not in cells:
            continue
        values, n = cells[(task, w)]
        base = 0
        present = [p for p in CPU_PARTS if values[p[0]] > 0]
        for j, (key, label, color) in enumerate(present):
            low, high = y(base), y(base + values[key])
            base += values[key]
            height = max(low - high - (2 if j else 0), 0.5)
            tip = (f"{task}, {w} workers, pool 16, {label}: {values[key]:.2f} cores "
                   f"(median, n={n})")
            radius = 4 if j == len(present) - 1 else 0  # only the data end
            shape = column_path(center - 12, high, 24, height, radius)
            out.append(element("path", tip, d=shape, fill=color))
        out.append(text(center, y(base) - 6, f"{base:.1f}", 11, INK, "middle",
                        font_weight="600"))
        for key, _, _ in CPU_PARTS:
            out.append(text(center, row_y[key], f"{values[key]:.2f}", 10.5, MUTED, "middle",
                            style="font-variant-numeric:tabular-nums"))
    out.append(text(x0 + width / 2, bottom + 36, "Workers", 12, MUTED, "middle"))
    return "".join(out)


def e1_cpu(rows, meta):
    cells = cpu_medians(rows)
    workers = sorted({w for _, w in cells})
    ticks = nice_ticks(max(sum(v.values()) for v, _ in cells.values()) * 1.05)
    top, bottom = 138, 468
    y = linear_scale(0, ticks[-1], bottom, top)
    body = [legend(32, 88, [(label, color) for _, label, color in CPU_PARTS]),
            y_title(24, (top + bottom) / 2, "CPU cores busy (median)")]
    for task, x0 in zip(TASKS, (86, 626)):
        body.append(y_grid(x0, x0 + 460, y, ticks))
        body.append(stacked_panel(cells, task, y, x0, 460, top, bottom, workers))
    notes = ["Number above a column: sum of the four component medians. Table: the same "
             "medians, in cores.",
             "other = host CPU minus the three: network softirq, Docker port forwarding, "
             "the harness, and any other process."]
    return document(
        WIDTH, 690, "Where the CPU goes at database pool 16",
        f"Release build, persistent PostgreSQL 16, {conditions(meta)}, "
        f"{runs_text(meta)} per column", "".join(body), notes, ["e1-capacity"])


ABLATION = ("rel-persistent", "dbg-persistent", "rel-tmpfs", "dbg-tmpfs", "rel-memory",
            "dbg-memory")


def bar_panel(cells, task, workers, x0, top, width):
    """One bar per configuration on an axis sized to the PostgreSQL bars; a
    bar beyond it is cut with a break mark and keeps its printed value."""
    heading = f"{task}, {workers} worker{'s' if workers != 1 else ''}"
    found = {c: cells[(c, task, workers)] for c in ABLATION if (c, task, workers) in cells}
    database = [s["max"] for c, s in found.items() if not c.endswith("memory")]
    ticks = nice_ticks(max(database or [s["max"] for s in found.values()]), 4)
    left, right = x0 + 100, x0 + width - 56
    x = linear_scale(0, ticks[-1], left, right)
    bottom = top + 6 * 26 + 6
    out = [text(x0, top - 12, heading, 14, font_weight="600")]
    for t in ticks:
        out.append(line(x(t), top, x(t), bottom, AXIS if t == 0 else GRID))
        out.append(text(x(t), bottom + 16, f"{t:,}", 11, MUTED, "middle"))
    out.append(text((left + right) / 2, bottom + 34, "Completed jobs per second (median)",
                    11.5, MUTED, "middle"))
    for i, config in enumerate(ABLATION):
        if config not in found:
            continue
        s, y = found[config], top + 8 + 26 * i
        color = BLUE if config.startswith("rel") else ORANGE
        clipped = s["median"] > ticks[-1]
        end = right if clipped else x(s["median"])
        tip = (f"{heading}, {config}: {thousands(s['median'])} jobs/s (min "
               f"{thousands(s['min'])}, max {thousands(s['max'])}, n={s['n']})")
        out.append(text(left - 8, y + 12, config, 11.5, INK, "end"))
        out.append(element("path", tip, d=bar_path(left, y, end - left, 16, 4), fill=color))
        label_x = end + 8
        if clipped:
            for offset in (-22, -15):
                out.append(line(end + offset - 3, y + 19, end + offset + 3, y - 3,
                                "#ffffff", 3, cls="break"))
        else:
            low, high = x(s["min"]), x(min(s["max"], ticks[-1]))
            out.append(line(low, y + 8, high, y + 8, INK))
            out.extend(line(v, y + 4, v, y + 12, INK) for v in (low, high))
            label_x = max(end, high) + 6
        out.append(text(label_x, y + 12, thousands(s["median"]), 11.5))
    return "".join(out)


def e3_ablation(pg_rows, memory_rows, meta):
    rows = ([r for r in pg_rows if r["store"] != "memory"]
            + [r for r in memory_rows if r["store"] == "memory"])
    cells = {(config, task, w): s for (config, task, w, pool), s in
             cap.summarize(rows).items() if pool in (16, None)}
    body = [legend(32, 88, [("Release (rel)", BLUE), ("Debug (dbg)", ORANGE)])]
    for i, (task, workers) in enumerate((("echo", 1), ("echo", 16), ("payment", 1),
                                         ("payment", 16))):
        body.append(bar_panel(cells, task, workers, 32 + 536 * (i % 2), 130 + 244 * (i // 2),
                              520))
    notes = [
        "persistent: PostgreSQL 16 on a persistent volume; tmpfs: PostgreSQL data in "
        "memory; memory: in-memory store, no database. Pool 16.",
        "tmpfs: fdatasync costs 0 µs; persistent volume: about 0.4 ms (methodology.md).",
        "Each panel has its own linear axis, sized to the PostgreSQL bars. A bar with a "
        "break mark runs past it; its printed value is the true median.",
        "Whisker: minimum to maximum (omitted on broken bars; see the tooltip)."]
    return document(
        WIDTH, 690, "Effect of build type and storage on dispatch capacity",
        f"Release and Debug builds, PostgreSQL 16 or the in-memory store, "
        f"{conditions(meta)}, {runs_text(meta)} per bar", "".join(body), notes,
        ["e3-ablation", "e3-ablation-memory"])


def e2_paired(rows, meta):
    cells = sorted(cap.paired(rows).items(), key=lambda kv: (kv[0][2], kv[0][1]))
    lo = min(1.0, *(c["min"] for _, c in cells))
    hi = max(1.0, *(c["max"] for _, c in cells))
    lo, hi = math.floor(lo * 10 - 0.5) / 10, math.ceil(hi * 10 + 0.5) / 10
    left, right, top = 250, WIDTH - 90, 112
    bottom = top + 32 * len(cells)
    x = linear_scale(lo, hi, left, right)
    body = []
    for i in range(round((hi - lo) * 10) + 1):
        t = lo + i / 10
        body.append(line(x(t), top, x(t), bottom))
        body.append(text(x(t), bottom + 18, f"{t:.1f}", 11, MUTED, "middle"))
    body.append(line(left, bottom, right, bottom, AXIS))
    body.append(line(x(1), top - 8, x(1), bottom, MUTED, 1.5, stroke_dasharray="6 4"))
    body.append(text(x(1), top - 14, "equal = 1.00", 11, MUTED, "middle"))
    body.append(text((left + right) / 2, bottom + 40,
                     "Throughput ratio, payment / payment-naive (jobs/s ÷ jobs/s)", 12,
                     MUTED, "middle"))
    for i, ((_, workers, pool), c) in enumerate(cells):
        y = top + 16 + 32 * i
        pairs = f"{c['pairs']} pair{'s' if c['pairs'] != 1 else ''}"
        label = (f"pool {pool}, {workers} worker{'s' if workers != 1 else ''} "
                 f"({pairs})")
        tip = (f"{label}: median {c['median']:.2f}, min {c['min']:.2f}, "
               f"max {c['max']:.2f}")
        body.append(text(left - 16, y + 4, label, 12, INK, "end"))
        body.append(line(x(c["min"]), y, x(c["max"]), y, BLUE, 2, stroke_linecap="round"))
        body.append(element("circle", tip, cx=x(c["median"]), cy=y, r=6, fill=BLUE,
                            stroke="#ffffff", stroke_width=2))
        body.append(text(right + 16, y + 4, f"{c['median']:.2f}", 12,
                         style="font-variant-numeric:tabular-nums"))
    body.append(text(right + 16, top - 14, "median", 11, MUTED))
    notes = ["Dot: median of the paired ratios. Line: minimum to maximum. A pair is two "
             "back-to-back runs of one repetition."]
    return document(
        WIDTH, bottom + 106, "Throughput with a stable operation id relative to a fresh id per attempt",
        f"Release build, persistent PostgreSQL 16, no chaos, {conditions(meta)}, up to "
        f"{meta['reps']} pairs per row", "".join(body), notes, ["e2-paired"])


# --- main -------------------------------------------------------------------

def load(directory):
    """(rows, meta) of one result directory."""
    base = os.path.join(STAGE0, directory)
    with open(os.path.join(base, "environment.json")) as f:
        parameters = json.load(f)["parameters"]
    rows = bench_matrix.load_rows(os.path.join(base, "raw.jsonl"))
    return rows, {"reps": parameters["reps"], "window_s": parameters["measure_s"]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=os.path.join(STAGE0, "figures"))
    out = parser.parse_args(argv).out
    e1, e1_meta = load("e1-capacity")
    e2, e2_meta = load("e2-paired")
    e3, e3_meta = load("e3-ablation")
    memory, _ = load("e3-ablation-memory")
    figures = {
        "e1-throughput.svg": e1_throughput(e1, e1_meta),
        "e1-cpu.svg": e1_cpu(e1, e1_meta),
        "e2-paired.svg": e2_paired(e2, e2_meta),
        "e3-ablation.svg": e3_ablation(e3, memory, e3_meta),
    }
    os.makedirs(out, exist_ok=True)
    for name, svg in figures.items():
        with open(os.path.join(out, name), "w", encoding="utf-8") as f:
            f.write(svg)
        print(os.path.join(out, name))
    return 0


if __name__ == "__main__":
    sys.exit(main())
