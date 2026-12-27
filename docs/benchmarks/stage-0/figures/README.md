# Stage 0 figures

## Purpose

Charts of the Stage 0 capacity results. They are generated from the committed
`raw.jsonl` files with the statistics of `scripts/bench_capacity.py`, so they
agree with each experiment's `summary.md`, which is also their table view.
Excluded runs (backlog exhausted, correctness failure, overloaded) do not enter
a figure. Runs flagged "host busy" do (methodology amendment 2).

## Steps

Regenerate all figures from the repository root (Python standard library only):

```sh
scripts/plot_stage0.py                  # writes docs/benchmarks/stage-0/figures/
scripts/plot_stage0.py --out /tmp/figs  # or elsewhere
```

| Figure | Shows | Data |
| --- | --- | --- |
| [e1-throughput.svg](e1-throughput.svg) | Median completed jobs/s by worker count, one line per database pool size, echo and payment | `e1-capacity/` |
| [e1-cpu.svg](e1-cpu.svg) | Median CPU cores used by coordinator, workers, PostgreSQL, and the rest of the host at pool 16 | `e1-capacity/` |
| [e2-paired.svg](e2-paired.svg) | Paired payment / payment-naive throughput ratio per worker count and pool: median and range | `e2-paired/` |
| [e3-ablation.svg](e3-ablation.svg) | Build type by storage at pool 16: median and range; in-memory bars are cut and labelled with their value | `e3-ablation/`, `e3-ablation-memory/` |

## Verification

`python3 tests/bench/test_plot_stage0.py` (ctest name `bench.plot_stage0`).
Hover a mark in a browser for its exact value and number of runs.

## Related documents

- [Stage 0 methodology](../methodology.md)
