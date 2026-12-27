# E4b poller probe build

Diagnostic only (methodology amendment 1, item 5). The coordinator measured here
is not a product build: it is commit `3a4d263` with `probe-pollers.patch`
applied. The patch reads three environment variables that set gRPC
sync-server options, which the product does not expose.

## Reproduce

```sh
git worktree add /tmp/probe-pollers 3a4d263
git -C /tmp/probe-pollers apply "$PWD/docs/benchmarks/stage-0/e4-pollers/probe-pollers.patch"
cmake --preset release -S /tmp/probe-pollers && cmake --build /tmp/probe-pollers/build-release -j
EPOCHFLOW_PROBE_NUM_CQS=4 EPOCHFLOW_PROBE_MIN_POLLERS=8 EPOCHFLOW_PROBE_MAX_POLLERS=64 \
  scripts/bench_capacity.py run --out docs/benchmarks/stage-0/e4-pollers --diagnose --backlog 60000 \
  --config "probe-persistent=/tmp/probe-pollers/build-release/bin,$(scripts/bench-db.sh dsn)" \
  --pg-container probe-persistent=epochflow-bench-postgres-1 \
  --tasks echo,payment --workers 1,16,64 --pool 4,16 --reps 1
```

The in-memory half of the probe (`probe-memory`) is in `../e4-memory/`, run with
the same environment variables and a 500,000-job backlog.
