# Diagrams

## Purpose

Hand-drawn-style diagrams used by the README and `docs/architecture.md`. Each
`*.d2` source is committed next to its rendered `*.svg`.

| Source | Shows |
| --- | --- |
| `job-execution-example.d2` | A concrete payment job from submission through leased execution and completion |
| `architecture.d2` | Current processes, stores and data flow (colours show what Phase A changed) |
| `coordinator-flow.d2` | A worker claim through the coordinator and PostgreSQL |
| `concurrent-claim.d2` | Two workers competing for one pending job |
| `coordinator-restart.d2` | Durable job state through a coordinator restart |
| `worker-flow.d2` | Worker polling, task execution, renewal and reporting |
| `task-paths.d2` | Worker task choices and their paths through the system |
| `ledger-flow.d2` | Fenced ledger transaction and operation deduplication |
| `recovery-flow.d2` | Lease expiry, reassignment and stale worker rejection |
| `job-lifecycle.d2` | Job states and transitions |
| `fencing.d2` | A frozen worker's late report rejected by generation |
| `external-effect.d2` | Intent, confirmation, `UNKNOWN`, and reconciliation |
| `external-summary.d2` | A compact external effect path for the README |
| `roadmap.d2` | Version 1 milestones and Phase 2 |
| `evolution-0-current.d2` | Architecture before Phase A, with the limitations Phases A and B address |
| `evolution-1-phase-a.d2` | Phase A: checkpoints and resumable execution |
| `evolution-2-phase-b.d2` | Phase B: process isolation and enforced cancellation, on top of Phase A |
| `evolution-3-final.d2` | End-to-end processes, protocols and data stores; including the Phase B task process |
| `flow-checkpoint-recovery.d2` | Checkpoint, worker death, verified resume |
| `flow-stale-worker-rejection.d2` | Stale checkpoint, ledger and completion requests rejected |
| `flow-process-isolation.d2` | One job in an isolated task process (process group, rlimits; no namespaces or seccomp) |
| `flow-cancellation.d2` | Lease loss to cooperative stop, process group kill, drain and reap |
| `phase-b-cancellation.d2` | Proxied fenced calls, cancel escalation, drain and classification of an isolated task |
| `flow-crash-recovery.d2` | Task crash or allocation failure, failure report, resume |

`architecture.d2`, the `evolution-*.d2`, `flow-*.d2` and `phase-b-*.d2`
diagrams share one style, [lib/evolution-style.d2](lib/evolution-style.d2), which
holds the classes and the legend: blue is existing, orange modified, green new,
and red marks a failure path or limitation. Everything drawn is in the code.
Colours are relative to the architecture before Phase A, except in
`evolution-2-phase-b.d2`, where they are relative to Phase A.

## Prerequisites

[D2](https://d2lang.com) v0.9 or newer on `PATH` or in `~/.local/bin`. The
first render needs network access to fetch icons; they are embedded in the SVG.

## Steps

1. Edit the `.d2` source; keep labels in step with the code they describe.
2. Run `scripts/render-diagrams.sh`.
3. Commit the source and the SVG together.

## Verification

- Open the SVG in a browser; GitHub renders it the same way.
- Rendering is deterministic: rerunning the script on unchanged sources leaves
  the SVGs byte-identical.

## Troubleshooting

- **A container overlaps its children or sprawls:** set
  `vars.d2-config.layout-engine: elk` in that source (as `architecture.d2` does).
- **An icon fails to render:** the icon URL must return HTTP 200; remove it or
  pick another from <https://icons.terrastruct.com>.

## Related documents

- [Architecture](../architecture.md)
- [README](../../README.md)
