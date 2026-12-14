# Proposal

## Why

Group and chain workers lag standalone workers and the Pool in lifecycle support: per-worker restart intensity (`max_restarts`/`max_seconds`/`auto_restart_time`) is validated for every worker type but only enforced for standalone workers, so a crash-looping group/chain worker restarts forever; `Supervisor.stop/3` with a graceful type warns and falls back to brutal `:kill`; there is no bulk add, no way to resize a group or chain node, no way to replace a running worker's function, and no lifecycle observability (`report_to` is reserved-but-unimplemented, and Supervisor emits no telemetry). The README also lists multiprocess-per-chain-node and chain auto-scaling as planned. This change brings group/chain workers to parity in all six areas.

## What Changes

- **Restart intensity parity** — group and chain restarts honour per-worker `:max_restarts` / `:max_seconds` / `:auto_restart_time` through the same bounded-restart machinery as standalone workers, keyed per worker (not per bare id). **BREAKING**: a group/chain worker that previously crash-looped forever now stays stopped after its ceiling (with an auto-restart timer when `:auto_restart_time` is set), under both `:one_for_one` and `:one_for_all` / chain strategies.
- **Graceful shutdown** — `Supervisor.stop/3` `:normal` shutdown type and worker/group/chain removal gain a graceful path: GenServer workers are stopped via `GenServer.stop/3` (running `terminate/2`), fun/MFA workers are asked to shut down and given a bounded grace period before `:kill`. The current warn-and-fallback-to-`:kill` behavior for `:normal` becomes actual graceful termination. **BREAKING** for callers passing `:normal` expecting the old fallback timing.
- **Scale & bulk APIs** — bulk worker addition for groups (and chains) in one call with per-worker outcomes, group resize (target workers added/removed to reach a count), and chain-node resize (`num_workers` up/down) without removing the node or breaking order/routing.
- **Worker hot-swap** — replace a running group or chain worker's fun/MFA (and options) in place under the same id, preserving group membership and chain order; the old process is terminated (gracefully when requested) and the new spec takes over.
- **Lifecycle events** — implement the reserved `report_to` supervisor option: crash, restart, intensity-exhaustion, removal, and finish events are sent to configured pids/named processes, and matching `:telemetry` events (`[:super_worker, :supervisor, ...]`) are emitted for group/chain (and standalone, for consistency) lifecycle transitions.
- **Chain node multiprocess & auto-scaling** — chain nodes can scale replicas automatically under a bounded policy (queue-length-driven, with configurable min/max replicas and cooldown), building on the new manual resize API; replica scaling never breaks per-node ordering or routing. Distributed/cluster deployment remains out of scope.

## Capabilities

### New Capabilities

- None. The six areas extend the existing group/chain capabilities following the project's sibling-spec organization.

### Modified Capabilities

- `supervisor-group`: restart-intensity bounds, graceful removal/shutdown, bulk add + resize, worker hot-swap, and lifecycle events/telemetry requirements.
- `supervisor-chain`: restart-intensity bounds, graceful removal/shutdown, chain-node (manual and automatic) scaling, worker hot-swap, and lifecycle events/telemetry requirements.

## Impact

- Affected code: `lib/supervisor/looper.ex` (restart paths for group/chain, shutdown paths, bulk/resize/replace handling, event emission), `lib/supervisor/group.ex`, `lib/supervisor/chain/chain.ex` + `chain/messaging/messaging.ex` (queue-length signal for auto-scale), `lib/supervisor/worker/worker.ex` (shared intensity validation already present), `lib/supervisor/supervisor.ex` (new facade APIs, `report_to` wiring, `stop/3` types), `lib/supervisor/db/db.ex` (bulk/resize row operations if needed).
- APIs: **BREAKING** as noted above (intensity enforcement onset; `:normal` stop semantics). New additive APIs: bulk add, group resize, chain-node resize, worker replace, auto-scale policy options, `report_to` activation, telemetry events. Existing success shapes and error taxonomy (`error-contracts`) are preserved for all new APIs.
- Tests: regression tests per behavior change in `test/standart_test/` (group/chain/fault-tolerance), workload/stress coverage in `test/workload_test/` and `test/stress_test/` for scaling, hot-swap, and crash-loop containment; default-tier smoke tests stay green.
- Docs: Supervisor/Group/Chain moduledocs, `guides/supervisor/SUPERVISOR_GUIDE.md`, README planned-features list, and `CHANGELOG.md` (BREAKING entries) updated.
