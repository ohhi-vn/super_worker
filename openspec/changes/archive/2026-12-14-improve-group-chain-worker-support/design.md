# Design

## Context

See `proposal.md` for motivation and the delta specs for requirements. Current state that shapes the design (all verified in code):

- Restart intensity exists only for standalone: `restart_with_intensity/3` (`lib/supervisor/looper.ex:1025`) is called only from `restart_standalone/3`; `restart_group/4` (`looper.ex:1098`) and `restart_chain/3` (`looper.ex:1166`) restart unconditionally. `Worker` already validates/defaults `:max_restarts` (10), `:max_seconds` (10), `:auto_restart_time` (nil) for all types. `state.restarts` is keyed by bare worker id.
- Shutdown is brutal: `shutdown/2` (`looper.ex:115-130`) kills owned workers with `Process.exit(pid, :kill)`; any type other than `:kill` warns and falls back. `Supervisor.stop/3` documents `:normal` as not implemented. Group/chain removal paths in `Group.remove_worker/3`, `Chain.remove_worker/2`, and looper remove clauses kill via `Process.exit(pid, :kill)`.
- Chain nodes already support replicas: `Worker.num_workers` with replica ids `{:multi_workers, id, i}` (`chain.ex:206`); add is all-or-nothing. There is no resize API. A node's queue lives inside its worker process (`loop_chain/3` MapQueue), not in the looper/Db.
- `%Supervisor{report_to: []}` exists with the comment "reserve for the future, not implemented" (`supervisor.ex:173`). Supervisor emits no telemetry (Pool and FunctionChain do).
- Worker info rows (fun spec, options, order, parent) are stored in Db and are the source for restarts, so hot-swap = update the row's spec + respawn under the same id/order.

## Goals / Non-Goals

**Goals:**

- One shared intensity-bounded restart path for standalone, group, and chain workers.
- A real graceful termination path (GenServer `terminate/2` runs; bounded wait, then force-kill) for stop and removals.
- Additive scale/bulk/replace APIs preserving existing shapes, orders, and the `error-contracts` taxonomy.
- Lifecycle observability (telemetry + `report_to`) emitted from the looper at the transitions that already handle crashes/restarts/removals.

**Non-Goals:**

- No distributed/cluster chain operation.
- No change to standalone restart-intensity semantics (shared code path must keep its current behavior and tests green).
- No changes to Pool or FunctionChain behavior.
- No new dependencies; no change to the Db table schemas beyond what bulk/resize helpers need.

## Decisions

### 1. Generalize intensity machinery; key budgets by `{parent, worker_id}`

Refactor `restart_with_intensity/3` into a parent-aware helper that takes the worker struct, its parent tuple, and a restart fun. Group `:one_for_one` checks the crashed worker's budget before `Group.restart_worker/2`; `:one_for_all` checks each respawned worker's budget individually (exhausted workers stay stopped and are logged/reported). Chain restart clauses do the same per replica via `Chain.restart_worker/2`. Budget state moves from bare `worker_id` keys to `{parent, worker_id}` keys so group/chain/standalone ids cannot collide. The auto-restart resume message generalizes from `{:restart_worker, id}` (standalone-only lookup) to `{:restart_worker, parent, id}` dispatched per parent type. Defaults stay 10/10/nil-opt-in, preserving standalone behavior exactly.

- Alternative considered: copy the standalone logic into group/chain restart clauses. Rejected: three copies of window/cooldown logic drift (exactly how group/chain ended up unbounded).

### 2. Graceful termination is per worker type, bounded, and synchronous

A shared `terminate_worker(pid, worker, mode, grace_ms)` in the looper:

- GenServer workers (`{:gen_server, _}` fun spec): `GenServer.stop(pid, :shutdown, grace)` inside a catch; on timeout/exit, `:kill`.
- Fun/MFA workers: send `{:super_worker_shutdown, ref}` (a documented cooperative message), wait up to a short cooperative window for process death via a monitor, then `Process.exit(pid, :shutdown)`, wait again, then `:kill`. Cooperative handling is best-effort for foreign fun loops; the bounded escalation guarantees termination.

Termination happens inside the partition looper before the removal/stop response (existing specs assert workers are dead when remove/stop returns), so a graceful removal can block its partition for at most `grace_ms` per worker batch. Removal APIs gain a trailing options argument (`shutdown: :kill | :graceful`, `grace: ms`, defaulting to current `:kill` behavior); `Supervisor.stop/3` type `:normal` maps to graceful for all owned workers, `:kill` unchanged. DOWNs arriving for gracefully stopped workers during removal are already-cleaned-row no-ops in existing DOWN handling.

- Alternative considered: asynchronous graceful shutdown (respond first, terminate later). Rejected: violates the existing "pid is dead when remove returns" contracts and races re-adding the same id.
- Alternative considered: GenServer.stop for all worker types. Rejected: plain fun loops do not serve `:sys` messages; they would always burn the full grace timeout.

### 3. Bulk add is a facade loop with per-worker outcomes, not a new looper protocol

`add_group_workers/4` and `add_chain_workers/4` iterate the existing single-add facade calls in the caller and collect `[{id, {:ok, id} | {:error, reason}}]`. Partial success is the contract (spec scenario); each add keeps its atomicity. No looper change, no new failure modes.

- Alternative considered: one looper message adding all workers atomically. Rejected: a single bad spec would roll back valid workers, and partition blocking grows with batch size; per-worker outcomes match `Group.kill_all_workers` precedent.

### 4. Resize reuses add/remove primitives; downscale order is deterministic

Group resize (`resize_group/5`): count via existing count API; scale-up spawns workers from a caller-supplied template spec with generated ids (template opts merge, id generated per worker); scale-down removes workers chosen by largest id first (ids are caller-visible and deterministic in tests), documented in the moduledoc. Chain-node resize (`scale_chain_worker/5`): scale-up adds replicas with the next `{:multi_workers, id, i}` indexes above the current maximum (all-or-nothing per `Chain.add_worker` semantics for the added batch via the existing multi-worker path); scale-down removes highest replica indexes first through the existing replica removal path, releasing the order only when the last replica goes. Both return the resulting count.

### 5. Hot-swap updates the Db spec row and respawns in the looper

New looper messages `replace_group_worker` / `replace_chain_worker`: look up the worker info (missing → `:worker_not_found`), build the new `Worker` from the caller's spec/options preserving id, parent, and (for chain) order, terminate the old pid (honouring the graceful option), spawn via the existing start paths, and replace the info row. Doing this in the looper keeps Db rows and the live process consistent under the partition's single-writer model; the facade validates options via `Worker.from_config/1` first so bad specs never kill a healthy worker.

- Alternative considered: facade-level remove + add. Rejected: the window between remove and add loses membership/routing and can reorder the chain; also two partition round-trips can interleave with crashes.

### 6. Auto-scaling is evaluated by the looper, triggered by worker queue reports

Chain-level policy option `auto_scale: [%{node: id, min: n, max: m, queue_threshold: q, cooldown_ms: c}]` validated in `Chain.Config`. The chain worker loop already tracks its MapQueue and backpressure waits; when its queue length crosses the threshold (on enqueue) or drains to empty (on processed), it sends the partition looper a lightweight `{:chain_autoscale, chain_id, node_id, queue_len}` message (the worker already carries supervisor/chain ids in its process dictionary). The looper owns policy state (last-scale timestamps per node), enforces min/max and cooldown, and performs scale operations through the same Db/spawn paths as manual resize. Scale failures are logged/reported; forwarding never depends on the outcome. Manual resize of an auto-scaled node resets its cooldown timestamp.

- Alternative considered: looper polling of queue lengths. Rejected: queues live in worker processes; polling would need new introspection plumbing and still races. Worker-reported signals are exact and free.
- Alternative considered: scaling from message counts in `Chain.Messaging`. Rejected: messaging sees dispatch, not backlog; completed/dropped messages distort the signal.

### 7. Events are emitted from the looper through one helper

`emit_lifecycle_event(state, event, metadata)` in the looper: emits `[:super_worker, :supervisor | event]` telemetry (measurements `%{count: 1}`) and sends `{:super_worker_event, event, metadata}` to each `report_to` target (pid directly; `{name, pid}` via `Process.whereis(name)`, skipping nil). Call sites are the existing transition points: worker DOWN/crash handling, successful restart, intensity exhaustion (in the shared intensity helper), removal clauses, replace, and scale operations. Emission is fire-and-forget and must never crash the looper (dead targets skipped, telemetry is no-op without handlers). Supervisor struct already carries `report_to`; partitions receive it via their existing state construction from the master.

- Alternative considered: emitting from facade functions. Rejected: crashes/restarts happen in the looper, not the caller; facade emission would miss automatic restarts entirely.

## Risks / Trade-offs

- [Risk] Intensity defaults (10 in 10s) now stop previously-unbounded group/chain crash loops → existing tests/users relying on infinite restart break. Mitigation: accepted BREAKING change, called out in proposal/changelog; docs show how to raise `:max_restarts`.
- [Risk] Graceful removal blocks a partition for up to the grace period → other workers on that partition stall. Mitigation: grace is bounded and opt-in (default stays `:kill` for removals; only `stop/:normal` and explicit graceful opts wait).
- [Risk] `{:super_worker_shutdown, ref}` cooperative message collides with a user worker's own protocol. Mitigation: message is a distinctly-namespaced tuple; unknown-message fun loops ignore it and fall through to exit escalation.
- [Risk] Auto-scale flapping under bursty load. Mitigation: cooldown + min/max bounds in policy (spec-pinned), scale operations serialized in the looper.
- [Risk] Downscale victim selection (largest id) surprises users with meaningful ids. Mitigation: documented deterministic rule; template/resize docs state it explicitly.
- [Risk] `report_to` targets that are slow/dead. Mitigation: bare `send/2` to pids never blocks; named targets resolved per event and skipped if unregistered.

## Migration Plan

1. Land in dependency order: shared intensity + events emission points → graceful termination → bulk/resize → hot-swap → auto-scale, each with regression tests before/with its fix.
2. `CHANGELOG.md` BREAKING entries for intensity onset and `:normal` stop semantics; guides/moduledocs updated in the same change. No config-file format changes (`auto_scale` is a new optional chain option; absent = disabled, current behavior).
3. Rollback: revert the change; no persisted state beyond Db rows created by new APIs (extra workers/groups simply stop being managed). The `:super_worker_shutdown` message and new telemetry events are additive.
