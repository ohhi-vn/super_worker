# Tasks

## 1. Restart intensity parity and lifecycle events core

- [x] 1.1 Write failing regression tests: group and chain workers stop restarting after `:max_restarts` within `:max_seconds`, restart budgets are per-worker, and `:auto_restart_time` resume works for group/chain — verify the new tests fail on current code (unbounded restart) via `mix test test/standart_test/group_test.exs test/standart_test/chain_test.exs`
- [x] 1.2 Generalize looper intensity machinery (`restart_with_intensity`, timestamps keyed by `{parent, worker_id}`, generalized `{:restart_worker, parent, id}` resume) and wire group `:one_for_one`/`:one_for_all` and chain restart clauses through it, preserving standalone behavior — verify `mix test test/standart_test/standalone_test.exs test/standart_test/fault_tolerance_test.exs` still passes
- [x] 1.3 Add the looper `emit_lifecycle_event` helper (telemetry `[:super_worker, :supervisor, ...]` + `report_to` messages, dead-target safe) wired at crash, restart, and intensity-exhaustion sites — verify new telemetry/`report_to` assertions in the group/chain regression tests pass and `mix test test/standart_test/group_test.exs test/standart_test/chain_test.exs` passes

## 2. Graceful shutdown and removal

- [x] 2.1 Write failing regression tests: graceful removal runs a GenServer worker's `terminate/2`, an unresponsive worker is force-killed after the grace period without hanging the caller, and `Supervisor.stop(sup, :normal)` terminates gracefully instead of warning/falling back — verify tests fail on current code via `mix test test/standart_test/group_test.exs test/standart_test/chain_test.exs`
- [x] 2.2 Implement shared `terminate_worker` in the looper (GenServer.stop for GenServer workers; cooperative `{:super_worker_shutdown, ref}` → `:shutdown` exit → `:kill` escalation for fun/MFA workers, all bounded by grace), route `shutdown(state, :normal)` and group/chain removal clauses through it via trailing `shutdown: :kill | :graceful` facade opts (default `:kill`) — verify `mix test test/standart_test/group_test.exs test/standart_test/chain_test.exs test/standart_test/standalone_test.exs` passes and no worker rows/routing remain after graceful removal
- [x] 2.3 Document graceful options and the cooperative shutdown message in Supervisor/Group/Chain moduledocs and update the `stop/3` docs (remove "not implemented") — verify documented shapes match behavior exercised in 2.1 tests

## 3. Bulk add, resize, and hot-swap APIs

- [x] 3.1 Write failing regression tests for bulk add per-worker outcomes, group resize up/down preserving existing pids, chain-node resize preserving order/routing, and group/chain worker replacement (including missing-worker errors) — verify tests fail on current code via `mix test test/standart_test/group_test.exs test/standart_test/chain_test.exs`
- [x] 3.2 Implement facade bulk add (`add_group_workers`, `add_chain_workers`) as caller-side loops over single-add APIs returning per-worker outcomes, and group resize (template spec scale-up, deterministic largest-id-first scale-down) — verify group bulk/resize tests pass via `mix test test/standart_test/group_test.exs test/workload_test/smoke_supervisor_test.exs`
- [x] 3.3 Implement chain-node resize (`scale_chain_worker`) reusing replica add/remove paths (next-index scale-up, highest-index scale-down, order release only at zero) — verify chain scaling tests pass via `mix test test/standart_test/chain_test.exs test/standart_test/chain_membership_test.exs`
- [x] 3.4 Implement looper hot-swap (`replace_group_worker`, `replace_chain_worker`): validate via `Worker.from_config/1` before touching the live worker, terminate old pid (honouring graceful opt), respawn under same id/parent/order, replace the Db info row — verify replacement tests pass via `mix test test/standart_test/group_test.exs test/standart_test/chain_test.exs`
- [x] 3.5 Emit lifecycle events for bulk/resize/replace outcomes (reuse 1.3 helper) and document the new APIs in moduledocs — verify event assertions pass in the 3.1 tests

## 4. Chain auto-scaling

- [x] 4.1 Write failing regression tests for policy validation (invalid min/max/threshold/cooldown rejected with `{:invalid_options, _}`), backlog-triggered scale-up within bounds, drained scale-down to the minimum, and forwarding surviving a failed scale-up — verify tests fail on current code via `mix test test/standart_test/chain_test.exs`
- [x] 4.2 Add and validate the chain `auto_scale` option in `Chain.Config` (per-node policies with min/max/queue_threshold/cooldown) — verify invalid-policy tests pass via `mix test test/standart_test/chain_config_test.exs`
- [x] 4.3 Implement worker→looper queue signals on enqueue-overflow and drain, looper policy evaluation (cooldown timestamps, min/max enforcement, manual-resize resets cooldown), and scale actions through the 3.3 resize paths with failure isolation — verify auto-scale tests pass via `mix test test/standart_test/chain_test.exs test/workload_test/smoke_supervisor_test.exs`
- [x] 4.4 Add workload coverage: tagged chain auto-scale-under-load test (sustained backlog scales up then down, all messages complete in order) using polling synchronization — verify `mix test --only workload test/workload_test/chain_workers_test.exs` passes

## 5. Docs, guides, and full verification

- [x] 5.1 Update `guides/supervisor/SUPERVISOR_GUIDE.md` and README (remove implemented planned features), and add BREAKING entries to `CHANGELOG.md` (intensity onset for group/chain, `:normal` stop semantics) — verify no guide example contradicts the new APIs/shapes via grep for `not implemented` graceful-stop wording
- [x] 5.2 Run quality gates on touched code — verify `mix format --check-formatted` and `mix credo --strict` pass
- [x] 5.3 Run Dialyzer and compare against the pre-change baseline (36 errors in looper/bootstrap/chain) — verify no new errors appear in the modules this change edited
- [x] 5.4 Run the full verification set — verify `mix test`, `mix test --only workload`, and `mix test --only property` all pass
- [x] 5.5 Validate the change artifacts — verify `openspec validate "improve-group-chain-worker-support" --strict` passes

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived result (deltas for `supervisor-group` and `supervisor-chain` merged into main specs).
