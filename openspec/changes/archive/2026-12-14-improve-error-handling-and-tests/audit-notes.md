# Audit notes — improve-error-handling-and-tests

Evidence from probes (`mix run` scripts), code reading, and test-suite runs on the pre-change tree.

## Baseline

- `mix test`: **771 passed** (733 tests, 25 doctests, 13 properties), 87s. Exit 0.
- `mix format --check-formatted`: **fails** on `lib/supervisor/group.ex`, `test/standart_test/group_test.exs`.
- `mix credo --strict`: **3 issues** — implicit-try at `lib/supervisor/looper.ex:956` (`do_start_standalone/2` GenServer clause) and `lib/supervisor/group.ex:379` (`register_worker_name/1`); exception-naming consistency for `SuperWorker.FunctionChain.NotResumableError`.
- `mix dialyzer` after apply: **36 errors, identical to baseline modulo line numbers (zero new)**.
- `mix dialyzer` baseline: **36 pre-existing errors, exit 2** (`done (warnings were emitted)`), concentrated in `lib/supervisor/looper.ex` (28), `lib/config_loader/bootstrap.ex` (6), `lib/supervisor/chain/chain.ex` (2). Full baseline saved as `baseline-dialyzer.out` beside these notes; task 7.2 compares against it and only requires fixing errors in touched modules.

## Rank 1 — caller crash / hang (fix in this change)

| # | Finding | Evidence | Fix |
|---|---------|----------|-----|
| F1 | FunctionChain step `throw`/`exit` propagates to caller despite default `rescue_exceptions: true`; only `raise` is rescued | Probe: `FC run throw: CAUGHT throw :thrown`; `exit` likewise. `do_invoke/7` (`lib/function_chain.ex:510-520`) has `rescue` only | Add `catch kind, reason` in `do_invoke/7`: rescued → `{:error, {kind, reason}}`; `rescue_exceptions: false` → re-raise same kind |
| F2 | `when`/`unless` predicate `throw` propagates | Probe: `FC when throw: CAUGHT throw :pw`. `safe_predicate/2` (`lib/function_chain.ex:704`) rescue-only | Add `catch` → `{:error, {kind, reason}}` |
| F3 | Parallel branch `throw` kills the **caller process** (linked `Task.async_stream`, `run_parallel/4` rescue-only) | Probe: caller died with `{:nocatch, :t1}` EXIT | Fixed by F1 inside branch runs + `catch` in the branch fun; `join` fun and `on_skip` fun also wrapped |
| F4 | `Sup.add_group(sup, id: :g)` (no `:restart_strategy`) raises `KeyError` in the caller | Probe: `RAISED KeyError "key :restart_strategy not found"`. `validate_restart_strategy/1` (`lib/supervisor/group.ex:447`) dot-accesses a plain map before `to_struct/1` applies the struct default | Default missing strategy to `:one_for_all` (the `%Group{}` default) in validation |

## Rank 2 — lost cause / silent drop (fix in this change)

| # | Finding | Evidence | Fix |
|---|---------|----------|-----|
| F5 | `ApiHelper.api_receiver/2` timeout surfaces as `:api_timeout` on public facade calls; `call_master/3` timeout exits surface as `:supervisor_not_responding` | `lib/supervisor/api_helper.ex:38`, `lib/supervisor/supervisor.ex:1285` | Timeout family is `:timeout`: helper returns `{:error, :timeout}`; `call_master` maps `{:timeout, _}` exits to `:timeout` |

## Rank 3 — inconsistent public shapes (fix in this change; BREAKING)

| # | Finding | Current | Target |
|---|---------|---------|--------|
| F6 | Pool validation | `{:error, {:missing, :name}}`, `{:error, {:invalid, {k, v}}}` (`lib/pool/pool.ex:461-585`) | `{:error, {:invalid_options, {:missing, :name}}}` / `{:error, {:invalid_options, {k, v}}}` |
| F7 | Pool FunctionChain worker init | `{:missing, :chain}`, `{:invalid, _}`, `{:invalid_worker_opts, _}` (`lib/pool/function_chain.ex:46-72`) | `{:invalid_options, _}` family |
| F8 | Chain options validation | `{:error, {:invalid_restart_strategy, _}}`, `{:invalid_send_type, _}`, `{:invalid_callback, _}`, `{:invalid_queue_length, _}` (`lib/supervisor/chain/config/config.ex:42-73`) | `{:error, {:invalid_options, {:invalid_*, _}}}` (detail preserved) |
| F9 | Worker `from_config` option errors | `{:error, [{:error, {:invalid, {k, v}}}]}` list-shaped (`lib/supervisor/worker/worker.ex:158,138`); invalid type → bare string reason | `{:error, {:invalid_options, [{k, v}]}}` / `{:invalid_options, {:type, t}}` |
| F10 | `Sup.list_groups/list_chains/list_standalone_workers/supervisor_info` on missing supervisor | `{:error, :not_running}` (`call_master/3`, `supervisor.ex:1288`) while other facade ops return `:supervisor_not_found` | `:supervisor_not_found` (`stop/3` keeps documented `:not_running`) |
| F11 | Looper returns raw Db `{:error, :not_found}` for remove_group (missing group), remove_group_worker (missing group), remove_chain (missing chain), remove_chain_worker (missing chain), broadcast to missing group; `worker_lookup_error/2` has no chain clause so `get_pid_chain_worker` missing chain leaks `:not_found` | Probes: all returned `{:error, :not_found}` (`lib/supervisor/looper.ex:199-204, 386-391, 456-461, 479-484, 550-555, 899-901`) | `:group_not_found` / `:chain_not_found` / `:worker_not_found` per-resource at the looper boundary |
| F12 | `send_to_chain` missing chain | `{:error, :cannot_send}` (`looper.ex:339`; also leaks Db `:not_found` in log line above it) | `{:error, :chain_not_found}` |
| F13 | Duplicate group/chain add | bare `{:error, :already_exists}` (`looper.ex:618, 643`) | `:group_already_exists` / `:chain_already_exists` |
| F14 | ConfigLoader bare atoms | `{:error, :missing_supervisor_id}`, `{:error, :invalid_config_format}`, `{:error, :invalid_child}` (`bootstrap.ex:56,77,207`); `Parser.parse/1` non-list → `:invalid_config_format` (`parser.ex:116`); detailed parser reasons (`{:invalid_groups,_}`, `{:group_parsing_errors,_}`…) surface raw | Facade returns `{:error, {:invalid_options, detail}}` with original reason preserved as detail; aggregated `{:children_start_errors, _}` etc. kept as details |
| F15 | `Chain.kill_worker/get_worker` specs say `{:error, :not_found}` | `lib/supervisor/chain/chain.ex:64,185` specs + internal returns | Public spec → `:worker_not_found`; internal Db returns unchanged, Chain functions translate (they are called by looper with valid tables; direct struct use still requires a live table — documented internal precondition, not changed) |

Already conforming (verified by probe/reading, no change): standalone/group worker_not_found + spawn_failed cause preservation (`group.ex:271-315` catch-all), chain messaging finished-callback via `Utils.safe_call/3` (`messaging.ex:136-149`), Pool run/cast/info/stop families, FunctionChain adapter meta-stripping, Group unknown-option rejection.

## Rank 4 — style (fix only in touched files)

- Format failures (2 files) and credo implicit-try (2) — fix in task 7.1.
- Credo exception-naming: keep public `NotResumableError`; adjust Credo config instead of renaming (design Decision 7).

## Deferred / out of scope (recorded, not fixed here)

- Pool silently ignores unknown options in `Pool.validate/1` (probe: `bogus: 1` accepted). FunctionChain.new documents warn-and-ignore for unknown keys; Pool unknown-key rejection is a behavior decision beyond shape standardization — deferred.
- `Parser` moduledoc example shows groups as list-of-keyword-lists, but `parse_group/2` expects `{id, config}` tuples (`parser.ex:185`). Doc example fix included in 7.4 guides pass if touched; parser behavior unchanged.
- Oversized modules (`supervisor.ex` 1423 LOC, `looper.ex` 1225, `function_chain.ex` 1199) — no splits (proposal non-goal).
- No CI workflow exists — adding one is outside this change's tasks (local gates only).
- Chain/Group struct-level functions raise `ArgumentError` on a dead ETS table — internal precondition (looper always passes live tables); public facade paths are covered by F11.
- Pre-existing test sleep synchronization outside workload/stress files — only touched files converted (tasks 6.5).
- Remaining `Process.sleep/1` in workload/stress files are load-generator pacing (broadcast interval, churn crash interval, retry backoff in `send_with_retry`, sustained-load crash interval) and poll-loop intervals inside `wait_until` helpers — not assertion synchronization. All assert-preceding sleeps in the retagged files were converted to bounded polling (pid-change waits for crash/restart, since the pre-crash pid row lingers until DOWN handling).

## Appendix — public surface inventoried

- `SuperWorker.Supervisor` facade: start/start_link/start_with_config/running?/stop, introspection (supervisor_info, list_groups/chains/standalone_workers, running_supervisors), standalone (add/send/remove/get_pid), group (add/broadcast/send/random/remove/restart/count/exists/get_pid), chain (add/add_worker/send/count/remove/remove_worker/get_pid) — probed live (probe3) for missing-resource and invalid-option shapes.
- `SuperWorker.Supervisor.Group` / `Chain` / `Worker` / `Validator` / `Chain.Config` / `ErrorHandler` / `Error` / `ApiHelper` / `Utils` / `Db` (internal): check_options, get/count/exists, add/restart/remove/kill, broadcast/send.
- `SuperWorker.Pool`: start_link/run/run_async/await/cast/stop/info/validate/via; `TaskWorker`, `WorkerProc`, `Partition`, middleware + circuit breaker, `Pool.FunctionChain` init/handle_job.
- `SuperWorker.FunctionChain`: new/add/add_parallel/add_branch/override_args/run/resume; `Executor` run/drop_meta/valid_*; adapters `Supervisor.FunctionChain` (chain_node_fun/job_loop) — probed for throw/exit/raise in steps, predicates, parallels.
- `SuperWorker.ConfigLoader.Parser/Bootstrap/ConfigParser`: parse, start_supervisor, load/load_one — probed with correct `{id, config}` tuple format and invalid variants.


## Task 7.3 verification

Remaining bare `:not_found`/`{:already_exists}` in `lib/` are internal contracts with boundary translation, verified by reading each site: checkpoint store callback (`store.ex`, `store/ets.ex`) translated by `FunctionChain.resume/2` to `{:error, {:no_checkpoint, run_id}}`; `TermStorage` reads translated by Pool to `:pool_not_found`; `Db`/`MapQueue`/`CircuitBreaker`/`Looper` DOWN-handling internal returns; `ErrorHandler` generic fallbacks (kept for helper compatibility, public callers pass a resource). No public facade emits bare `:not_found`, `{:invalid, _}`, or `{:missing, _}` (outside the standardized `{:invalid_options, {:missing, _}}` detail).
