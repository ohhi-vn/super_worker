# Tasks

## 1. Audit and baseline

- [x] 1.1 Inventory every public function in Supervisor (`lib/supervisor/supervisor.ex`, `looper.ex`, `group.ex`, `chain/`, `api_helper.ex`), Pool (`lib/pool/pool.ex` + workers/middleware), FunctionChain + adapters (`lib/function_chain.ex`, `lib/supervisor/function_chain.ex`, `lib/pool/function_chain.ex`), and ConfigLoader (`lib/config_loader/`): record current failure shapes and raise/exit/hang/silent-drop paths in a per-function mapping table (old shape → target `error-contracts` shape), and verify the table covers all public `@spec` functions by cross-checking `grep -rn "def " lib` against `mix usage_rules.docs` output for the public modules
- [x] 1.2 Rank audit findings (caller crash/hang > lost cause/silent drop > inconsistent shape > style) and record which findings this change fixes vs defers, and verify the ranking is written down in the audit notes with file:line for each fixed finding
- [x] 1.3 Capture the quality/test baseline (`mix format --check-formatted`, `mix credo --strict`, `mix test`, `mix dialyzer`) and record pre-existing failures separately from regressions this change introduces, and verify baseline outputs are saved in the audit notes

## 2. Error taxonomy core

- [x] 2.1 Extend `SuperWorker.Supervisor.ErrorHandler` with the standardized families (`:<resource>_not_found`, `:<resource>_already_exists`, `invalid_options/1`, `spawn_failed/1`, timeout) and update its `@type`/`@spec`s, and verify `test/standart_test/error_handler_test.exs` passes with new-family cases added
- [x] 2.2 Update `SuperWorker.Error` messages/typespecs to match the taxonomy, and verify `mix test test/standart_test/error_handler_test.exs` and compile-with-warnings-as-errors pass

## 3. Supervisor group, chain, and standalone fixes

- [x] 3.1 Write failing regression tests first for each Supervisor finding from the audit (legacy `:not_found` leaks, bare `:spawn_failed` cause loss, callback `apply/3` crashes/hangs, unbounded request waits), and verify each new test fails on current code for the expected reason
- [x] 3.2 Fix Group paths (`lib/supervisor/group.ex`, `looper.ex` group clauses): translate internal not-found/invalid results to the taxonomy at the boundary, preserve spawn causes, route user callbacks through `Utils.safe_call/3`, and verify `mix test test/standart_test/group_test.exs test/standart_test/error_handler_test.exs` passes
- [x] 3.3 Fix Chain paths (`lib/supervisor/chain/chain.ex`, `chain/messaging/messaging.ex`, `db/db.ex` boundary): `kill_worker` and reads return `{:error, :worker_not_found}`, invalid options return `{:error, {:invalid_options, _}}`, finished-callback failures preserve `{kind, reason}`, and verify `mix test test/standart_test/chain_test.exs test/standart_test/chain_regression_test.exs test/standart_test/chain_contract_test.exs` passes
- [x] 3.4 Fix Standalone paths (`looper.ex` standalone clauses, `supervisor.ex` facade): uniform `:worker_not_found` / `:worker_already_exists` / `{:invalid_options, _}` / cause-preserving `{:spawn_failed, _}`, no caller crash on spawn failure, and verify `mix test test/standart_test/standalone_test.exs test/standart_test/fault_tolerance_test.exs` passes
- [x] 3.5 Update Supervisor moduledoc error-shape documentation (`lib/supervisor/supervisor.ex`, `group.ex`, `chain/chain.ex`) to the taxonomy, and verify doctest-style examples in the touched moduledocs match actual return values via `mix test` (doctests where enabled)

## 4. Pool fixes

- [x] 4.1 Write failing regression tests for Pool findings (legacy `{:invalid, _}`/`{:missing, _}` validation shapes, any caller crash/hang on missing/unavailable pool, callback/middleware cause loss), and verify each new test fails on current code for the expected reason
- [x] 4.2 Change `Pool.validate/1` (`lib/pool/pool.ex`) to return `{:error, {:invalid_options, detail}}` for all invalid/missing options including circuit-breaker options, update `test/pool/` expectations, and verify `mix test test/pool/api_test.exs` passes
- [x] 4.3 Audit and fix remaining Pool expected-failure paths (`partition.ex`, `worker_proc.ex`, `middleware.ex`, `middleware/*`, `task_worker.ex`, `function_chain.ex`): standardized reasons, preserved causes, callback crashes logged+telemetry without breaking the pool, and verify `mix test test/pool` passes
- [x] 4.4 Update `SuperWorker.Pool` moduledoc error-shape docs to the taxonomy, and verify documented shapes match actual `run`/`start_link`/`info`/`stop` returns in the updated `test/pool/api_test.exs` cases

## 5. FunctionChain, adapters, and ConfigLoader fixes

- [x] 5.1 Write failing regression tests for FunctionChain/adapter findings (raising/throwing/exiting steps crashing owners, invalid-return lossiness) and ConfigLoader findings (inconsistent validation shapes, partial-boot error loss), and verify each new test fails on current code for the expected reason
- [x] 5.2 Fix FunctionChain core (`lib/function_chain.ex`, `lib/function_chain/executor.ex`) so raise/throw/exit and invalid returns surface in the documented preserved-cause forms under both `rescue_exceptions` settings, keeping construction-time `ArgumentError`s, and verify `mix test test/function_chain test/standart_test/function_chain_test.exs` passes
- [x] 5.3 Fix adapters (`lib/supervisor/function_chain.ex`, `lib/pool/function_chain.ex`) so a failing/raising chain returns `{:error, _}` to caller/callback and the owner stays available, and verify `mix test test/workload_test/function_chain_test.exs test/pool/function_chain_test.exs` passes
- [x] 5.4 Fix ConfigLoader (`lib/config_loader/parser.ex`, `bootstrap.ex`, `config_parser.ex`) to conform to the taxonomy (invalid-options family, aggregated boot errors preserving per-child causes, no partial-boot state on failure), and verify `mix test test/config_loader` passes

## 6. Regression and workload test tiers

- [x] 6.1 Add a shared bounded-polling helper (`wait_until/2` with deadline + informative `flunk`) under `test/support/`, and verify it is used by at least one converted workload test with no fixed sleep before the assertion
- [x] 6.2 Tier the suites: exclude `:workload` by default in `test/test_helper.exs`, retag the large existing workload/stress tests as `:workload`, and add small default-tier smoke workload tests per capability, and verify plain `mix test` runs only the smoke tier (`mix test --trace` shows no `:workload` tests) while `mix test --only workload` runs the large tier
- [x] 6.3 Add Pool workload suites (default smoke + tagged bursty-submit/overload/crash-storm tier) using completion/count/ratio assertions and explicit ExUnit timeouts, and verify `mix test --only workload test/workload_test/pool_workers_test.exs` (path TBD during apply) passes
- [x] 6.4 Add ConfigLoader workload suite (tagged; boot a large config-declared tree, reachability, clean shutdown) using polling synchronization, and verify `mix test --only workload` over the new file passes
- [x] 6.5 Convert fixed-sleep synchronization to polling in the workload/stress tests touched by this change (at minimum the files retagged in 6.2–6.4), and verify no converted test asserts after a bare fixed `Process.sleep/1` and the tagged tier passes on a repeat run

## 7. Quality gates, docs, and integration verification

- [x] 7.1 Run `mix format` (fixes the 2 currently unformatted files) and resolve the 3 `mix credo --strict` findings per design Decision 7, and verify `mix format --check-formatted` and `mix credo --strict` both pass
- [x] 7.2 Run `mix dialyzer` and fix errors in touched modules (pre-existing unrelated errors recorded as follow-ups), and verify no new Dialyzer errors appear in the modules this change edited
- [x] 7.3 Grep-verify no public module still emits legacy shapes (`:not_found` bare, `{:invalid,`, `{:missing,` outside documented internal contracts) and verify the grep output matches the audit mapping table's target column
- [x] 7.4 Update `CHANGELOG.md` with an Unreleased **BREAKING** entry listing every old → new error shape, and update affected guides under `guides/` whose examples show changed shapes, and verify a grep for legacy shapes in `guides/` returns only changelog/history mentions
- [x] 7.5 Run the full verification set — `mix test`, `mix test --only workload`, `mix test --only property` — and verify all pass (or only pre-existing baseline failures from 1.3 remain, explicitly noted)
- [x] 7.6 Validate the change artifacts and verify `openspec validate "improve-error-handling-and-tests"` passes

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived result (main specs for `error-contracts`/`workload-testing` created; deltas for `pool`, `supervisor-group`, `supervisor-chain`, `supervisor-standalone`, `function-chain` merged).
