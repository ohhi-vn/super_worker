# Proposal

## Why

SuperWorker's public surfaces (Supervisor group/chain/standalone, Pool, FunctionChain, ConfigLoader) have grown capability-by-capability, so expected-failure shapes, validation shapes, and crash/raise/exit handling differ per surface: e.g. `:not_found` vs `:worker_not_found` vs `{:not_found, id}`, `{:invalid, _}` (Pool) vs `{:invalid_options, _}` (Supervisor), and `{:spawn_failed, _}` present in some adds but lossy in others. Inspection also shows quality drift (`mix format --check-formatted` fails on 2 files, `mix credo --strict` reports 3 issues, no CI workflow), no workload suite for the Pool, and many tests synchronized with fixed `Process.sleep/1` instead of deadline polling. This change audits the whole codebase, standardizes error contracts (breaking where shapes conflict), fixes the highest-risk error-handling defects found, and locks the result in with regression + two-tier workload tests.

## What Changes

- Audit all capabilities (Supervisor group/chain/standalone, Pool, FunctionChain + adapters, ConfigLoader) for error-handling and code-quality defects, ranked by risk (caller crash/hang > lost cause/silent drop > inconsistent shape > style). Fix the highest-risk findings in this change; record lower-risk findings as follow-ups rather than expanding scope.
- **BREAKING** Standardize public error shapes under one taxonomy owned by `ErrorHandler`/documented contracts: a single not-found family, a single invalid-options/config family, spawn/start failures that preserve the original cause, and timeout/unavailable/already-exists families — applied consistently across Supervisor, Pool, FunctionChain adapters, and ConfigLoader. Callers matching legacy bare `:not_found` or legacy validation tuples will break.
- Harden expected-failure paths: expected errors (invalid opts, missing/duplicate/dead worker, pool missing/overloaded/circuit-open, callback/middleware/finished-callback failure, invalid step returns, throws/exits in user funs) return `{:error, reason}` without crashing or hanging the caller or the owning process where the spec says the owner stays available; no unbounded wait on a public request/response path; no silent swallow — drops/failures are logged and, where telemetry already exists, emitted.
- Code-quality cleanup scoped to touched/audited code: `mix format --check-formatted` and `mix credo --strict` pass; oversized-module splits are out of scope unless a split is required to fix a defect safely.
- Regression tests: for every defect fixed, a test that fails before and passes after, covering the previously-crashing/hanging/lossy path and the new standardized shape.
- Workload tests in two tiers: (a) a small deterministic smoke-workload tier that runs in the default `mix test` suite, and (b) a larger tagged `:workload` tier (opt-in via `mix test --only workload`) covering the missing areas — notably Pool submission/backpressure/retry/crash under load and ConfigLoader boot at scale — plus replacing fixed-sleep synchronization in the workload/stress tests touched with bounded deadline polling.
- Document the standardized shapes and the breaking change in moduledocs/guides and `CHANGELOG.md`.

## Capabilities

### New Capabilities

- `error-contracts`: the cross-cutting public error taxonomy — result-tuple shapes per failure family, cause preservation, caller/owner safety on expected failures, no-hang/no-silent-drop rules — that every public surface conforms to.
- `workload-testing`: the two-tier workload-test contract — what runs by default vs under the `:workload` tag, scale budgets, and determinism rules (bounded polling, no fixed-sleep synchronization) for workload/stress tests.

### Modified Capabilities

- `supervisor-group`: error/validation/not-found requirements conform to the standardized taxonomy (breaking legacy shapes).
- `supervisor-chain`: kill/read/restart not-found and validation error requirements conform to the standardized taxonomy (breaking legacy `:not_found` shapes).
- `supervisor-standalone`: validation and spawn-failure requirements conform to the standardized taxonomy (cause-preserving shapes applied uniformly).
- `pool`: validation and submission-failure requirements conform to the standardized taxonomy (breaking `{:invalid, _}`/`{:missing, _}` legacy shapes where they conflict).
- `function-chain`: adapter failure requirements conform to the standardized taxonomy (exception/throw/exit and invalid-return shapes).

## Impact

- Affected code: `lib/supervisor/` (`supervisor.ex`, `looper.ex`, `group.ex`, `chain/`, `error.ex`, `error/error_handler.ex`, `validator.ex`, `api_helper.ex`, `utils/utils.ex`, `db/`), `lib/pool/` (`pool.ex`, `partition.ex`, `worker_proc.ex`, `middleware*`, `function_chain.ex`, `task_worker.ex`), `lib/function_chain.ex` + `lib/function_chain/executor.ex`, `lib/config_loader/` (`parser.ex`, `bootstrap.ex`, `config_parser.ex`).
- Affected tests: `test/standart_test/`, `test/pool/`, `test/function_chain/`, `test/config_loader/` (regressions); `test/workload_test/` (+ new Pool/ConfigLoader workload files), `test/stress_test/`, `test/property_test/` (tiering/determinism). `test/test_helper.exs` gains `:workload` exclusion by default.
- APIs: **BREAKING** — public `{:error, reason}` reasons are standardized; see `error-contracts` spec for the target taxonomy and migration notes in `CHANGELOG.md`. No new runtime dependencies.
- Quality gates: `mix format --check-formatted`, `mix credo --strict`, `mix test` (default tier), `mix test --only workload`, and `mix dialyzer` where applicable must pass at the end of apply.
