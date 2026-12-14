# Design

## Context

See `proposal.md` for motivation and the delta specs for requirements. Observed state that shapes the approach:

- Five spec capabilities exist (`function-chain`, `pool`, `supervisor-chain`, `supervisor-group`, `supervisor-standalone`); ConfigLoader has no spec. Error shapes already standardized in places (standalone/group specs mandate `:worker_not_found`, `{:spawn_failed, _}`), but legacy shapes remain elsewhere (chain `kill_worker` → `{:error, :not_found}`, Pool validation → `{:invalid, _}`/`{:missing, _}`, internal `:not_found` in `lib/supervisor/db/db.ex`, `chain/messaging.ex`, `looper.ex`).
- Reusable safety primitives already exist: `SuperWorker.Supervisor.Utils.safe_call/1,3` (normalizes throw/raise/exit to `{:error, {kind, reason}}`), `SuperWorker.FunctionChain.Executor` (`run/3`, `drop_meta/1`, `valid_*?` guards), `SuperWorker.Supervisor.ErrorHandler` (typed families), and Pool's `catch`-based `run/3` timeout mapping.
- Quality baseline: `mix format --check-formatted` fails on `lib/supervisor/group.ex` and `test/standart_test/group_test.exs`; `mix credo --strict` reports 2 implicit-`try` findings (`looper.ex:956`, `group.ex:379`) and 1 exception-naming consistency finding (`NotResumableError`). No CI workflow exists.
- Tests: workload suites exist for group/chain/standalone/FunctionChain and a stress suite, but none for Pool or ConfigLoader; synchronization is heavily fixed-`Process.sleep/1`; property tests cover mainly `MapQueue`/`Worker`, with `@tag :property` not excluded by default in `test/test_helper.exs` (bare `ExUnit.start()`).

## Goals / Non-Goals

**Goals:**

- One documented public error taxonomy, enforced at public boundaries, with causes preserved.
- Every fix proven by a regression test that fails before the fix.
- Two-tier workload coverage for all capabilities, synchronized by bounded polling.
- `format`, `credo --strict`, default `mix test`, and `--only workload` all green at the end.

**Non-Goals:**

- No splitting of oversized modules (`supervisor.ex`, `looper.ex`, `function_chain.ex`) unless a fix requires it.
- No new runtime dependencies, no new public features, no distribution/persistence work.
- No wholesale rewrite of every sleep-based test in the repo; determinism fixes apply to workload/stress tests and any test touched by a regression fix.
- No internal-contract breakage: checkpoint-store and internal ETS/queue helpers keep their documented returns; only public boundaries change.

## Decisions

### 1. Audit-first, with a per-function mapping table

Before editing code, produce an inventory of every public function across Supervisor, Pool, FunctionChain (+adapters), and ConfigLoader: its current failure shapes, raise/exit/hang paths, and its target shape under the taxonomy. Sources: the delta specs, moduledocs, and pattern searches (`raise`, `catch`, bare `receive`, `:not_found`, `:invalid`, `:spawn_failed`, `apply(` on user input). Findings are ranked: caller crash/hang > lost cause/silent drop > inconsistent shape > style. Only the first three ranks are fixed in this change; style findings are fixed only in files already touched.

- Alternative considered: fix shapes module-by-module ad hoc. Rejected: the same legacy shape hides in several layers (Db → Looper/Group → Supervisor API); without the table, a rename in one layer silently diverges from another.

### 2. Translate at the public boundary, extend `ErrorHandler` as the single vocabulary

Internal layers keep working shapes; each public module translates to the taxonomy using extended `ErrorHandler` helpers (not-found/already-exists per resource, `invalid_options/1`, `spawn_failed/1`, timeout). Typespecs (`@type error_reason`, `@spec`s) are updated in the same commit as each rename so Dialyzer catches missed call sites.

- Alternative considered: rename internal returns everywhere (e.g. Db returning `:worker_not_found`). Rejected: Db/Messaging serve group, chain, and standalone uniformly; resource identity is known only at the boundary, and internal churn risks ETS-row semantics the specs already pin down.

### 3. Construction-time programmer errors raise; runtime expected failures return

Structurally invalid specs at construction (`FunctionChain.new/add` step validation, adapter `bridge_state!`, pool worker init) keep raising `ArgumentError` (or returning init errors where OTP requires), because there is no running process to report to. Everything after successful construction returns `{:error, _}`. This preserves existing documented behavior and the `function-chain` spec's adapter contracts.

- Alternative considered: convert all raises to error tuples. Rejected: construction has no caller-visible return channel in several APIs (e.g. `chain_node_fun/2` returns a fun), and silently accepting bad specs defers failures to message time.

### 4. Cause preservation via existing normalizers

User funs/callbacks are invoked through the existing normalizers (`Utils.safe_call/3`, `Executor.run/3`, Pool `TaskWorker`/`WorkerProc` classification) rather than new try/catch wrappers. Where a call site hand-rolls `apply(m, f, a)` without normalization (e.g. callback invocation in `group.ex`, `looper.ex`, `chain/messaging.ex`), route it through `safe_call` and map the result to the boundary shape, logging `{kind, reason}`.

- Alternative considered: new shared `Callback` module. Rejected: `safe_call` already has the contract and tests; a parallel abstraction adds migration risk for no gain.

### 5. Bounded waits on request/response paths only

Audit every `receive`/`GenServer.call` on a caller-visible path: request/response waits get (or keep) an explicit timeout mapped to `{:error, :timeout}`; long-lived server loops (worker loops, partition/chain loops) stay unbounded in `receive` but must handle unknown messages without crashing and must not exit on idle timeout unless their spec says so (chain idle workers already must not).

- Alternative considered: timeouts on all receives. Rejected: would break the idle-worker and job-loop specs and turn healthy servers into crash loops.

### 6. Two-tier workload tests with a shared polling helper

`test/test_helper.exs` excludes `:workload` by default. Default tier: small-count smoke workload per capability (including new Pool and ConfigLoader smoke tests) inside the normal `mix test`. Tagged tier: the existing large workload/stress tests retagged `:workload`, plus new Pool (bursty submit, overload promptness, crash storm) and ConfigLoader (large tree boot) suites. A shared `wait_until/2` helper in `test/support/` polls observable state (worker counts, queue drains, pid death, pool `info`) with a deadline and `flunk`s with the last observed state; workload/stress tests touched by this change use it instead of fixed sleeps. Assertions use completion/counts/ratio bounds, never absolute wall-clock budgets.

- Alternative considered: keep everything in the default suite. Rejected by the maintainer decision for two tiers: slows every `mix test` and invites load flakes. Also considered: tagging only (no default smoke). Rejected: regressions in scale behavior would escape normal runs entirely.

### 7. Quality gates fixed in place, one Credo exception justified rather than a rename

Run `mix format` on the two failing files. Fix the two implicit-`try` Credo findings by restructuring to implicit try or keeping explicit `try` with `catch` where the catch is load-bearing (documented inline if Credo still flags it). For exception naming, do not rename the public `SuperWorker.FunctionChain.NotResumableError`; instead configure the Credo consistency check to accept suffix-style or add a targeted disable with justification, since renaming a public exception is an unrelated breaking change.

- Alternative considered: rename to `Error.NotResumable`. Rejected: public module, referenced in docs/guides; out of scope for an error-shape standardization of runtime returns.

## Risks / Trade-offs

- [Risk] Breaking shapes strand downstream callers matching legacy reasons → Mitigation: this is an accepted breaking change (maintainer decision); enumerate every renamed shape in `CHANGELOG.md` with old → new mapping, and update all in-repo tests/guides/doctests in the same change.
- [Risk] A public path is missed by the audit and keeps a legacy shape → Mitigation: mapping table per function (Decision 1), typespec updates (Decision 2), and grep-based verification (`:not_found`, `:invalid,` in public modules) as an explicit task; existing `api_coverage_test`/`chain_contract_test` suites are the safety net.
- [Risk] Translating at the wrong layer reintroduces bare `:not_found` from a sibling module → Mitigation: boundary translation only in the public API modules (`Supervisor`, `Pool`, adapters, `ConfigLoader` facades); internal returns left untouched and covered by the internal-contract spec scenario.
- [Risk] Workload tier flakes under load → Mitigation: polling helper with generous deadlines + count/completion assertions only (Decision 6); tagged tier is opt-in so default CI-equivalent runs stay deterministic.
- [Risk] Dialyzer surfaces pre-existing spec errors unrelated to this change → Mitigation: run Dialyzer at baseline during audit; fix only errors in touched modules, record the rest as follow-ups rather than expanding scope.
- [Risk] Renaming Pool validation shapes breaks Pool tests that pattern-match `{:invalid, _}` → Mitigation: update `test/pool/` expectations in the same tasks that change `Pool.validate/1`; the pool delta spec pins the new shape.

## Migration Plan

1. Land audit table + regression tests (red), then code fixes per capability, then taxonomy/docs/changelog (green).
2. `CHANGELOG.md` gains an Unreleased **BREAKING** entry listing every old → new shape; version bump itself stays a release-time maintainer decision (library is pre-1.0 and marked unstable).
3. Rollback: revert the change commit(s); no persisted state, config-format, or data migration is involved (error reasons are ephemeral return values). ConfigLoader config *files* are unaffected — only the error tuples returned for invalid configs change.
