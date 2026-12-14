# Proposal

## Why

Performance work so far is ad-hoc and not reproducible: `benchmarks/bench_main.exs` (Benchee, dev-only) has a chain row dominated by a fixed `Process.sleep(500)` (recorded as 501,681 µs/iteration in `benchmarks/CHAIN_BASELINE.md`), recreates ETS tables inside measured iterations, and covers only Supervisor internals — Pool, FunctionChain, and ConfigLoader have no benchmarks at all. `bench_quick.exs` is single-run `:timer.tc` with no variance, and the last focused chain measurements were kept in `/tmp`, outside the repo. Without a trustworthy baseline and profiling, optimizations risk targeting guesses, regressing untouched paths, or claiming wins inside run-to-run noise (~±13% observed). This change establishes reproducible benchmarks and profiling first, then optimizes only hotspots the measurements prove, with before/after evidence recorded in the repo.

## What Changes

- **Reproducible benchmark suite** covering every public surface — Supervisor group/chain/standalone, Pool, FunctionChain, and ConfigLoader boot — at more than one scale where cost may grow with size (worker/message counts). Benchmarks synchronize on completion/observable state instead of fixed sleeps, exclude setup/teardown from measured iterations where feasible, and are opt-in (never part of plain `mix test`).
- **Profiling workflow and hotspot report**: each benchmarked surface is profiled (Benchee memory/reduction data plus OTP-level profiling such as `:fprof`/`eprof`-style sampling or equivalent, and existing telemetry where available) and hotspots are ranked by measured share, not intuition. The report, with environment metadata (machine, OTP/Elixir versions), lives in the repo.
- **Recorded baseline**: pre-change medians from repeated same-machine runs are recorded in the repo (e.g. `benchmarks/BASELINE.md`) so later runs are comparable; absolute cross-machine budgets are explicitly not used as pass/fail gates.
- **Optimize proven hotspots only**: the top hotspots identified by profiling are fixed. Hotspots below the agreed significance bar are reported as backlog, not churned. Every optimization preserves public API, return/error shapes, ordering, restart, retry/backpressure, and other semantics defined by the existing capability specs — all existing tests must pass unchanged.
- **Before/after verification**: targeted paths are re-benchmarked on the same machine; a hotspot fix is kept only if it shows a material improvement (target roughly ≥10–20% on the targeted path, per the recorded medians) with no regression beyond ~5% on non-targeted benchmarked paths. Results are appended to the baseline document.
- No **BREAKING** changes. No new runtime dependencies are introduced for production code; any dev-only profiling/benchmark dependency must be justified in `design.md` and kept out of the release path.

## Capabilities

### New Capabilities

- `performance-benchmarking`: reproducible benchmark and profiling workflow — benchmark coverage/opt-in execution, hotspot reporting, baseline recording, and the same-machine before/after acceptance rule for performance optimizations, all without changing existing public behavior.

### Modified Capabilities

- None. Existing capabilities (`supervisor-group`, `supervisor-chain`, `supervisor-standalone`, `pool`, `function-chain`, `error-contracts`, `workload-testing`) keep their current requirements; optimizations in this change must preserve them. ConfigLoader behavior is likewise unchanged (it has no standalone spec today).

## Impact

- **Benchmarks/docs**: `benchmarks/` (new/reworked Benchee scenarios, baseline and hotspot report documents); possibly a `mix` alias for running benchmarks. Existing `bench_main.exs`/`bench_quick.exs` scenarios that measure sleeps or recreate setup per iteration are fixed or replaced, not blindly kept.
- **Library code**: internal hot paths only, selected by profiling — candidates to investigate include Supervisor `Db`/ETS access, `MapQueue`, group broadcast/messaging, chain messaging in `Chain`/`Looper`, Pool server/partition dispatch, FunctionChain executor, and ConfigLoader parsing/boot. No public API or semantics changes.
- **Dependencies**: `benchee` is already a dev dependency (`mix.exs`); profiler tooling, if added, is dev/test-only. Telemetry events already emitted may be used for measurement but their contracts do not change.
- **Tests**: default `mix test` stays as fast as today; benchmarks run on demand only. Existing test suite is the correctness gate for every optimization.
