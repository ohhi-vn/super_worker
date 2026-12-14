# Design

## Context

See `proposal.md` for motivation. Facts shaping the approach, from inspecting the repo:

- `mix.exs` already carries `benchee ~> 1.5` as a `:dev`-only dependency; there is no profiler dependency and no benchmark alias.
- `benchmarks/bench_main.exs` mixes valid per-op scenarios (ETS, MapQueue) with process scenarios whose measured region includes supervisor start/stop and, for chains, a fixed `Process.sleep(500)` — `benchmarks/CHAIN_BASELINE.md` records that row at 501,681 µs and notes it measures the sleep. The last focused chain measurements (`/tmp/chain_perf/measure.exs`) were never committed.
- `benchmarks/bench_quick.exs` is single-run `:timer.tc` — no repetition, no variance, no environment record.
- Coverage gaps: no benchmarks for Pool, FunctionChain, or ConfigLoader boot. Existing `openspec/specs/workload-testing/spec.md` already mandates poll-with-deadline synchronization and no absolute-timing assertions for workload tests; benchmarks should follow the same discipline.
- Plausible hot-path classes to *test* (hypotheses, not conclusions): ETS `match_object` scans and stale-row cleanup in `SuperWorker.Supervisor.Db` (`get_worker_by_id/3`, `put_worker/5` restart path, `get_worker_pids_by_parent/2`) versus the already-fixed O(N) add path (`put_new_worker/5`); per-message `GenServer.call` hops through Supervisor/Looper and Pool partition servers; `Enum` map/filter/sort passes in introspection (`list_*`, chain replica selection) and group broadcast; per-job telemetry and middleware pipeline costs in Pool; allocation-heavy step resolution in FunctionChain. Profiling must confirm or refute each before it is touched.

## Goals / Non-Goals

**Goals:**

- A reproducible, opt-in benchmark suite for all public surfaces whose numbers measure work rather than sleeps/setup, with a recorded same-machine baseline.
- A ranked, evidence-based hotspot list covering every surface, produced before any optimization is chosen.
- One-at-a-time hotspot fixes, each kept only if same-machine medians clear the agreed bar with no material collateral regression, and each preserving existing semantics.

**Non-Goals:**

- No public API, return/error-shape, ordering, restart, retry/backpressure, or telemetry-contract changes.
- No absolute cross-machine latency/throughput budgets and no benchmark runs inside plain `mix test` or CI gating.
- No speculative optimization of paths profiling shows to be cold, and no new production (runtime) dependencies.
- No distributed/cluster work (already a listed planned feature, out of scope here).

## Decisions

### Profile everything first, then choose targets (two gates)

Phase 1 benchmarks and profiles all surfaces and ranks hotspots; only then is the optimization list drawn up. Gate 1 (baseline accepted) requires every surface benchmarked at ≥2 scales where scaling matters and a hotspot report with method + measured share per surface. Gate 2 (per fix) is the before/after rule in the spec.

- *Alternative rejected:* picking targets from code reading (e.g. "ETS scans must be the problem"). The previous change already removed the worst add-path scan that way; remaining suspects may be cold, and GenServer-call serialization may dominate instead.

### Measurement protocol: same-machine medians, environment-recorded

Each recorded number is the median of repeated runs on one machine, with machine class, OTP, Elixir, git commit, scenario scales, and command recorded alongside in `benchmarks/BASELINE.md` (hotspot report may be a companion section/file). Before/after comparisons for a fix use the same machine and protocol back-to-back. Target bar: roughly ≥10–20% median improvement on the target path; non-target regression bound roughly 5%; inside-noise results are "not proven" and the fix is dropped or revised.

- *Alternative rejected:* absolute budgets (µs/op or msgs/s). Observed run-to-run spread is ~±13% and machines differ; absolute gates would flake and mislead. This matches the `workload-testing` spec's no-absolute-timing stance.

### Tooling: existing Benchee + built-in OTP profiling, no new deps first

Reuse Benchee (memory/reduction time enabled) for per-operation scenarios and its `inputs` for scales. For end-to-end throughput scenarios where per-iteration process setup would dominate (chain drain, pool burst), use small committed scripts that run the workload N times and record medians, rather than forcing Benchee iterations. For hotspot attribution use OTP built-ins (`:fprof` tracing on a representative workload, `:eprof` sampling as cross-check) plus Benchee reduction/memory data and existing telemetry counts; only if these prove insufficient may a dev-only profiler dependency be proposed, justified in the baseline doc.

- *Alternatives:* `expert`/observer-style tooling or a new profiler dep — heavier, and `.expert/` artifacts in the tree suggest prior informal use; keep as fallback, not default. Pure `:timer.tc` single runs (current `bench_quick.exs`) — rejected: no variance estimate.

### Synchronization by completion, setup measured separately

Scenarios wait on completion refs, drained counts, telemetry, or observable registry/queue state with a bounded deadline (the `workload-testing` pattern), then fail/report timeout — never `Process.sleep` guesses. Start/add/setup costs are either outside the measured region or reported as their own explicitly-named scenarios (e.g. "add N workers", "start supervisor"), so a row's meaning is unambiguous.

- *Alternative rejected:* keeping sleep-based rows for continuity. A sleep-dominated row can neither improve nor regress visibly, so it cannot gate anything.

### Fix discipline: one hotspot, one reversible step, semantics frozen

Apply fixes sequentially, smallest first, each as its own reviewable change with the full existing test suite green and the benchmark gate re-run before moving on. Standard levers, chosen per measured cause: replace full-table ETS scans with targeted `select`/lookup or a secondary index keyed by worker/parent; avoid building intermediate lists/maps (`Enum.map`+`filter`, sorts) on hot paths; cache hot lookups (e.g. partition/worker pids) in GenServer state instead of re-querying per message — only where staleness is handled by existing monitor/restart paths; reduce `GenServer.call` hops or payload copying on dispatch paths; trim per-job telemetry/middleware allocation where profiling implicates it. Each lever must be argued from the hotspot evidence for that path, not applied wholesale.

- *Alternative rejected:* batching several optimizations into one step. With ±13% noise, attribution becomes impossible and a regression cannot be bisected to a cause.

### Where results live

Benchmark scripts live in `benchmarks/` (fixing or replacing the flawed rows of `bench_main.exs`/`bench_quick.exs` rather than leaving misleading numbers), and `benchmarks/BASELINE.md` holds environment, before medians, hotspot ranking, per-fix after medians, and deferred backlog. Nothing performance-related is added to the default test path; a convenience `mix` alias for the benchmark suite is optional and must not affect `mix test`.

## Risks / Trade-offs

- [Profiler distortion: `:fprof` tracing inflates and reorders costs] → Cross-check with `:eprof` sampling and Benchee reductions; use profiling for *ranking*, and wall-clock medians for the keep/drop gate.
- [Process-scenario setup dominating Benchee iterations] → Throughput scripts with setup outside the timed region; start/add measured as separate scenarios.
- [Machine load / thermal variance swamping a 10–20% bar] → Repeated runs, medians, back-to-back before/after on the same machine; inside-noise outcomes recorded as "not proven", fix dropped.
- [Optimizing latency while bloating memory (or vice versa)] → Benchee memory/reduction data recorded for targeted paths; a fix that trades a large memory regression for a small latency gain is rejected at Gate 2 discussion and noted in the baseline.
- [Caching pids/state introduces staleness bugs around restarts] → Only adopted where existing monitors/restarts already invalidate the cached view, and only with the full suite (restart/crash tests) green; otherwise prefer scan/query fixes.
- [Long benchmark runs discourage re-runs] → A quick tier (small scales, short Benchee times) for iteration and a full tier for recorded baselines, mirroring the workload-testing two-tier pattern.

## Migration Plan

Library change with no API migration: (1) land benchmark/profile infrastructure and record the pre-change baseline on a clean tree; (2) apply hotspot fixes one at a time, each gated by tests + re-benchmark, reverting any fix that fails its gate; (3) append after-medians and backlog to `BASELINE.md`. Rollback is per-fix revert — fixes are internal and independently reversible, and no release artifacts, config, or data formats change.
