# Tasks

## 1. Benchmark harness foundation

- [x] 1.1 Inventory every row in `benchmarks/bench_main.exs` and `benchmarks/bench_quick.exs`, marking each keep / fix / replace with the reason (sleep-dominated, setup-in-measured-region, single-run, useful); verify the inventory is written in `benchmarks/BASELINE.md` harness section.
- [x] 1.2 Add shared benchmark helpers (unique supervisor/pool ids, bounded poll-until-condition-or-deadline completion waits, median-of-N runner for throughput scenarios) and a single documented entrypoint (script and/or `mix` alias) without touching the default test path; verify plain `mix test` still passes/excludes benchmarks and the entrypoint runs a smoke scenario.
- [x] 1.3 Create `benchmarks/BASELINE.md` skeleton recording machine class, OTP/Elixir versions, git commit, exact run commands, quick vs full tiers, and the Gate 2 acceptance bars (target ≈10–20%, non-target regression ≈5%); verify all fields are present and dated per run.

## 2. Supervisor benchmarks (group, chain, standalone)

- [x] 2.1 Replace the sleep-dominated chain scenario with a drain-based throughput scenario (submit N messages, poll until processed or deadline, report msgs/s and µs/message) at two scales; verify the scenario output contains no fixed-sleep-dominated row and both scales report values.
- [x] 2.2 Add group scenarios for broadcast and direct/random send at two worker counts, plus standalone send/add-worker scenarios with start/add measured separately from messaging; verify each scenario reports per-op or throughput results at both scales.
- [x] 2.3 Add/repair internal per-op scenarios (Db lookup/by-id/by-parent, MapQueue add/remove) with setup outside the measured iteration, at two table/queue sizes; verify superlinear growth, if any, is visible from the reported numbers.
- [x] 2.4 Run the Supervisor scenarios (quick tier for iteration, then full tier) and record medians + environment in `benchmarks/BASELINE.md`; verify a repeat run of one scenario lands within the recorded run-to-run variance.

## 3. Pool, FunctionChain, and ConfigLoader benchmarks

- [x] 3.1 Add Pool scenarios: `run`/`cast`/async submission throughput and latency at two job counts and partition counts, plus overload-rejection promptness under a full queue; verify every scenario reports results and overload returns promptly without running rejected jobs.
- [x] 3.2 Add FunctionChain scenarios: sequential pipeline, parallel/branch steps, and checkpoint/resume at two step counts; verify each reports per-step or per-run cost at both scales.
- [x] 3.3 Add ConfigLoader boot scenario: boot a config-declared supervisor tree with many groups/chains/workers at small and large sizes, then shut down cleanly; verify all declared workers are reachable and shutdown completes.
- [x] 3.4 Record Pool, FunctionChain, and ConfigLoader medians + environment in `benchmarks/BASELINE.md`; verify every public surface from the spec has a baseline section.

## 4. Profiling and hotspot selection (Gate 1)

- [x] 4.1 Profile each benchmarked surface on a representative workload with `:fprof`, cross-checked with `:eprof` sampling and Benchee memory/reduction data (existing telemetry counts where relevant), using committed profiling scripts; verify each surface has a recorded profile summary naming method, workload, and settings.
- [x] 4.2 Test the design's hypotheses (Db ETS scans/stale cleanup, per-message `GenServer.call` hops, Enum map/filter/sort passes, Pool telemetry/middleware cost, FunctionChain allocation/step resolution, ConfigLoader parse/boot cost), marking each hot / not-hot / negligible with its measured share; verify the ranked hotspot report in `benchmarks/BASELINE.md` (or companion report) gives every surface a verdict.
- [x] 4.3 Select optimization targets above the agreed bar, each linked to its evidence and intended lever, and list below-bar items as deferred backlog; verify Gate 1: no code under `lib/` has been changed yet (`git diff -- lib` empty) and the selected list is recorded before any fix begins.

## 5. Hotspot optimizations (Gate 2, one at a time)

- [x] 5.1 For the highest-ranked selected hotspot, implement the smallest fix (per design levers: targeted ETS select/index instead of scans, fewer intermediate Enum passes, cached lookups only where restart/monitor invalidation already exists, fewer call hops); verify the relevant existing tests and full `mix test` pass with no weakened assertions.
- [x] 5.2 Re-benchmark the target path back-to-back on the baseline machine and record the new median; verify the keep/drop decision against Gate 2 (≈10–20% target gain, ≲5% non-target regression, memory/reductions noted) and revert or revise the fix if the gain is inside noise or a regression appears.
- [x] 5.3 Repeat 5.1–5.2 sequentially for each remaining selected hotspot, one fix at a time; verify each fix has its own before/after medians and kept/discarded disposition recorded in `benchmarks/BASELINE.md`.
- [x] 5.4 Verify scope discipline: `git diff -- lib` touches only paths belonging to selected hotspots (deferred/not-hot paths unchanged) and public APIs, return/error shapes, and telemetry contracts are untouched; verify with the diff plus the full test suite.

## 6. Final verification and documentation

- [x] 6.1 Re-run the full benchmark suite (full tier) and compare every surface's median against the pre-change baseline; verify no unexplained regression beyond ≈5% on any non-targeted path.
- [x] 6.2 Run the full test suite and the project's format/credo checks on touched files; verify `mix test` passes and no benchmark code runs inside it.
- [x] 6.3 Finalize `benchmarks/BASELINE.md` (and hotspot report) with environments, before/after medians, kept/discarded/deferred disposition for every investigated hotspot, deferred backlog with evidence, and exact reproduction commands; verify a reviewer can reproduce the suite from the document alone.
- [x] 6.4 Correct or annotate legacy benchmark docs (`bench_main.exs`/`bench_quick.exs` headers, `CHAIN_BASELINE.md`, `BENCH_BROADCAST.md`) so no document presents a sleep-dominated or single-run number as a performance gate; verify no remaining doc instructs running a flawed row as evidence.
