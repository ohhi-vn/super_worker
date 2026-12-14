# performance-benchmarking Specification

## Purpose

Defines how SuperWorker performance is measured and improved: reproducible opt-in benchmarks for every public surface, profiling-driven hotspot selection, a recorded same-machine baseline, and before/after acceptance for optimizations that must not change existing behavior.

## Requirements

### Requirement: Benchmarks cover every public surface at meaningful scales

The benchmark suite SHALL cover Supervisor group, chain, and standalone workers, Pool, FunctionChain, and ConfigLoader boot. Where a path's cost can grow with worker, job, message, or step counts, it SHALL be measured at more than one scale so scaling behavior is visible.

#### Scenario: Every public surface has a benchmark

- **WHEN** a developer lists or runs the benchmark suite
- **THEN** scenarios exist for Supervisor (group, chain, standalone), Pool, FunctionChain, and ConfigLoader boot, each producing a per-operation or throughput result

#### Scenario: A path is measured at two scales

- **WHEN** a path such as broadcast, chain messaging, pool submission, or add-worker is benchmarked with small and large counts
- **THEN** both scales report results, so superlinear growth is detectable from the recorded numbers

### Requirement: Benchmarks measure work, not waits or setup

Benchmark scenarios SHALL synchronize on completion or observable state with a bounded deadline, SHALL NOT let a fixed sleep dominate a measured iteration, and SHALL exclude setup and teardown from the measured region where the scenario permits it.

#### Scenario: Chain throughput is measured by drained messages

- **WHEN** the chain benchmark submits messages
- **THEN** it waits until the submitted messages have been processed (bounded by a deadline) and reports throughput or per-message time, rather than reporting a fixed sleep duration

#### Scenario: Setup is not counted as operation cost

- **WHEN** a scenario needs a running supervisor, pool, or populated table
- **THEN** that setup happens outside the measured iteration, or is explicitly reported as a separate start/add scenario

### Requirement: Benchmarks are opt-in, in-repo, and reproducible

Benchmarks SHALL run only on demand and SHALL NOT run as part of plain `mix test`. Every benchmark script and every recorded result SHALL live in the repository, and each recorded baseline SHALL state the environment (machine class, OTP and Elixir versions) and use medians of repeated runs.

#### Scenario: Default test run stays fast

- **WHEN** a developer runs plain `mix test`
- **THEN** no benchmark scenario runs and the suite duration is not materially increased by benchmarking

#### Scenario: A baseline can be reproduced later

- **WHEN** a developer checks out the recorded commit on the recorded environment class and runs the documented benchmark command
- **THEN** the suite produces the same scenario set and results comparable to the recorded medians within run-to-run variance

### Requirement: Hotspots are selected from profiling evidence

Optimization targets SHALL be selected from a profiling report recorded in the repository. The report SHALL rank hotspots by measured share of time, reductions, or memory for the profiled workload, name the profiling method used, and cover every benchmarked surface before targets are chosen.

#### Scenario: A hotspot claim cites measurement

- **WHEN** a hotspot is proposed for optimization
- **THEN** the report shows its measured share and the workload and method that produced it, not only a code-reading suspicion

#### Scenario: An unproven suspicion is not optimized

- **WHEN** a path is suspected from reading code but profiling shows a negligible share
- **THEN** it is listed as investigated/not-hot and is not changed in this change

### Requirement: Optimizations preserve existing behavior

Every optimization SHALL preserve public APIs, return and error shapes, ordering, restart, retry, backpressure, and observability semantics defined by the existing capability specifications. The existing test suite SHALL pass without test changes that weaken its assertions.

#### Scenario: Optimized path keeps its contract

- **WHEN** an optimized Supervisor, Pool, or FunctionChain operation is exercised by the existing tests
- **THEN** results, error reasons, ordering, and lifecycle behavior match the pre-change behavior

#### Scenario: Full suite passes after optimization

- **WHEN** plain `mix test` runs after the optimizations
- **THEN** all tests pass and the default suite remains the correctness gate

### Requirement: Improvements are judged same-machine before and after

A performance fix SHALL be kept only if same-machine, repeated-run medians show a material improvement on its target path (target roughly 10–20% or better) and no regression beyond roughly 5% on non-targeted benchmarked paths. Absolute cross-machine thresholds SHALL NOT be used as pass/fail gates.

#### Scenario: Target improves without collateral regression

- **WHEN** a targeted path and the other benchmarked paths are re-run after a fix on the baseline machine
- **THEN** the target median improves materially and no non-targeted path regresses beyond the agreed bound

#### Scenario: A fix inside noise is not kept

- **WHEN** re-benchmarking shows the target change within run-to-run variance or a non-targeted regression beyond the bound
- **THEN** the fix is discarded or revised and the outcome is recorded, rather than claimed as an improvement

### Requirement: Below-bar hotspots and results are recorded, not churned

Hotspots whose measured share or achievable gain falls below the agreed bar SHALL be recorded as backlog with their evidence. Before/after results for kept and discarded fixes SHALL be appended to the recorded baseline.

#### Scenario: Small hotspot becomes backlog

- **WHEN** profiling finds a hotspot that is real but too small to clear the material-improvement bar
- **THEN** it appears in the report/baseline as deferred backlog with its measured share, and its code is left unchanged

#### Scenario: Baseline shows the full history

- **WHEN** a reviewer opens the recorded baseline after the change
- **THEN** it contains the pre-change medians, the post-change medians, environments, and the disposition (kept/discarded/deferred) of each investigated hotspot
