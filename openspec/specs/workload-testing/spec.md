# workload-testing Specification

## Purpose

Defines how workload tests are organized and run — a fast default smoke tier plus an opt-in tagged tier — so scale behavior is regression-tested without making the default suite slow or timing-flaky.

## Requirements

### Requirement: Two workload tiers exist

The test suite SHALL provide a default smoke-workload tier that runs in plain `mix test` at small scale, and a larger `:workload`-tagged tier excluded by default and runnable via `mix test --only workload`. Exclusion SHALL be declared in the test helper so plain `mix test` never silently runs the large tier.

#### Scenario: Default suite stays fast

- **WHEN** a developer runs plain `mix test`
- **THEN** only the smoke workload tier runs among workload tests and the `:workload`-tagged tests are excluded

#### Scenario: Large tier runs on demand

- **WHEN** a developer or CI job runs `mix test --only workload`
- **THEN** the large workload tests run (and the default suite's other tests do not substitute for them)

### Requirement: Every capability has workload coverage

Workload coverage SHALL exist for each public capability — Supervisor group, chain, and standalone workers, Pool, FunctionChain, and ConfigLoader boot — at both tiers where scale is meaningful, including the Pool and ConfigLoader surfaces that previously had no workload suite.

#### Scenario: Pool workload exercises backpressure and crash recovery

- **WHEN** the workload tier runs against a sized pool under bursty concurrent submissions
- **THEN** accepted jobs complete, overload rejections return promptly, and crashing jobs are requeued or dead-lettered without stalling healthy partitions

#### Scenario: ConfigLoader workload boots trees at scale

- **WHEN** the workload tier boots a config-declared supervisor tree with many groups/chains/workers
- **THEN** all declared workers are reachable and the tree shuts down cleanly

### Requirement: Workload tests synchronize by polling, not fixed sleeps

Workload and stress tests SHALL synchronize on observable state with bounded deadline polling (retry until condition or deadline, then fail with the last observed state) instead of fixed `Process.sleep/1` guesses before assertions.

#### Scenario: Condition reached before deadline passes

- **WHEN** a workload test waits for workers to register, jobs to drain, or processes to exit
- **THEN** the test proceeds as soon as the condition is observed, without waiting out a fixed sleep

#### Scenario: Condition never reached fails informatively

- **WHEN** the awaited condition does not occur before the deadline
- **THEN** the test fails naming the condition and deadline, not with an unrelated downstream assertion

### Requirement: Scale budgets are asserted without absolute timing

Workload assertions SHALL use completion, counts, ordering, and ratio-style bounds (e.g. prompt rejection under backlog) rather than absolute wall-clock thresholds, and each workload test SHALL declare an explicit ExUnit timeout.

#### Scenario: Loaded machine does not flake the suite

- **WHEN** the workload tier runs on a slower or loaded machine
- **THEN** tests pass if all accepted work completes correctly, even if absolute durations exceed a nominal budget
