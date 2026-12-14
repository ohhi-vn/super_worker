# SuperWorker

An Elixir library for supervised background work. Declare workers as plain
functions and run them — in long-lived supervised processes, in a partitioned
job pool, or as in-process pipelines — without designing a supervision tree
upfront.

## Breaking changes in 1.0.0

Upgrading from 0.x: please review the following breaking changes
(full details in the [CHANGELOG](CHANGELOG.md)):

- **Restart intensity is now enforced for group and chain workers.**
  Group and chain workers honour per-worker `:max_restarts` (default 10)
  within `:max_seconds` (default 10) and `:auto_restart_time`, exactly like
  standalone workers. A crash-looping group/chain worker that previously
  restarted forever now stays stopped at its ceiling (with an auto-restart
  timer when `:auto_restart_time` is set). Raise `:max_restarts` to restore
  unbounded behaviour for a specific worker.
- **`SuperWorker.Supervisor.stop/3` with `:normal` is now graceful.**
  `:normal` (and `:shutdown`) shutdown actually terminates workers
  gracefully — GenServer `terminate/2` runs, fun/MFA workers get a bounded
  cooperative `{:super_worker_shutdown, ref}` → `:shutdown` → `:kill`
  escalation — instead of warning and falling back to brutal `:kill`.
  Callers passing `:normal` will now wait for graceful termination
  (bounded per worker).
- **Public error shapes are standardized.** Expected-failure reasons now
  use consistent shapes across Supervisor, Pool, FunctionChain adapters,
  and ConfigLoader:
  - Pool (and `Pool.FunctionChain`) option validation:
    `{:error, {:invalid, _}}` / `{:error, {:missing, _}}` →
    `{:error, {:invalid_options, _}}`.
  - Chain option validation reasons are wrapped as
    `{:invalid_options, {:invalid_*, _}}` (previously bare
    `:invalid_restart_strategy` / `:invalid_send_type` /
    `:invalid_callback` / `:invalid_queue_length`).
  - Missing-resource atoms: `:not_found` → `:worker_not_found`, duplicate
    adds `:already_exists` → `:worker_already_exists` /
    `:group_already_exists` / `:chain_already_exists`, and
    `{:error, :not_found}` / `:cannot_send` against a missing group/chain →
    `:group_not_found` / `:chain_not_found`.
  - Introspection on a missing supervisor: `:not_running` →
    `:supervisor_not_found` (`stop/3` still returns `:not_running`);
    API-call timeouts `:api_timeout` → `:timeout`.
  - ConfigLoader failures are returned as
    `{:error, {:invalid_options, detail}}` with the original reason
    preserved as the detail.

## Which primitive do I need?

| Need | Use | Guide |
|------|-----|-------|
| Long-lived processes kept alive, messaged by id, restarted on crash | Supervisor (groups, chains, standalone workers) | [Supervisor Guide](guides/supervisor/SUPERVISOR_GUIDE.md) |
| Short jobs submitted to workers, with retries, backoff and backpressure | Pool | [Pool Guide](guides/pool/POOL_GUIDE.md) |
| Data-transformation steps with per-step retry/skip/branch/resume, no processes | FunctionChain | [FunctionChain Guide](guides/function_chain/FUNCTION_CHAIN_GUIDE.md) |

Supervisors declared in config files: [Config Guide](guides/config/CONFIG_GUIDE.md)
([Quickstart](guides/config/CONFIG_QUICKSTART.md)).

## 60-second quickstart

```elixir
alias SuperWorker.Supervisor, as: Sup

# A supervisor holding one group worker (see the Supervisor Guide).
{:ok, _} = Sup.start_with_config([id: :sup1, num_partitions: 2, link: false])
{:ok, _} = Sup.add_group(:sup1, [id: :group1, restart_strategy: :one_for_one])
{:ok, _} = Sup.add_group_worker(:sup1, :group1, fn -> do_work() end, [id: :w1])

# Or a pool running jobs (see the Pool Guide).
{:ok, _} = SuperWorker.Pool.start_link(name: MyPool, task: fn job -> do_work(job) end, size: 20)
{:ok, result} = SuperWorker.Pool.run(MyPool, job)
```

## Guides

Start with the chooser above, then read in any order:

- [Supervisor Guide](guides/supervisor/SUPERVISOR_GUIDE.md) — groups, chains and standalone workers, fault tolerance, introspection.
- [Pool Guide](guides/pool/POOL_GUIDE.md) — a partitioned job pool: run/cast, retries with backoff, middleware, telemetry.
- [FunctionChain Guide](guides/function_chain/FUNCTION_CHAIN_GUIDE.md) — composable in-process pipelines with retry, branches and checkpoint/resume.
- [Config Guide](guides/config/CONFIG_GUIDE.md) — declarative supervisor trees in config files ([Quickstart](guides/config/CONFIG_QUICKSTART.md)).

Full API reference ships with the docs (`mix docs`) and in the Hex package.

## Features

- **Supervisor** — groups (broadcast + direct messaging), ordered chains with
  backpressure and bounded auto-scaling, and standalone workers, each with
  its own restart strategy, per-worker restart-intensity bounds, graceful
  shutdown, bulk/resize/replace APIs, and telemetry/`report_to` lifecycle
  events.
- **Pool** — partitioned workers and bounded queues, retries with backoff,
  crash isolation with poison-pill safety, and pluggable middleware
  (telemetry, circuit breaker).
- **FunctionChain** — in-process pipelines with per-step error policies,
  parallel/branch steps, runtime argument overrides, and checkpoint/resume.
- **ConfigLoader** — declare supervisors, groups, chains and workers in
  `config.exs` and boot them automatically.
- **Introspection** — list supervisors, groups, chains and workers at runtime.

## Planned features

- Distributed in cluster.
