# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [1.0.0]

### Changed

- **BREAKING (restart intensity for group/chain workers)** — group and
  chain workers now honour per-worker `:max_restarts` (default 10) within
  `:max_seconds` (default 10) and `:auto_restart_time`, exactly like
  standalone workers. A crash-looping group/chain worker that previously
  restarted forever now stays stopped at its ceiling (with an
  auto-restart timer when `:auto_restart_time` is set), under both
  `:one_for_one` and `:one_for_all` / chain strategies. Budgets are keyed
  per `{parent, worker_id}`. Raise `:max_restarts` to restore unbounded
  behaviour for a specific worker.
- **BREAKING (`SuperWorker.Supervisor.stop/3` with `:normal`)** — `:normal`
  (and `:shutdown`) shutdown is now actually graceful instead of warning
  and falling back to brutal `:kill`: GenServer workers run
  `terminate/2`, fun/MFA workers receive a cooperative
  `{:super_worker_shutdown, ref}` with bounded `:shutdown`/`:kill`
  escalation. Callers passing `:normal` expecting the old fallback
  timing will now wait for graceful termination (bounded per worker).
- **BREAKING (public error shapes)** — expected-failure reasons are now
  standardized across Supervisor, Pool, FunctionChain adapters, and
  ConfigLoader (see the `error-contracts` spec):
  - Pool option validation: `{:error, {:invalid, _}}` and
    `{:error, {:missing, _}}` → `{:error, {:invalid_options, _}}` (same for
    `SuperWorker.Pool.FunctionChain` worker init).
  - Chain option validation: `{:invalid_restart_strategy, _}` /
    `{:invalid_send_type, _}` / `{:invalid_callback, _}` /
    `{:invalid_queue_length, _}` → `{:invalid_options, {:invalid_*, _}}`
    (detail preserved).
  - Missing-resource atoms: chain `get_worker`/`kill_worker` and chain-worker
    pid lookup `:not_found` → `:worker_not_found`; duplicate chain worker
    `:already_exists` → `:worker_already_exists`; duplicate group/chain add
    `:already_exists` → `:group_already_exists` / `:chain_already_exists`;
    remove/send/broadcast against a missing group/chain
    `{:error, :not_found}` / `{:error, :cannot_send}` →
    `:group_not_found` / `:chain_not_found`.
  - Introspection on a missing supervisor (`list_groups`, `list_chains`,
    `list_standalone_workers`, `supervisor_info`): `:not_running` →
    `:supervisor_not_found` (`stop/3` still returns `:not_running`); API-call
    timeouts `:api_timeout` → `:timeout`.
  - ConfigLoader: bare `:missing_supervisor_id` / `:invalid_config_format` /
    `:invalid_child` atoms and detailed parser reasons are now returned as
    `{:error, {:invalid_options, detail}}` from `Parser.parse/1` and
    `Bootstrap.start_supervisor/1`, with the original reason preserved as the
    detail; `ConfigParser.load/0` aggregates under the same family.

### Fixed

- **FunctionChain** — step `throw`/`exit` (and throws from predicates,
  parallel branches, join funs, `on_skip` replacers, and `{:call, fun}` arg
  resolvers) are now normalized to `{:error, {kind, reason}}` under the
  default `rescue_exceptions: true` instead of propagating to — or, for
  parallel branches, killing — the caller. They still propagate with
  `rescue_exceptions: false`.
- **Supervisor groups** — `add_group` with only an `id` (no
  `:restart_strategy`) no longer raises `KeyError` in the caller; the
  documented `:one_for_all` default applies.

### Added

- **Group/chain lifecycle parity** — restart-intensity bounds and
  `:auto_restart_time` resume for group and chain workers (see BREAKING
  above), graceful removal/shutdown (`shutdown: :graceful` + `grace: ms`
  trailing options on removal APIs; GenServer `terminate/2` runs, bounded
  cooperative `{:super_worker_shutdown, ref}` → `:shutdown` → `:kill`
  escalation for fun/MFA workers), and lifecycle observability: the
  reserved `report_to` supervisor option now delivers
  `{:super_worker_event, event, metadata}` messages, and matching
  `:telemetry` events `[:super_worker, :supervisor, ...]` fire for
  crash/restart/intensity-exhaustion/add/remove/replace/scale transitions
  for standalone, group and chain workers.
- **Bulk, resize and hot-swap APIs** — `add_group_workers/4` /
  `add_chain_workers/4` (per-worker outcomes), `resize_group/6`
  (template scale-up, deterministic largest-id-first scale-down),
  `scale_chain_worker/6` (chain-node replicas up/down in place), and
  `replace_group_worker/6` / `replace_chain_worker/6` (validated hot-swap
  preserving membership/id/order). Multiprocess chain nodes and chain
  auto-scaling via the bounded `auto_scale` chain option
  (`%{node, min, max, queue_threshold, cooldown_ms}` per node) are now
  implemented (previously listed as planned).
- Workload test suites in two tiers: a small smoke tier that runs in the
  default `mix test` (including new Pool and ConfigLoader smoke suites) and
  the larger `:workload`-tagged tier (`mix test --only workload`) with new
  Pool and ConfigLoader workload suites.

## [0.11.0]

### Changed

- **BREAKING (`SuperWorker.Supervisor` standalone workers)** — standalone
  not-found errors are unified on `:worker_not_found` (matching groups) instead
  of the legacy `:not_found` for `send_to_standalone_worker/4`,
  `get_pid_standalone_worker/3`, and `remove_standalone_worker/3`. Missing or
  already-removed worker ids now return `{:error, :worker_not_found}`.
- **BREAKING (`SuperWorker.Supervisor.add_standalone_worker/4`)** —
  `add_standalone_worker/4` now reports the real spawn outcome: it returns
  `{:ok, id}` only when the worker started, and `{:error, {:spawn_failed, cause}}`
  (cause preserved) otherwise, leaving no worker info or ref row behind. It
  previously always replied `{:ok, id}`, even when the worker never started.
- **BREAKING (`SuperWorker.Supervisor.Group`)** — unified Group error contract
  on `SuperWorker.Supervisor.ErrorHandler` atoms: `:worker_not_found`,
  `:worker_already_exists`, `{:invalid_options, detail}`,
  `{:error, {:spawn_failed, cause}}` (cause preserved). Legacy shapes are gone:
  `:worker_exists` → `:worker_already_exists`, `:cannot_send` → `:worker_not_found`,
  bare `:not_found`/`:not_alive` → `:worker_not_found`, bare-string invalid-strategy
  → `{:invalid_options, _}`. `Group.check_options/1` now rejects nil/missing `id`.
  Supervisor Group API success shapes are unchanged (`{:ok, id}`, `{:ok, :sent}`);
  `broadcast_to_group` now propagates `{:error, errors}` instead of always
  replying `{:ok, :sent}`.

### Added

- **Standalone restart intensity** — `SuperWorker.Supervisor.add_standalone_worker/4`
  now honours `:max_restarts` (default 10), `:max_seconds` (default 10), and
  `:auto_restart_time` (default `nil`). A `:permanent`/`:transient` worker that
  crashes past the ceiling within the window stops being restarted (logged with
  its cause) instead of looping forever; when `:auto_restart_time` is set, a
  cooldown timer resumes restarts (skipped if the worker was removed meanwhile).
  Invalid intensity options return `{:error, {:invalid_options, _}}`.

### Fixed

- **Supervisor standalone workers** — atomic add (a failed GenServer start no
  longer leaves an orphan info row or reports success), removals no longer log a
  spurious "unexpected worker data" warning for the trailing `:DOWN`, and a
  worker stopped by restart intensity is still removable. Fresh adds use the
  O(1) `Db.put_new_worker/5` path (no per-add full-table stale scan) and shutdown
  and `supervisor_info` use pid/count-only selects instead of full info scans.
- **Supervisor groups** — single-lookup worker paths (no `exists?` + `get` + `kill`
  triple reads), `count_workers/1` via ETS `select_count`, pid-only selects for
  `kill_all_workers/2` and `broadcast/2`, atomic spawn (no orphan ETS rows on
  failure), joint ref+info cleanup on remove/restart, alive-checks before send,
  atomic `Process.register` for named workers, and consistent `{_, id}` unwrapping
  across Group and partition routing.

## [0.10.0]

### Added

- **FunctionChain integration** — run `SuperWorker.FunctionChain` through the
  pool and the supervisor:
  - `SuperWorker.Pool.FunctionChain` — a ready-made
    `SuperWorker.Pool.Worker` (`worker:` option) that runs a chain for every
    pool job, with per-job `run_opts` (`:arg_overrides`/`:context`) and an
    `:on_error` policy (`:error` fails the job, `:retry` hands it to the
    pool's retry budget);
  - `SuperWorker.Supervisor.FunctionChain.chain_node_fun/2` — run a chain as
    one node of a supervisor process chain (`add_chain_worker/4`);
  - `SuperWorker.Supervisor.FunctionChain.job_loop/2` — a standalone/group
    worker loop that runs every received message through a chain, with a
    request/response envelope (`{:run, ref, job, from}`) and an optional
    `:on_result` callback.
- **Pool restart tuning** — `:max_restarts` / `:max_seconds` options shared
  by the pool supervisor and each partition supervisor (defaults: 10/10).

### Fixed

- **Pool**: an expected, final failure (`{:error, reason, state}` from a
  `SuperWorker.Pool.Worker`) now dead-letters like exhausted retries and
  worker crashes — `:on_failure` is the single source of truth for "this job
  did not complete", as documented in the `SuperWorker.Pool.Worker`
  behaviour. Previously such failures were only delivered to the caller.
- **Pool docs**: documented the queue owner (`SuperWorker.Pool.Partition`
  GenServer), retry ordering (retried jobs re-enter the **front** of their
  partition queue), `run/3` / `await/2` timeout options, the `:on_result`
  payload shape, and the `:circuit_open` vs `:on_failure` boundary.


## [0.8.0]

### Added

- ** `SuperWorker.Pool`** - Function chain for easy work with pipe of functions.

## [0.8.0]

### Added

- **`SuperWorker.Pool`** — a simple, partitioned process pool:
  - start with a bare function, an MFA (`task:`), or a module implementing the
    `SuperWorker.Pool.Worker` behaviour (`worker:` — stateful workers with
    `init/1` + `handle_job/2` returning `{:ok, ...}` / `{:error, ...}` /
    `{:retry, ...}`);
  - three submission styles: `run/2,3` (sync), `run_async/2` + `await/2`
    (Task-like ref), `cast/2` (fire-and-forget with optional `:on_result`);
  - partitioned for scalability: jobs are routed to one of `:partitions`
    (default `System.schedulers_online()`) independent queue + worker groups
    via round robin or `:erlang.phash2` hash (`:routing` option);
  - bounded per-partition queue (`:max_queue`) — overflow callers immediately
    get `{:error, :overloaded}`;
  - configurable retries (`:max_attempts`) with fixed/exponential backoff and
    jitter, rescheduled via `Process.send_after` (never `Process.sleep` — a
    retrying job never holds its worker);
  - crash isolation: each worker is a supervised process; a crash restarts
    only that worker, its in-flight job is requeued **once** (charged to the
    retry budget) so poison-pill jobs cannot crash-loop;
  - `:on_failure` dead-letter callback after retries are exhausted (no silent
    job loss);
  - Plug-style `SuperWorker.Pool.Middleware` pipeline with built-in
    `Telemetry` (`[:super_worker, :pool, :job, :start/:stop/:exception/:retry/...]`)
    and `CircuitBreaker` (per-partition, trips after N consecutive failures
    and rejects submissions with `{:error, :circuit_open}`);
  - `size < partitions` rounds workers up (`ceil(size/partitions)`, min 1) so
    no partition is dead; `info/1` reports live per-partition counters.

## [0.7.0]

### Fixed

- **Chain data loss under backpressure**: `loop_send/3` (queue-full wait loop) consumed `{:new_data, ...}` messages arriving while a worker was blocked and discarded them as unknown messages. Non-matching messages now stay in the mailbox and are processed in order once the queue drains.
- **Chain worker queue wedge**: `forward_data/6` queued every forwarded message even when no downstream worker existed (the finished callback ran instead), so the last worker's queue accumulated entries nothing would ever confirm and the chain froze after `queue_length` messages. The queue entry is now dropped when no downstream worker consumed the message.
- **Shutdown did not kill workers**: `Looper.shutdown/2` compared a partition *pid* against the partition *id*, so the kill branch never matched; it also dereferenced `worker.pid`, a field the `Worker` struct does not have. Shutdown now resolves live pids from the registry and compares against the partition hash order, as documented in `stop/3`.
- **`queue_length` chain option was ignored**: chain workers were always spawned with the default queue length (50) regardless of the chain's `queue_length` config; workers now inherit it at spawn time.
- **`Supervisor` partition cache never worked**: `handle_call({:query_target_partition, _})` discarded the result of `put_in_cache/3`, so every API call paid a fresh lookup. The cache is now persisted (and cleared on partition restarts, as before).
- **`Chain.restart_all_workers/1` logged a spurious failure** on every successful respawn because `do_spawn_worker/2` returns the worker struct, not `{:ok, _}`; success/failure classification is now correct.
- **`send_to_group_random/3,4` replied with the caller's data** instead of `:ok` because `Group.send_message/3` returned the result of `send/2`; it now returns `:ok`.
- **Documented pid `:link` was rejected**: `Validator` only accepted booleans for `:link`, making the pid-link feature unreachable through `start_with_config/1`; pids are now accepted (the ConfigLoader parser already allowed them).
- Removed dead code: `Worker.validate_option/2` clauses for `:order` were unreachable because `:order` is filtered out before validation.

### Changed

- Test suite expanded to cover failure paths across `Chain`, `Group`, `Looper`, `Supervisor`, `Db`, `Parser`, `Bootstrap`, `Validator`, `Worker`, `CircuitBreaker` and `Error` (total coverage 91% → 97%): group send/broadcast APIs, shutdown kills, restart-skip on normal exits, spawn-failure handling, queue-full backpressure, stale-registry cleanup and option-validation errors.

## [0.6.0]

### Added

- Introspection API on `SuperWorker.Supervisor`:
  - `running_supervisors/0` — discover live supervisors on the node;
  - `supervisor_info/1,2` — partition health (liveness, message queue depth) plus group/chain/worker counts;
  - `list_groups/1,2`, `list_chains/1,2`, `list_standalone_workers/1,2`.
- `SuperWorker.Supervisor.Utils.safe_call/1,3` — invoke user functions without letting exceptions escape.
- Fault tolerance: crashed partitions are detected via monitors and restarted individually by the supervisor master; partitions monitor the master so nothing outlives the supervisor.
- `SuperWorker.Log.debug/1` now compiles away completely when disabled, including its arguments.

### Changed

- `SuperWorker.CircuitBreaker.call/2` executes the protected function in the caller process instead of inside the breaker GenServer, so concurrent calls are not serialized and slow calls cannot block state queries. Half-open probes are limited by `half_open_max_calls`; the call that trips the threshold returns the real error.
- Chain finished-callback failures return the actual reason (`{:error, {kind, reason}}`) instead of a generic `{:error, :callback_failed}`.
- `SuperWorker.TermStorage.get/1` distinguishes a stored `nil` from a missing key; `get_all/0` returns plain `{key, value}` pairs without the internal module prefix.
- `stop/3` with any shutdown type other than `:kill` falls back to a brutal kill instead of crashing partitions (graceful shutdown is not implemented yet).

### Fixed

- A crashing partition no longer takes down the whole supervisor.
- `Chain.restart_all_workers/1` crashed on `worker.pid` (field does not exist); it now resolves pids from the registry and respawns every node.
- `Chain.restart_worker/2` skipped respawning when invoked from the crash handler because the ref row was already cleaned up.
- `restart_group_worker` API always replied `:ok`, discarding failures.
- Invalid GenServer child specs crashed callers (`convert_gen_server_specs/2` matched `{:ok, _}` unconditionally).
- GenServer start failures escaped as uncaught throws and could crash partition processes; they are converted to `{:error, :spawn_failed}`.
- Standalone workers stored the partition number as their supervisor id; `get_my_supervisor/0` now returns the supervisor id.
- Typo in error reason: `:chan_not_found` → `:chain_not_found`.
- Undefined variables inside debug log closures surfaced when compiling with `debug_log: true`.

### Documentation

- README sections for fault tolerance, introspection and utilities.
- Moduledocs for `Looper`, `Partition`, `TermStorage` and `Log`; truthful `stop/3` docs; corrected specs.

## [0.5.0]

Initial documented release: groups, chains and standalone workers under one dynamic supervisor with per-parent restart strategies.
