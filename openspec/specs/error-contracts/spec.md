# error-contracts Specification

## Purpose

Defines the single public error taxonomy every SuperWorker surface (Supervisor, Pool, FunctionChain adapters, ConfigLoader) conforms to, so callers can match on stable `{:error, reason}` shapes and expected failures never crash or hang them.

## Requirements

### Requirement: Public failures use the standardized families

Every public API SHALL report expected failures as `{:error, reason}` in one documented family: `:<resource>_not_found`, `:<resource>_already_exists`, `{:invalid_options, detail}`, `{:spawn_failed, cause}`, `:timeout`, `:pool_unavailable`, or the job's/step's/callback's own preserved reason. Legacy bare `:not_found` and conflicting validation tuples SHALL NOT be emitted publicly.

#### Scenario: Missing resource uses its family atom

- **WHEN** a caller operates on a missing worker, group, chain, supervisor, or pool through its public API
- **THEN** the result is `{:error, :<resource>_not_found}` for that resource and never bare `{:error, :not_found}`

#### Scenario: Invalid options use one shape

- **WHEN** a caller passes invalid options to any public start/add/submit/config API
- **THEN** the result is `{:error, {:invalid_options, detail}}` identifying the offending key/value, nothing is started or mutated, and the same input yields the same result on every surface

#### Scenario: Duplicate creation uses its family atom

- **WHEN** a caller creates a worker, group, chain, or supervisor whose id already exists
- **THEN** the result is `{:error, :<resource>_already_exists}` and no second process or row is created

### Requirement: Failures preserve their cause

The system SHALL preserve the underlying cause of a failure (exit reason, exception, or error detail) in the returned reason and SHALL NOT collapse distinct causes into a bare atom.

#### Scenario: Failed spawn preserves the exit cause

- **WHEN** a worker or pool fails to start because its start function raises or exits
- **THEN** the caller receives `{:error, {:spawn_failed, cause}}` with the original cause and no partial state remains

#### Scenario: Callback failure preserves the reason

- **WHEN** a user callback (finished, on_result, on_failure, middleware) raises or exits
- **THEN** the actual `{kind, reason}` is logged (and emitted as telemetry where such events exist) instead of a generic placeholder

### Requirement: Expected failures never crash or hang the caller

Public APIs SHALL return `{:error, reason}` for expected failures instead of raising/exiting in the caller, and every public request/response wait SHALL be bounded so a dead or unresponsive peer yields `{:error, :timeout}` (or the documented unavailable reason) rather than hanging.

#### Scenario: Caller survives an expected failure

- **WHEN** a caller submits to a missing pool, messages a missing worker, or starts a worker that fails to spawn
- **THEN** the caller receives `{:error, reason}`, stays alive, and can issue further calls successfully

#### Scenario: Unresponsive peer times out

- **WHEN** a public request/response operation targets a peer that never replies
- **THEN** the operation returns `{:error, :timeout}` within its documented bound and the caller remains usable

### Requirement: Owners stay available after expected failures

When a spec states an owning process stays available after a failure (worker loop, partition, group/chain operation), the owner SHALL keep serving subsequent requests after reporting that failure, and SHALL NOT exit solely because one request, callback, or user function failed.

#### Scenario: Owner serves the next request

- **WHEN** a worker loop, pool partition, or supervisor partition handles a failing request and then receives a valid one
- **THEN** the valid request is processed normally and the owner process is the same live process

#### Scenario: Programmer errors at construction may raise

- **WHEN** a caller constructs a chain or adapter with a structurally invalid specification (invalid step, branch, callback, or chain spec)
- **THEN** construction may raise `ArgumentError` naming the invalid field, while runtime execution of a validly constructed spec returns `{:error, _}`

### Requirement: No silent drops

The system SHALL NOT silently swallow a dropped job, message, or callback result: every expected-failure drop SHALL be logged and, where telemetry events exist for that surface, emitted with the identity of the owning resource.

#### Scenario: Overload and dead-letter drops are observable

- **WHEN** a job is rejected for overload, dead-lettered, or a message cannot be delivered
- **THEN** a warning/error log names the resource and reason, and a telemetry event fires where the surface defines one

### Requirement: Internal store contracts stay internal

Internal persistence/helper contracts (checkpoint store, ETS helpers, queue internals) MAY keep their existing `{:error, :not_found}`-style returns, but public APIs SHALL translate them into the standardized families above at the boundary.

#### Scenario: Internal not-found is translated

- **WHEN** an internal store reports not-found and a public API surfaces that outcome
- **THEN** the caller receives the resource's standardized `:<resource>_not_found` reason, not the internal shape
