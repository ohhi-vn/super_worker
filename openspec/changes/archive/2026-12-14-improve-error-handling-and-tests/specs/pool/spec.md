# Spec Delta

## MODIFIED Requirements

### Requirement: Pool validates options at start

The system SHALL reject invalid pool options at `start_link` with `{:error, {:invalid_options, detail}}` (the standardized `error-contracts` shape, where `detail` identifies the offending key/value or a missing key) and SHALL start no pool, including invalid circuit-breaker thresholds and timeouts. The legacy `{:invalid, _}` and `{:missing, _}` top-level shapes SHALL NOT be emitted.

#### Scenario: Missing name is rejected

- **WHEN** a caller starts a pool without a `:name`
- **THEN** the system returns `{:error, {:invalid_options, _}}` identifying the missing `:name` and starts nothing

#### Scenario: Invalid breaker options are rejected

- **WHEN** a caller passes a non-positive `failure_threshold` or non-positive `reset_timeout`
- **THEN** the system returns `{:error, {:invalid_options, _}}` and starts nothing

#### Scenario: Valid options start the pool

- **WHEN** a caller starts a pool with supported options
- **THEN** the system returns `{:ok, pid}` and the pool accepts jobs

### Requirement: Pool submissions return stable result shapes

The system SHALL return `{:ok, result}` on success and `{:error, reason}` on failure for `run` and `await`, where `reason` is the job's own preserved error or one of the standardized `error-contracts` pool reasons (`:pool_not_found`, `:pool_unavailable`, `:overloaded`, `:timeout`, `:circuit_open`, `{:retries_exhausted, reason}`, `{:worker_crashed, reason}`), and expected failures SHALL NOT raise or exit in the caller.

#### Scenario: Successful job returns its result

- **WHEN** a caller runs a job whose worker returns success
- **THEN** the system returns `{:ok, result}` with the worker's result

#### Scenario: Failed job returns its error

- **WHEN** a caller runs a job whose worker returns an expected error
- **THEN** the system returns `{:error, reason}` with the worker's reason

#### Scenario: Missing pool is reported

- **WHEN** a caller submits to a pool name that is not running
- **THEN** the system returns `{:error, :pool_not_found}` and runs nothing

#### Scenario: Caller timeout drops only the wait

- **WHEN** a caller times out waiting for a job
- **THEN** the system returns `{:error, :timeout}` to the caller while the job keeps running to completion
