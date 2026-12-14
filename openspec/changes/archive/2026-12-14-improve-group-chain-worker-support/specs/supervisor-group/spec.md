# Spec Delta

## ADDED Requirements

### Requirement: Group restart intensity bounds crash loops

The system SHALL limit restarts of each group worker to its `:max_restarts` within any `:max_seconds` window; once exceeded, it SHALL stop restarting that worker, log the cause, and keep the group and partition serving siblings. With `:auto_restart_time`, it SHALL resume after that cooldown.

#### Scenario: Crash loop stops at the ceiling

- **WHEN** a group worker crashes more than `:max_restarts` times within `:max_seconds`
- **THEN** the system stops restarting it, logs the cause, and sibling workers keep responding

#### Scenario: Restart resumes after cooldown

- **WHEN** `:auto_restart_time` is set and a worker exceeded its ceiling
- **THEN** after the cooldown the worker is restarted again if it still exists

#### Scenario: Intensity is tracked per worker

- **WHEN** two group workers crash at different rates
- **THEN** each worker's budget is enforced independently

### Requirement: Group bulk add and resize

The system SHALL add many workers in one call reporting a per-worker outcome for each, and SHALL resize a group to a target count by adding or removing workers without disturbing workers that stay.

#### Scenario: Bulk add reports per-worker outcomes

- **WHEN** a caller bulk-adds workers where one id duplicates an existing worker
- **THEN** the result reports success for the new workers and the duplicate failure, and only the new workers are spawned

#### Scenario: Resize adds missing workers

- **WHEN** a caller resizes a group of 3 to 10 workers
- **THEN** the group holds 10 workers and the original 3 keep their pids

#### Scenario: Resize removes surplus workers

- **WHEN** a caller resizes a group of 10 to 4 workers
- **THEN** the group holds 4 workers and removed workers are unreachable

### Requirement: Group worker replacement preserves membership

The system SHALL replace a running group worker's fun/MFA and options under the same worker id, terminating the old process and starting the new spec, so group membership and addressing by id are unchanged.

#### Scenario: Replaced worker runs the new spec

- **WHEN** a caller replaces a group worker with a new fun and then messages it
- **THEN** the new fun handles the message and the old pid is dead

#### Scenario: Replacement of a missing worker fails

- **WHEN** a caller replaces a worker id that does not exist in the group
- **THEN** the system returns `{:error, :worker_not_found}` and spawns nothing

### Requirement: Graceful group shutdown and removal

With graceful shutdown requested, the system SHALL terminate group workers by asking them to stop (GenServer `terminate/2` runs) within a bounded grace period, then force-kill survivors; state rows are cleaned exactly as for abrupt removal.

#### Scenario: GenServer worker terminates gracefully

- **WHEN** a group holding a GenServer worker is removed gracefully
- **THEN** the worker's `terminate/2` runs before its process exits and no group state remains

#### Scenario: Unresponsive worker is force-killed after the grace period

- **WHEN** a worker does not stop within the grace period
- **THEN** the system kills it, completes the removal, and the caller is not left hanging

### Requirement: Group lifecycle events are reported

The system SHALL emit `:telemetry` events and `report_to` messages for group worker crash, restart, intensity exhaustion, and removal, carrying supervisor, group, and worker identity.

#### Scenario: Crash and restart are observable

- **WHEN** a group worker crashes and is restarted
- **THEN** a telemetry event fires for the crash and for the restart, and each `report_to` target receives the corresponding message

#### Scenario: Intensity exhaustion is observable

- **WHEN** a group worker exceeds its restart ceiling
- **THEN** an intensity-exhausted event fires and is reported before restarts stop
