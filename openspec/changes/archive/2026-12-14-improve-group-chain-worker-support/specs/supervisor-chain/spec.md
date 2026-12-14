# Spec Delta

## ADDED Requirements

### Requirement: Chain restart intensity bounds crash loops

The system SHALL limit restarts of each chain worker to its `:max_restarts` within any `:max_seconds` window; once exceeded, it SHALL stop restarting that worker, log the cause, and keep the chain and partition serving other nodes. With `:auto_restart_time`, it SHALL resume after that cooldown.

#### Scenario: Crash loop stops at the ceiling

- **WHEN** a chain worker crashes more than `:max_restarts` times within `:max_seconds`
- **THEN** the system stops restarting it, logs the cause, and later messages still reach other nodes

#### Scenario: Restart resumes after cooldown

- **WHEN** `:auto_restart_time` is set and a chain worker exceeded its ceiling
- **THEN** after the cooldown the worker is restarted again if its node still exists

#### Scenario: One-for-all respects per-worker budgets

- **WHEN** a `:one_for_all` restart would respawn a worker at its ceiling
- **THEN** that worker stays stopped while the others restart

### Requirement: Chain node scaling adjusts replicas in place

The system SHALL resize a chain node to a target replica count by adding or removing replicas of that node, preserving node order, per-replica routing, and the all-or-nothing guarantee for each individual replica change.

#### Scenario: Scale up adds replicas

- **WHEN** a caller scales a 1-replica node to 3 replicas
- **THEN** the node has 3 live replicas, orders stay contiguous, and messages still forward in order

#### Scenario: Scale down removes replicas

- **WHEN** a caller scales a 3-replica node to 1 replica
- **THEN** exactly one replica remains, no routing entry points at a removed pid, and forwarding continues

#### Scenario: Scaling a missing node fails

- **WHEN** a caller scales a node id that does not exist in the chain
- **THEN** the system returns `{:error, :worker_not_found}` and the chain is unchanged

### Requirement: Chain auto-scaling follows a bounded policy

When a chain node has an auto-scale policy, the system SHALL add replicas when the node's queue backlog exceeds the policy threshold and remove surplus replicas when it drains, never outside the policy's min/max replica bounds or faster than its cooldown.

#### Scenario: Backlog triggers scale-up within bounds

- **WHEN** messages accumulate on a node beyond the policy threshold
- **THEN** the system adds replicas up to the policy maximum and messages drain through the node in order

#### Scenario: Idle node scales down to the minimum

- **WHEN** a scaled-up node's backlog drains and stays low past the cooldown
- **THEN** replicas are removed down to, but not below, the policy minimum

#### Scenario: Auto-scaling failure never breaks forwarding

- **WHEN** adding a replica fails during auto-scale-up
- **THEN** the failure is logged/reported, existing replicas keep forwarding, and the node stays within bounds

### Requirement: Chain worker replacement preserves order

The system SHALL replace a running chain worker's fun/MFA and options under the same id and order, terminating the old process and starting the new spec in its place.

#### Scenario: Replaced node runs the new spec in place

- **WHEN** a caller replaces a middle chain node and sends a message through the chain
- **THEN** the new spec processes the message and downstream nodes receive it in the original order

#### Scenario: Replacement of a missing worker fails

- **WHEN** a caller replaces a worker id that does not exist in the chain
- **THEN** the system returns `{:error, :worker_not_found}` and the chain is unchanged

### Requirement: Graceful chain shutdown and removal

With graceful shutdown requested, the system SHALL terminate chain workers by asking them to stop (GenServer `terminate/2` runs) within a bounded grace period, then force-kill survivors; routing and state rows are cleaned exactly as for abrupt removal.

#### Scenario: GenServer chain worker terminates gracefully

- **WHEN** a chain is removed gracefully
- **THEN** each GenServer worker's `terminate/2` runs before exit and no routing entry or worker row remains

#### Scenario: Unresponsive worker is force-killed after the grace period

- **WHEN** a chain worker does not stop within the grace period
- **THEN** the system kills it, completes the removal, and later chain operations are unaffected

### Requirement: Chain lifecycle events are reported

The system SHALL emit `:telemetry` events and `report_to` messages for chain worker crash, restart, intensity exhaustion, scaling, and removal, carrying supervisor, chain, node, and worker identity.

#### Scenario: Crash, restart, and scaling are observable

- **WHEN** a chain worker crashes, restarts, and its node scales
- **THEN** telemetry events fire for each transition and each `report_to` target receives the corresponding messages

#### Scenario: Intensity exhaustion is observable

- **WHEN** a chain worker exceeds its restart ceiling
- **THEN** an intensity-exhausted event fires and is reported before restarts stop
