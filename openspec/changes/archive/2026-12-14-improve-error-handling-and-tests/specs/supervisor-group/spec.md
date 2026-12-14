# Spec Delta

## MODIFIED Requirements

### Requirement: Group errors use a single consistent contract

The system SHALL return only the standardized `error-contracts` families (`:worker_not_found`, `:worker_already_exists`, `:group_not_found`, `{:invalid_options, _}`, `{:spawn_failed, _}`) from every public Group operation and SHALL NOT emit legacy shapes; internal `:not_found` results from lower layers SHALL be translated at the Group boundary.

#### Scenario: Legacy error shapes are gone

- **WHEN** any Group worker operation fails
- **THEN** the reason is one of the documented atoms and never `:worker_exists`, `:cannot_send`, `:not_found`, `:not_alive` alone, nor a bare string

#### Scenario: Spawn failure preserves cause

- **WHEN** a worker spawn fails
- **THEN** the error carries the underlying cause for logs/telemetry instead of a bare `:spawn_failed`

#### Scenario: Missing group uses the group family

- **WHEN** a caller operates on a group id that does not exist
- **THEN** the system returns `{:error, :group_not_found}` and the caller process stays alive
