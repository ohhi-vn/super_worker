# Spec Delta

## MODIFIED Requirements

### Requirement: Standalone worker errors use a consistent contract

The system SHALL return `{:error, :worker_not_found}` for send, get-pid, and remove operations on an unknown or already-removed worker id, `{:error, :worker_already_exists}` for duplicate adds, and `{:error, {:invalid_options, _}}` for invalid options — the standardized `error-contracts` families — and SHALL NOT emit legacy `:not_found` or bare-atom shapes for standalone.

#### Scenario: Send to unknown worker fails

- **WHEN** a caller sends data to a missing standalone worker id
- **THEN** the system returns `{:error, :worker_not_found}` and delivers nothing

#### Scenario: Get pid of unknown worker fails

- **WHEN** a caller requests the pid of a missing standalone worker id
- **THEN** the system returns `{:error, :worker_not_found}`

#### Scenario: Remove unknown worker fails

- **WHEN** a caller removes a missing standalone worker id
- **THEN** the system returns `{:error, :worker_not_found}`

#### Scenario: Duplicate add uses the already-exists family

- **WHEN** a caller adds a standalone worker whose id already exists
- **THEN** the system returns `{:error, :worker_already_exists}`, spawns no new process, and the original worker stays reachable
