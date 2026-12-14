# Spec Delta

## MODIFIED Requirements

### Requirement: Killing a chain worker removes its routing

The system SHALL kill a chain worker on request and delete its reference row; a kill of a missing worker MUST return `{:error, :worker_not_found}` (the standardized `error-contracts` family) and MUST NOT emit the legacy `{:error, :not_found}` shape.

#### Scenario: Kill an existing worker

- **WHEN** a caller kills an existing chain worker
- **THEN** the process terminates and its reference row is deleted

#### Scenario: Kill a missing worker

- **WHEN** a caller kills a worker id that does not exist
- **THEN** the system returns `{:error, :worker_not_found}`

### Requirement: Chain worker add assigns sequential order

The system SHALL append each added node to the end of the chain with the next order and SHALL keep orders contiguous from 1 to the number of nodes. A worker whose id already exists in the chain MUST be rejected with `{:error, :worker_already_exists}` (the standardized `error-contracts` family).

#### Scenario: Duplicate worker id is rejected

- **WHEN** a caller adds a worker whose id already exists in the chain
- **THEN** the system returns `{:error, :worker_already_exists}` and the chain's worker count is unchanged

#### Scenario: Workers receive increasing order

- **WHEN** a caller adds three nodes to an empty chain
- **THEN** the nodes hold orders 1, 2, 3 in insertion order

#### Scenario: Add after removal does not collide

- **WHEN** a caller removes the node at order 2 of a 3-node chain and then adds a new node
- **THEN** the remaining nodes keep their relative order, the orders stay contiguous, and the new node is placed at the end

## ADDED Requirements

### Requirement: Chain public errors conform to the taxonomy

Every public chain operation (add, remove, restart, kill, read, send) SHALL report expected failures using the standardized `error-contracts` families, translate internal `:not_found` results at the boundary, and keep the chain and caller available after reporting the failure.

#### Scenario: Read of unknown worker uses the family atom

- **WHEN** a caller reads a worker id that does not exist in the chain
- **THEN** the system returns `{:error, :worker_not_found}` and subsequent chain operations still succeed

#### Scenario: Invalid chain options use the invalid-options shape

- **WHEN** a caller creates a chain with invalid options
- **THEN** the system returns `{:error, {:invalid_options, _}}`, creates no chain, and leaves existing chains serving messages
