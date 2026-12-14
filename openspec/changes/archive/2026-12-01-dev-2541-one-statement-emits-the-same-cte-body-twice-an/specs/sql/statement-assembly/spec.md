## ADDED Requirements

### Requirement: Each distinct relation is emitted once per statement
A generated statement SHALL hold no two CTEs with the same definition — the same body, column list and quoting, once
the CTEs each reads are themselves shared. Every place that needs such a relation SHALL read the one CTE emitted for it:
the other CTEs and the final select alike. A relation's references SHALL be rebound by SQL scoping, so a derived table,
alias or nested definition that shadows a CTE name is never redirected. A recursive CTE is never shared. A stage
relation survives in place of a non-stage twin. Sharing SHALL NOT change any executed value, response warning,
reported stage or result key.

#### Scenario: Two producers over the same rows share their row relation
- **WHEN** a query by `account_snapshots.customer_id` selects `avg` and `count` of a `last` and `sum` of a `first`, each partitioned by `account_id` and `customer_id`
- **THEN** the emitted SQL holds one relation grouping `account_snapshots` by `account_id` and `customer_id`, read by both pick producers, and every value is unchanged

#### Scenario: Nested producers share their row supply
- **WHEN** a nested second-order metric over two datasets' constituents supplies its constituents' cells
- **THEN** the emitted SQL holds one cell-union relation and one host-row relation for that grain, and every value is unchanged

#### Scenario: A spine stage's row-supply branch shares the stage's host rows
- **WHEN** a downstream stage filters over a spine stage whose rows are supplied by its population's in-frame cells
- **THEN** the emitted SQL holds one relation of the host's grouped rows over the spine, and every value is unchanged

#### Scenario: The unit row is emitted once
- **WHEN** a dimensionless query nests a producer that is itself dimensionless
- **THEN** the emitted SQL holds one unit-row relation

#### Scenario: A shift with no frame to move reads the base relation
- **WHEN** a self-joined `time_shift` runs with no frame bound to move
- **THEN** the emitted SQL holds no shifted relation equal to the base relation; the self-join reads the base relation on both sides, and every value is unchanged

#### Scenario: Equal definitions from separate sources share one relation
- **WHEN** one query-backed model is read by two stages, or two stages have equal definitions
- **THEN** the emitted SQL holds one relation per distinct definition, and the result rows and keys are unchanged

#### Scenario: A chain of equal relations collapses bottom-up
- **WHEN** two relations are equal and two others are equal once each reads its own one of the first pair
- **THEN** the emitted SQL holds one of each pair, the survivor of the second reading the survivor of the first

#### Scenario: Equal bodies under different column lists stay separate
- **WHEN** two CTEs have equal bodies but different column lists
- **THEN** both are emitted

#### Scenario: A shadowing name is never redirected
- **WHEN** a CTE body uses a derived table, alias or nested definition spelled like a shared CTE's dropped twin
- **THEN** that local name keeps its binding, and the statement parses and runs on every Tier-1 dialect

#### Scenario: The final select reads a shared relation
- **WHEN** the final select reads a relation whose equal twin was emitted earlier
- **THEN** the final select reads the twin, and no dropped name is bound anywhere in the statement
