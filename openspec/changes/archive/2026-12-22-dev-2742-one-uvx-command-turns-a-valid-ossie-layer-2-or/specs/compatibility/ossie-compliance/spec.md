## ADDED Requirements

### Requirement: The gate's Tier-1 databases are the datasource types marked Tier-1
Each datasource type SHALL carry whether it is Tier-1, in one place. The databases the gate runs on SHALL be exactly
the datasource types marked Tier-1, each counted once (MotherDuck apart from DuckDB), and a check in the unit suite
SHALL fail when the two differ.

#### Scenario: A type promoted to Tier-1 without the gate
- **WHEN** a datasource type is marked Tier-1 while the gate does not run on it
- **THEN** the unit suite fails naming that type

#### Scenario: A gate database not marked Tier-1
- **WHEN** the gate runs on a database whose datasource type is not marked Tier-1
- **THEN** the unit suite fails naming that type
