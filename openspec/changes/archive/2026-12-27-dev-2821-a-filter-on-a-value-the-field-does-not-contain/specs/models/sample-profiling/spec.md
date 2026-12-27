## ADDED Requirements

### Requirement: Query execution reads samples without profiling

Query execution SHALL read the samples of the datasets it loads without ever running a profiling query, and SHALL
read only samples the caller may see: without a session policy, the persisted samples, plus those the engine holds
for read-only storage; under a session policy, only the samples that engine profiled through its policy and still
holds, never the persisted ones. A column with no such sample SHALL be read as unsampled.

#### Scenario: No profiling query at execution

- **WHEN** a query filters on a column that was never sampled
- **THEN** no profiling query is executed and the column is read as unsampled

#### Scenario: A policy engine never reads persisted samples

- **WHEN** a column holds persisted samples from every tenant and a query through an engine with a session policy
  filters on a value present only in another tenant's rows, before that engine has profiled the column
- **THEN** the query reads the column as unsampled, and nothing in its response reveals the persisted samples

#### Scenario: A policy engine reads its own samples

- **WHEN** that engine has profiled the column through its policy, and a query then filters on a value absent from
  the tenant's rows
- **THEN** the query reads the tenant-scoped samples

#### Scenario: Read-only storage reads engine-held samples

- **WHEN** storage is read-only, the engine has profiled an unsampled column, and a query then filters on it
- **THEN** the query reads the engine-held samples
