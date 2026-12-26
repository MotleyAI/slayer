## ADDED Requirements

### Requirement: Presto pages without an OFFSET clause
A Presto server refuses `OFFSET` unless its operator enables it. On Presto, a query with an `offset` SHALL return the rows, in the order, it returns on Trino, and no statement SLayer renders for Presto SHALL hold an `OFFSET` clause. Athena SHALL render `offset` as Presto does.

#### Scenario: A page past the first on Presto
- **WHEN** a query with dimension `status`, no `order`, `limit: 2` and `offset: 1` runs on Presto over statuses `a`, `b`, `c`, `d`
- **THEN** it returns `b` and `c`

#### Scenario: An offset with an explicit order on Presto
- **WHEN** a query on Presto orders by `count(*)` descending, ties broken by `status`, with `limit: 1` and `offset: 2`
- **THEN** it returns the third row of the full ordered result

#### Scenario: No OFFSET reaches Presto
- **WHEN** queries with an `offset`, with and without a `limit`, in a single query and in the final stage of a multistage query, are rendered for Presto
- **THEN** no rendered statement holds an `OFFSET` clause
