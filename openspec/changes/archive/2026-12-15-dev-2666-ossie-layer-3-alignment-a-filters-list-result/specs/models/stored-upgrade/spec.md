## ADDED Requirements

### Requirement: A stored query's filter upgrades to filters
On load, a stored query written before this version — a saved query, every stage of a stored multi-stage query, a query in a dataset's `source_queries` and a query in a memory — whose row filters are spelled `filter` SHALL read them as `filters`, the conditions and their shape unchanged, with no deprecation warning, and SHALL be persisted with `filters` as every other migrated document of its kind is. A stored document written in this version SHALL save back byte for byte.

#### Scenario: A saved query written with filter loads
- **WHEN** a store holds a saved query written before this version with `filter: ["status = 'paid'"]`, and a query-backed dataset whose `source_queries` stage has `filter: "amount > 0"`
- **THEN** both load with `filters` holding the same conditions in the same shape, no `FutureWarning` is emitted, and their queries return the rows they returned before

#### Scenario: A current stored query round-trips
- **WHEN** a saved query written in this version with `filters: ["status = 'paid'"]` is loaded and saved unchanged
- **THEN** its stored text is unchanged
