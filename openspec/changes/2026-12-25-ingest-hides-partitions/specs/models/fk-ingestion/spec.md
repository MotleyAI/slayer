## ADDED Requirements

### Requirement: Partitions are hidden and lend their FKs to the parent
On Postgres, ingestion SHALL build a partition of a declaratively partitioned table in the same schema (a
`pg_class.relispartition` relation, at any depth) as a hidden dataset, recorded as an internal table whose tool is
`partition of <root parent>`. The root parent SHALL stay visible and SHALL hold, besides its own FK relationships,
each FK relationship declared on any of its partitions whose columns the parent has, once. Inheritance children
(`INHERITS`) SHALL stay visible. A failed partition read SHALL leave the listing as it was.

#### Scenario: An FK on one partition joins the parent
- **WHEN** `visits` is partitioned into `visits_2024` and `visits_2025` (itself partitioned into `visits_2025_a`),
  and only `visits_2024.customer_id → customers.id` is declared
- **THEN** the three partitions are hidden with tool `partition of visits`, and `visits` has one relationship to
  `customers` on `customer_id` = `id`

#### Scenario: Inheritance children stay visible
- **WHEN** `dogs` inherits `animals`
- **THEN** both datasets are visible
