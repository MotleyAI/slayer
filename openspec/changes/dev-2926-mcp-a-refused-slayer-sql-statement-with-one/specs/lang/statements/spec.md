## ADDED Requirements

### Requirement: An UNNEST call's refusal names its argument as written
The refusal of `UNNEST(<x>)` written as a call (Requirement: An unknown function is refused at its call) SHALL name
`<x>` as the statement writes it, in its construct and in its fix, whether the query's `FROM` holds one relation or
joins and whether `<x>` is a field or a path, and SHALL name no name SLayer minted. The call SHALL be refused as a
`FROM` item written as a function before it is read as an aggregate: never as a plain aggregate over a path
(`lang/measures`). Every SQL door SHALL report the same error.

The scenarios read the list model of `lang/readings`.

#### Scenario: A call beside a join
- **WHEN** `SELECT UNNEST(tags) AS t FROM customers CROSS JOIN products` and `SELECT UNNEST(c.tags) AS t, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY 1` run
- **THEN** the first fails with the typed construct error naming `UNNEST(tags)`, its fix naming `CROSS JOIN UNNEST(tags)`, the second naming `UNNEST(c.tags)` and `CROSS JOIN UNNEST(c.tags)`, and neither names `_rows` or `_r1`

#### Scenario: Two calls beside a join
- **WHEN** `SELECT UNNEST(tags) AS t, UNNEST(ratings) AS r FROM customers CROSS JOIN products` runs
- **THEN** it fails with the typed construct error naming `UNNEST(tags)`, and names neither `_rows` nor `_r1`

#### Scenario: A call over a path
- **WHEN** `SELECT UNNEST(buyer.tags) AS t, COUNT(*) AS n FROM orders GROUP BY 1` runs
- **THEN** it fails with the typed construct error naming `UNNEST(buyer.tags)`, its fix naming `CROSS JOIN UNNEST(buyer.tags)`, and not with `DistinctDimensionValuesError`
