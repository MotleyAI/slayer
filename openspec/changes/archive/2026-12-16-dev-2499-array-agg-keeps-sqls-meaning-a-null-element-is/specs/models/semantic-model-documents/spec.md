## MODIFIED Requirements

### Requirement: Every construct the 1.x importer converted keeps its meaning natively
Each Ossie construct `slayer import-osi` converted in 1.x SHALL evaluate natively, from the stored expression, with the meaning the 1.x conversion gave it. These constructs are:
- `agg(x) FILTER (WHERE p)` for every supported aggregation (including `COUNT(*)`, `COUNT(DISTINCT x)` and percentiles), as the aggregation over the rows where `p` holds, never removing result groups;
- `STDDEV_SAMP`, `STDDEV_POP`, `VAR_SAMP`, `VAR_POP`, `CORR`, `COVAR_SAMP`, `COVAR_POP` and `APPROX_COUNT_DISTINCT`;
- `ARRAY_CONTAINS(a, v)` and `v = ANY(a)` as `contains(a, v)`, `ARRAY_LENGTH(a)` and `CARDINALITY(a)` as `length(a)`, all with SLayer's NULL conventions;
- non-bare aggregate operands;
- `COUNT(list_field)` counting non-NULL lists;
- date literals compared with temporal fields as instants (a date-only literal at its midnight);
- `source.column` in dataset-scoped metrics.

`ARRAY_AGG` in a document SHALL have SQL's meaning (`aggregations/array-agg`); a document stored before that meaning SHALL keep the reading it had, per `models/stored-upgrade` › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning.

A field or metric expression with no form SLayer can run on the datasource SHALL be translated in memory at load from the first readable candidate, and SHALL NOT be written back. The candidates are tried in this order: top-level `sql`, an `ANSI_SQL` entry, then any readable SQL dialect entry, in document order within each step. An `OSSIE_SQL_2026` entry is a dialect entry like any other: it is a candidate of the last step only, read with SLayer's reading of Ossie SQL, and it is never the expression's portable form.

A construct the 1.x importer reported as unconverted SHALL load per "Entities SLayer cannot evaluate yet still load".

#### Scenario: A FILTER aggregate keeps every group
- **WHEN** a dataset metric `paid` has expression `SUM(amount) FILTER (WHERE status = 'paid')` and a query groups it by `orders.region` where one region has no paid orders
- **THEN** that region's row is present with NULL for `orders.paid`

#### Scenario: An array function maps to the list library
- **WHEN** a field `tag_count` has expression `CARDINALITY(tags)`
- **THEN** it returns the count of non-NULL elements of `tags`, and NULL for a NULL list

#### Scenario: A metric written only as a dialect entry runs
- **WHEN** a document's model-scoped metric `gross_revenue` has only the entry `{dialect: ANSI_SQL, expression: SUM(orders.total_amount)}`
- **THEN** a query naming `gross_revenue` returns the sum of `orders.total_amount`, and the document's text is unchanged

#### Scenario: An OSSIE_SQL_2026 entry runs as a readable dialect entry
- **WHEN** a stored document's field `n` has only the entry `{dialect: OSSIE_SQL_2026, expression: "amount / 4"}` over the amounts 10, 20 and 5
- **THEN** on SQLite and DuckDB querying `n` returns 2.5, 5 and 1.25, and saving the dataset unchanged leaves the entry as written

#### Scenario: An ANSI_SQL entry is tried before an OSSIE_SQL_2026 entry
- **WHEN** a document's field `n` has no `sql` and the entries `{dialect: OSSIE_SQL_2026, expression: "amount * 2"}` and `{dialect: ANSI_SQL, expression: "amount * 3"}`, in that order
- **THEN** on DuckDB querying `n` returns 30, 60 and 15

#### Scenario: ARRAY_AGG DISTINCT follows collect's NULL conventions
- **WHEN** a dataset metric `statuses` of a document stored by 2.3.0 has expression `ARRAY_AGG(DISTINCT status)` over the statuses `paid`, `paid`, NULL and `open`, and a query reads it once with no dimension and once grouped by a field that gives one group no rows with a non-NULL status
- **THEN** on DuckDB it returns `['open', 'paid']` with no NULL element, and the empty group gets `[]`, before and after `slayer storage upgrade` (`models/stored-upgrade` › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning)

#### Scenario: ARRAY_AGG DISTINCT keeps SQL's meaning
- **WHEN** a dataset metric `statuses` of a document imported after this change has expression `ARRAY_AGG(DISTINCT status)` over the statuses `paid`, `paid`, NULL and `open`, and a query reads it once with no dimension and once grouped by a field that gives one group no input rows
- **THEN** on DuckDB the first returns a list holding `'open'`, `'paid'` and one NULL, and the empty group gets NULL; on SQLite the query fails at plan time naming `ARRAY_AGG`, SQLite and `collect(status)`
