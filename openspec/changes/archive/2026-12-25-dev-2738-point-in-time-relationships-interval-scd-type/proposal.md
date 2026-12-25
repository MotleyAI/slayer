## Why

A relationship joins on equal key fields only. A versioned dimension (SCD Type 2, or a change log) must be joined to
the version valid at an instant: "the customer's tier when the order was placed", "the tier today". SLayer can write
that join per query, as a joined population with a range `on`, but not as a relationship that every query, metric and
path reuses (comparison row C22 is `partial`). MetricFlow v2 declares it with key conditions and never checks the
data, so overlapping versions double count silently; MetricFlow v1's `validity_params` are dropped by the dbt
importer.

Ossie's stated direction (apache/ossie Discussion #4, issue #1186, Layer 2 §11.3) is a boolean predicate on the
relationship, with as-of joins a separate later step. This change takes that shape.

## What Changes

- A relationship may carry a `condition`: a boolean expression over the fields of its two datasets, written as a
  field's `expression` is (a string, or Ossie's expression object). Its equality pairs may then be empty.
- A dataset may declare `range_keys`: key fields plus a start and an end field, stating that rows agreeing on the key
  have disjoint ranges. An end defined as the next start of the same key (a windowed column) makes it an as-of key.
- A hop whose keys cover a range key and whose condition tests one value of the source row for membership in the
  range (an interval hop) is provably to-one; on an as-of key it is trusted.
- `as_of()` inside a condition reads the instant of the nearest earlier interval hop on the path, so a chain of
  versioned datasets resolves at one instant.
- SQL: the `ON` is the key equalities and the condition. An open end on a date or timestamp range key is compared
  against the type's greatest value; a pure as-of hop uses the native as-of join on DuckDB, MotherDuck, ClickHouse and
  Snowflake.
- `validate_datasets` reports range-key violations: overlaps, duplicate starts, inverted ranges, and gaps where the
  key is declared contiguous.
- Stored format: conditions and range keys live in the `SLAYER` entry, in a version-5 payload.
- The dbt importer turns `validity_params` into a range key and conditioned relationships.
- Inspect, search, GraphQL, the dataset tools and the docs show and accept both declarations.

## Capabilities

### New Capabilities

- `models/relationship-conditions`: the `condition` on a relationship, what it reads, which rows it relates, its
  cardinality, save-time checks, and how paths, stages and surfaces treat a conditioned hop.
- `models/range-keys`: the `range_keys` declaration, as-of keys, the interval-hop proof, and the data check.
- `queries/carried-instants`: `as_of()`, the instant carried along a join path, and how time dimensions, transforms
  and the time spine relate to it.
- `sql/conditioned-joins`: how a conditioned hop is lowered, the open-end bound, the native as-of join, and
  per-database limits.

### Modified Capabilities

- `models/stored-format`: conditions and range keys are stored in the `SLAYER` entry, in a version-5 payload.
- `importers/osi-export`: a conditioned relationship is not exported as an Ossie relationship.
- `importers/dbt-import`: `validity_params` import as a range key and conditioned relationships.

## Impact

- Code: `slayer/core` (relationship and dataset models, the oriented edge, the expression grammar, the extension
  payload), `slayer/engine` (route search, home and population inference, cardinality safety, stage edges, joined
  populations, the path-level instant), `slayer/sql` (hop joins, dialect as-of joins and greatest values),
  `slayer/storage` (document mapping), `slayer/live_schema` and the engine's `validate_datasets`, `slayer/dbt`,
  `slayer/inspect`, `slayer/search`, `slayer/graphql`, MCP / REST / CLI dataset tools, help topics.
- Architecture: one new clause, 3.5, in `architecture/semantics.arc42.md`. No change to the import model.
- Docs: relationship and dataset concept pages, `docs/database-support.md`, the dbt import page, the comparison
  matrix (row C22) and its probes.
- No breaking change: every stored model and every query without a condition or range key behaves as before.
