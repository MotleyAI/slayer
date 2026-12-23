Shared fixture for the tests below (the comparison probe's data, `examples/comparisons/.../md_tier_history.sql`):
`orders(id, customer_id, order_date, amount)`; `tier_history(customer_id, tier, valid_from, valid_to)` with a range
key; `tier_changes(customer_id, tier, changed_at)` with a windowed `valid_to` and an as-of key;
`plan_history` / `plans` for two versioned hops; `customers` / `region_history` for the unversioned middle;
`emp` / `salgrade` for the band lookup. Relationships `tier_at_sale` (instant `order_date`) and `tier_now` (instant
`current_date()`).

Tests that execute on in-process DuckDB / SQLite or `pytest-postgresql` are unit tests, not `integration`.

## 1. Probes before the tests (pr-tests)

- [ ] 1.1 ClickHouse floor: with the repo's testcontainers fixture, find the least server version on which a range
  test in a `LEFT JOIN`'s `ON` runs under the settings SLayer's ClickHouse dialect sends (24.10 refuses, 25.8 accepts;
  `join_use_nulls=1` refuses on both), and how SLayer's dialect emits `lead(...) over` there (24.10 has no `LEAD`).
  Record the version and the findings in this file under the task. Verify by the probe's output.
- [ ] 1.2 Greatest values: for each Tier 1 database, the greatest value its `DATE` and timestamp types hold, as a
  literal the dialect can emit (infinity on Postgres and DuckDB). Record the table here. Verify by a live
  `SELECT <instant> < COALESCE(NULL, <literal>)` per database that runs locally; the rest from documentation, checked
  in CI by task 2.14.

## 2. Tests (pr-tests): each fails before sections 3–9

- [ ] 2.1 `tests/test_conditioned_relationships.py` (the law test of semantics 3.5 and `models/relationship-conditions`):
  declaration (string and object forms equal, the empty object refused, a dialect entry on a query-declared join
  refused, an aggregate or subquery in a dialect entry refused), a dialect entry on and off its dialect, the proof reading the portable
  form, a dialect-only condition (unproven, refused elsewhere, not inherited), pairs-or-condition refusal, what a
  condition reads, the unnamed self-relationship refusal, aggregate /
  window / long-path refusals, filter-on-join and band-lookup results, reverse direction, association of an unproven
  condition, two bindings to one table, the ambiguous target name, path distinctness, a query-declared join with a
  condition. DuckDB and SQLite.
- [ ] 2.2 `tests/test_range_keys.py` (`models/range-keys`): declaration and its refusals, band table, as-of key
  recognition (and the non-recognised window), interval-hop proof for every accepted spelling (operand order, with and
  without the NULL guard, `end_inclusive`), the non-proofs (inclusive test on an exclusive end, one test only),
  an inclusive as-of key refused, a dialect-only end not an as-of key, tier-at-sale and tier-now results, overlap not
  double counted with and without `trusted`, the as-of tie (no
  duplicate version survives), the incomparable-instant refusal.
- [ ] 2.3 `tests/test_carried_instants.py` (`queries/carried-instants`): two versioned hops, the unversioned middle,
  a transformed instant, a carried constant; the three refusals (root, plain hop, reversed interval hop) with the
  typed error naming the relationship; a plain relationship reads all versions; month grouping, `time_shift`, a time
  filter and spine dimensions leave the version unchanged.
- [ ] 2.4 `tests/test_conditioned_join_sql.py` (`sql/conditioned-joins`, emission): one `LEFT` join with equality and
  range in `ON`; a carried instant reading the first hop's alias; `COALESCE(end, <greatest>)` and no `OR` for DuckDB
  and SQL Server; a numeric band kept as written; a dialect entry not rewritten; an unguarded upper test kept as written; native as-of text for
  DuckDB, MotherDuck, ClickHouse and Snowflake; the generic form for a constant instant and for an extra conjunct;
  every statement parses in its dialect. Add emission cases for Athena and Databricks.
- [ ] 2.5 Audit regressions, one condition-only (band) and one interval case per site, in the test file that already
  covers the site: route search (`core/relationship_search.py`), home and determination (`engine/population/home.py`,
  `home_reading.py`, `inference.py` — `_restriction_refs`, `_occurrence`, the linkage branches), cardinality safety
  (`engine/cardinality/relationship_safety.py`), stage compilation and semi-join hops (`engine/compile/stages.py`,
  `SemiJoinHop`), field dependency and window discovery (`engine/field_dependency.py`), statement reads
  (`engine/statement_reads.py`), grain join-backs (`sql/render/joins.py`), raw rows, association subqueries.
- [ ] 2.6 Stage inheritance (`engine/stage_edges.py`): the instant passes through; the instant is dropped; a condition
  reading a non-key source field; an `as_of()` edge is not inherited.
- [ ] 2.7 Joined populations (`engine/joined.py`): a step following a conditioned stored relationship; `as_of()`
  there refused by the general rule.
- [ ] 2.8 Save-time checks through `save_dataset` and `edit_dataset`: unknown target field, non-boolean condition,
  `as_of()` outside a condition, range-key refusals; the same checks at query time for a dataset stored without them.
- [ ] 2.9 `validate_datasets`: each finding kind (`overlap`, `duplicate_start`, `inverted`, `gap`), contiguous on and
  off, the as-of key checked for `duplicate_start` only, clean data gives no finding; the finding on the MCP, REST and
  CLI surfaces.
- [ ] 2.10 Stored format: round trip of a conditioned relationship and a range key (version 5, no core relationship,
  document Ossie-valid); a dataset with neither saved byte for byte at version 4; a condition added to and removed
  from a stored relationship; a version-4 payload loads; the fingerprint covers the condition. Both backends.
- [ ] 2.11 Ossie export: with and without extensions, the report entries, and re-import restoring both.
- [ ] 2.12 dbt import: the validity window and referring model (with a NULL end), no aggregation time dimension,
  differing aggregation time dimensions, validity dimensions without a natural entity; fixtures under the dbt test
  fixtures.
- [ ] 2.13 Surfaces: `inspect` text and JSON, search text, the GraphQL catalogue's to-one flag, the dataset tools'
  create and edit on MCP, REST and CLI.
- [ ] 2.14 Live, in each Tier 1 database's integration file (and the Athena / Databricks emission tests): tier-at-sale
  and tier-now groups and sums; the boundary instant at the greatest date; the as-of query. On DuckDB, ClickHouse and
  Snowflake also native-versus-generic parity over the data of `sql/conditioned-joins` › Parity. ClickHouse: the
  version refusal below the floor of task 1.1.

## 3. Declarations and checks

- [ ] 3.1 `condition: Expression | None` on `DatasetRelationship` (`core/field_expression.py`), its running form
  chosen as a field's is; pairs may be empty with a condition; `range_keys` on `SlayerDataset`
  (a Pydantic model per entry); `as_of()` in the expression grammar (`core/syntax.py` — the one reader of Mode B),
  valid only in a relationship condition. Verify: 2.1 and 2.2 declaration tests pass.
- [ ] 3.2 Condition binding: both sides' references resolved to fields by the canonical hop spelling; row-level and
  two-dataset checks; typed errors. Verify: 2.1 reference tests and 2.8 pass.
- [ ] 3.3 Save-time checks in `save_dataset` (source side at dataset validation, target side where the target is
  available, as the edge-name checks in `storage/base.py` do), with the query-time backstop. Verify: 2.8 passes.
- [ ] 3.4 Interval-hop recognition and as-of-key recognition, one function each, read by the proof, the lowering and
  the data check. Verify: 2.2 recognition tests pass.

## 4. The oriented edge and the audit

- [ ] 4.1 `OrientedRelationship` carries the condition and its declared direction through `_orient`, `follow`,
  inherited edges and alias copies. Verify: 2.1 reverse-direction test passes.
- [ ] 4.2 `provably_to_one` / `trusted_to_one`: the interval and as-of forms. Verify: 2.2 proof and overlap tests
  pass.
- [ ] 4.3 Route identity: a conditioned hop is opaque in path identity and no Ossie step. Verify: 2.1 path tests pass.
- [ ] 4.4 Audit each site of task 2.5, stating in the PR description whether it reads the pairs, the condition or
  both; fix each that assumes a first pair. Verify: every 2.5 regression passes.
- [ ] 4.5 Stage inheritance with reference extraction and remapping. Verify: 2.6 passes.
- [ ] 4.6 Joined populations follow conditioned relationships. Verify: 2.7 passes.

## 5. The carried instant

- [ ] 5.1 Resolve `as_of()` once per join path, before SQL, into the instant's expression and the alias that bound
  it; the typed refusal when the path has none. Verify: 2.3 passes.

## 6. SQL

- [ ] 6.1 `_hop_join` and the semi-join / association builders: `ON` = pairs and condition; condition-only joins.
  Verify: 2.4 generic cases pass.
- [ ] 6.2 Open-end bound: a per-dialect greatest value for dates and timestamps (table of task 1.2). Verify: 2.4
  bound cases pass.
- [ ] 6.3 Native as-of join per dialect (DuckDB / MotherDuck, ClickHouse, Snowflake), built as a syntax tree; note
  that sqlglot renders the three forms from three different constructions (design.md, Database probes). Verify: 2.4
  native cases pass.
- [ ] 6.4 ClickHouse: the version floor of task 1.1, refused before the query runs. Verify: the 2.14 ClickHouse
  refusal passes.

## 7. Data check

- [ ] 7.1 The range-key finding and its query, added to `validate_datasets` beside the ontology findings; surfaced by
  MCP, REST and CLI. Verify: 2.9 passes.

## 8. Storage, export, import, surfaces

- [ ] 8.1 Payload version 5 (reader, writer, minimal form), fingerprint, mapping of conditioned relationships to the
  `SLAYER` entry only. Verify: 2.10 passes.
- [ ] 8.2 Ossie export and its report. Verify: 2.11 passes.
- [ ] 8.3 dbt importer: range key and conditioned relationships from `validity_params`; reports. Verify: 2.12 passes.
- [ ] 8.4 `inspect`, search text, GraphQL, MCP / REST / CLI dataset tools, help topics. Verify: 2.13 passes.

## 9. Architecture and docs

- [ ] 9.1 Insert clause 3.5 into `architecture/semantics.arc42.md` after 3.4, verbatim from design.md decision 9.
  Verify: `poetry run la-arch-check` passes.
- [ ] 9.2 Docs: the relationships and datasets concept pages (conditions, the recognised interval spellings, range
  keys, as-of keys, `as_of()`, the greatest-value rule, ties), `docs/database-support.md` (native as-of, the
  ClickHouse floor), the dbt import page; `zensical.toml` nav for any new page. Verify: the docs build.
- [ ] 9.3 Comparison matrix: row C22 to "yes" in `examples/comparisons/matrix.yaml`, a SLayer probe mirroring
  `C22-mf2-scd2-as-of` in `probes.yaml`, regenerated `matrix.json`. Verify: the comparison checks pass.

## 10. Gates

- [ ] 10.1 The local test scope of `/la:pr` passes; `poetry run ruff check slayer/ tests/`,
  `poetry run basedpyright` (no new errors against the baseline), `poetry run la-arch-check` and
  `npx -y likec4@1.47.0 validate architecture` pass.
