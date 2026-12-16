## 1. Tests first

- [ ] 1.1 Add the scenario fixture of `queries/exact-decimals` (table `big`, a plain Ossie document with no `db_type`) for SQLite, DuckDB and Postgres; verify the fixture loads on all three and that SQLite's `amount` and `small` are `TEXT` columns.
- [ ] 1.2 Write executed tests for every scenario of "A Decimal value is never computed through a float", "Decimal typing", "A fractional literal is a Decimal", "A declared Decimal over a non-decimal value casts to a fixed decimal" and "A rounded quotient of exact numbers is computed in decimal" on SQLite, DuckDB and Postgres, comparing decimals by value; verify each fails for the stated reason before implementation.
- [ ] 1.3 Write the SQLite tests of "SQLite computes decimals in decimal arithmetic", one test per named position (comparisons, `IN`, `BETWEEN`, null-safe equality, `HAVING`, `GROUP BY`, `DISTINCT`, `count_distinct`, join equality, grain join-backs, window frames, partitioned aggregates, `collect`, ranked `first` / `last`, percentile and the statistical aggregates, the time spine, `limit` / `offset`, non-numeric text, a numeric-affinity column); verify each fails before implementation.
- [ ] 1.4 Write rendering tests on all nine Tier-1 dialects for the cast to precision 38 and scale 9, the fractional literal, the rounded quotient, and a `Decimal` sum with no float cast; verify they fail before implementation.
- [ ] 1.5 Add executed scenarios to the MySQL, ClickHouse, SQL Server and Trino integration files for the sum, the constant factor, the rounded quotient with its tie and near-tie, and (ClickHouse) the product and `%` of "Exactness holds within the database's decimal precision"; verify they are collected.
- [ ] 1.6 Write the wire tests of "Wire surfaces carry a Decimal column as a decimal": Postgres row description and catalog, Flight statement schema and `GetTables`, the nine-digit rounding, the too-wide value's typed error, NULLs and lists; verify they fail before implementation.
- [ ] 1.7 Write tests for the modified requirements: `CAST(x AS DECIMAL(10,2))` is planned `Decimal`; an `Integer` and `Decimal` conditional is `Decimal`; GraphQL types `sum` / `max` of a `Decimal` field as `Decimal` and `avg` as `Float`; SQLite with a `Float` field over a `DECIMAL(18,2)` column keeps the float cast. Verify they fail before implementation.
- [ ] 1.8 Move the probe `decimal_exact` out of the gap list in `tests/_dev2220_compliance_gaps.py` into a passing test; verify the gap-list test and the compliance-page test agree on the remaining rows.
- [ ] 1.9 List every existing test that pins the old behaviour (a float where a decimal is now returned, `Float` where `Decimal` is now typed, `float8` / `float64` for `Decimal`, a fractional literal typed `Float`); ask for approval to align each, naming the file and the change, before editing any. Known so far: `tests/gql/test_member_types.py` (`exact_rev`, `sum` / `max` of `amount` typed `Float`), `tests/test_dev2373_typed_stage_fields.py`, `tests/test_column_metadata.py`, `tests/test_dev2280_numeric_semantics.py`, `tests/test_ossie_shapes_datatypes.py`.

## 2. The kind and the typing rules

- [ ] 2.1 Give `Decimal` its own engine kind and make it its own canonical type in `slayer/core/enums.py`; verify `DataType.DECIMAL.is_numeric` holds and `canonical_datatype(DECIMAL)` is `DECIMAL` by unit test.
- [ ] 2.2 Update every site that branches on the double kind, stating the behaviour for the decimal kind at each; verify by the typing tests and by `poetry run basedpyright` reporting no new error:
  - `slayer/core/keys.py` `_joined_known_types` (a numeric mix is no longer always `Float`), `aggregation_result_type` and `classify_aggregation` in `slayer/core/enums.py` (the float classes split: `sum` over `Decimal` is `Decimal`), the aggregation-eligibility table at `enums.py` (`TypeKind.DOUBLE: _NUMERIC_AGGREGATIONS`);
  - `slayer/engine/elaborate_env.py` (the INT/DOUBLE list widening near line 2355, the kind → word table near 2068, numeric element checks);
  - `slayer/engine/plan.py` `_NUMERIC_ORDER`;
  - `slayer/sql/render/aggregates.py` (distinct-aggregate widening), `slayer/sql/dialects/_ordered_set_split.py` (percentile routing), `slayer/sql/dialects/base.py` (the cast source check near 1261 and `integer_avg` input handling near 1928), `slayer/sql/dialects/clickhouse.py` (cast handling near 544, the input check near 893), `slayer/sql/dialects/sqlite.py` (the kind checks near 644 and 1138), `slayer/sql/dialects/postgres.py` (the array element type table);
  - `slayer/sql/dialects/snowflake.py` and `slayer/sql/dialects/tsql.py` (the direct `DECIMAL` / `NUMERIC` → `Float` tables: these feed the column-type probe, whose contract is unchanged, so they stay unless a typing test shows otherwise);
  - `slayer/live_schema/ingestion.py` (the kind check near 1235), `slayer/live_schema/type_refinement.py` (near 65), `slayer/live_schema/schema_drift.py`;
  - `slayer/flight/types.py`, `slayer/flight/handlers.py`, `slayer/pg_facade/types.py`, `slayer/facade/datatypes.py`, `slayer/facade/catalog_sql.py` (see group 7).
- [ ] 2.3 Type a non-whole numeric literal as `Decimal` and a whole-number one as `Integer` in `literal_type`; verify by the literal scenarios and the unchanged-path tests (lists, percentile `p`, filters).
- [ ] 2.4 Type `sum`, `min`, `max`, `first`, `last`, `percentile_disc`, `cumsum`, `change` and windowed `sum` / `min` / `max` over `Decimal` as `Decimal`, and leave `avg`, `weighted_avg`, `median`, the interpolating percentile, `change_pct` and the statistical aggregates `Float`; verify by "Exact aggregates" and "Float results".
- [ ] 2.5 Type a cast to `DECIMAL` / `NUMERIC` as `Decimal`; verify by the `queries/casts` scenario "Cast to a decimal type is a Decimal".
- [ ] 2.6 Type `round|trunc(a / b, n)` over exact operands with a literal `n ≤ 9` as `Decimal`, and every other quotient `Float`; verify by "A ratio rounded in decimal" and "Beyond nine digits the quotient is a float".

## 3. Casts

- [ ] 3.1 Make the one slot-cast funnel read the slot's type: no float cast for a `Decimal` slot at a projection, filter, order key, ranked value or stage boundary; keep the `db_type` mechanism for a non-`Decimal` field over an exact column, an `Integer` field over a wide exact column, and opaque values. Verify by "A sum keeps every digit", "Every position keeps the decimal" and the unchanged `aggregations/native-type-preservation` scenarios.
- [ ] 3.2 Cast a declared `Decimal` over a non-decimal value to the dialect's decimal of precision 38 and scale 9 through one dialect hook (BigQuery `NUMERIC`; ClickHouse with its rounding step), and do not coerce a value already typed `Decimal`; verify by the three scenarios of that requirement and the `queries/column-metadata` tests.
- [ ] 3.3 Carry a `Decimal` stage column and a query-backed dataset's `Decimal` column as they are; verify by "A query-backed dataset keeps the decimal" and the multi-stage test.

## 4. Dialect renderings

- [ ] 4.1 Render a fractional literal as an exact decimal on ClickHouse and BigQuery where it takes part in a `Decimal` operation; verify by "Exact literals on ClickHouse and BigQuery".
- [ ] 4.2 Render the rounded quotient through one dialect hook: DuckDB by 128-bit integer division rounded once; the other engines with the dividend cast to carry `n + 10` fractional digits, a native division, the rounding, and a final cast to scale `n` where `ROUND` keeps the input scale (Trino, SQL Server, ClickHouse); BigQuery through `BIGNUMERIC`. Verify by "The quotient on every dialect" and the executed tie and near-tie scenarios.
- [ ] 4.3 On ClickHouse, widen a `Decimal` product's operands to the widest decimal and give a `Decimal` `%` a divisor of the dividend's scale; verify by the two ClickHouse scenarios in the integration file.
- [ ] 4.4 Re-run the scratch probes' key expressions against each rendering that does not execute locally and record any difference from design.md "Probed facts" before relying on it.

## 5. SQLite

- [ ] 5.1 Register the decimal functions on the connection: arithmetic, unary minus, modulo, comparison, the rounding functions, the rounded quotient, the cast to a sized decimal, `sum` / `min` / `max` as aggregates and window functions with an inverse step, and the decimal collation; verify by unit tests of each function on values, NULL and non-numeric text.
- [ ] 5.2 Read a `Decimal` field as canonical decimal text (NULL for text that is not a number) and route every `Decimal` operation, comparison, ordering, grouping, distinct and join equality through those functions and the collation from the one ValueKey renderer; verify by the group 1.3 tests.
- [ ] 5.3 Convert a `Decimal` operand to REAL where it enters an operation typed `Float`; verify by "Float operations read the decimal as a number".
- [ ] 5.4 Return a `Decimal` column's cells as Python `Decimal` through one dialect hook applied where the engine builds the response rows; verify the JSON outputs write them as numbers with their digits.
- [ ] 5.5 Make the existing `slayer_cast_decimal` and the digit-taking `slayer_round` / `slayer_trunc` return decimal text for a `Decimal` result, keeping their current values; verify the `queries/casts` SQLite scenarios still pass.

## 6. Checks at save time

- [ ] 6.1 Confirm the save-time type checks read the new typing (a `Decimal` metric over a text field keeps its numeric-function error; a conditional mixing `Decimal` and text is refused); verify by a save-validation test per case.

## 7. Wire surfaces

- [ ] 7.1 Map the decimal kind to `numeric` on the Postgres wire (row description, `information_schema.columns`, `pg_attribute` / `pg_type`) and keep `Float` at `float8`; verify by the Postgres wire scenarios.
- [ ] 7.2 Map the decimal kind to `decimal128(38, 9)` with the type name `DECIMAL` on Arrow Flight (statement schema and `GetTables`), quantise each cell half away from zero, raise the typed error for a value that does not fit, and remove the `Decimal` → float conversion in the cell fitter; verify by the Flight scenarios.
- [ ] 7.3 Check GraphQL member typing follows the projected type with no change of its own; verify by the modified `graphql/schema` scenarios.

## 8. Docs

- [ ] 8.1 `docs/concepts/datasets.md`: the type table row for `Decimal`, the aggregation table, and a short section on exact decimals (what is exact, what is `Float`, the literal rule, the rounded quotient); verify with `tests/test_doc_examples.py`.
- [ ] 8.2 `docs/interfaces/ossie-compliance.md`: remove the row `format-decimal-exact`; verify the page test.
- [ ] 8.3 `docs/osi/osi_export.md` and `docs/database-support.md`: SQLite's decimal text, ClickHouse's widening, BigQuery `NUMERIC`, and the Trino and SQL Server scale cut past 38 digits.
- [ ] 8.4 `docs/interfaces/pg-facade.md` and `docs/interfaces/flight-sql.md`: the wire mappings and Flight's nine-digit rounding.
- [ ] 8.5 `docs/reference/graphql.md`: `sum` and `max` over `Decimal`.
- [ ] 8.6 State the behaviour changes for the release notes in the PR description: a fractional literal is `Decimal`; the Postgres-wire and Flight types of a `Decimal` column.

## 9. Gates

- [ ] 9.1 Run the local test scope and fix until green.
- [ ] 9.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture`; verify each passes with no new finding.
