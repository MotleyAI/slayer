Notes for every stage:

- Wire scenarios use upstream's scott model (`tests/_slayer_sql_fixtures.py`: `scott_engine`, `run`, `refused`,
  `seal_database`) served by an in-process Postgres-wire / Flight server on DuckDB; the `orders` / `contractors` /
  `things` scenarios use the fixtures the existing `tests/test_dev2172_*` and `tests/facade/` tests use.
- The Layer 2 gate checker `check_query_case(engine, case, *, conformance)` (`tests/_ossie_gate_suite.py`) takes any
  object with an async `execute_slayer_sql` returning `.columns/.data/.sql`; the wire run is an adapter with that
  shape over a psycopg connection.
- Type names in scenarios: `information_schema` uses today's `udt` names (`_UDT_NAME_BY_DATATYPE`), Flight today's
  JDBC names (`datatype_to_jdbc`), `DESCRIBE` the `DataType` value in upper case.
- The harness edits of §10 are approved verbatim (design decision 19); apply them as written.

## 1. Grammar (`core.syntax`)

- [x] 1.1 Read the row-limit spellings of `lang/statements` (`OFFSET` before `LIMIT`, `FETCH FIRST|NEXT … ONLY`, two limits refused); verify the "Row limits in every spelling" and "Two row limits" scenarios pass
- [x] 1.2 Read `$N` and `?` as positional placeholder nodes wherever a literal is read, `LIMIT` / `OFFSET` / `FETCH` counts included; refuse a mix of the two, and one in settings, item metadata or `WITH EXTEND`; verify the "Placeholders where none is read" scenario passes
- [x] 1.3 Bind positional values as a tree pass producing literal nodes per value type (design decision 4), with the typed missing-value error; verify the "A bound statement", "Question marks", "A value is a literal" and "A missing value" scenarios pass
- [x] 1.4 Read `timestamp with time zone '…'`, `timestamptz '…'`, `timestamp without time zone '…'` and `TIMESTAMP_TRUNC(x, UNIT)`; verify the "Postgres and BI spellings are read" scenarios pass
- [x] 1.5 Read `DESCRIBE <relation name>` as a statement; verify it parses and that the printer and the one-reader law tests (`tests/test_dev2172_one_mode_b_reader.py`, `tests/test_dev2187_one_reader_law.py`) still pass

## 2. Converter and entry point (`lang`, `engine/slayer_sql.py`)

- [x] 2.1 Accept an ordinary aggregate over a measure under `slayer` with the native meaning, keep it refused under `ossie-l2`; verify the two scenarios of `lang/conformance` pass and the existing `lang/measures` refusal tests still pass
- [x] 2.2 Add `parameters=` to `execute_slayer_sql` and its sync twin, with the count check; verify the "Positional values" and "A value never reaches the database as statement text" scenarios pass
- [x] 2.3 Give `OutputColumn` a datatype from the engine's stage typing of the final query, and add `describe_slayer_sql` with its sync twin, reading no database and running no guard (design decision 7); verify every `lang/discovery` › "A statement's output columns are typed without a database" scenario passes, "Types hold when run" over all upstream result cases included
- [x] 2.4 Type a query-backed dataset's catalog columns from its final stage's schema in `StorageCatalog`; verify the `facade/discovery` "A query-backed dataset" scenario passes
- [x] 2.5 Lower `DESCRIBE` to its rows (fields, measures, relationships) from the relation catalog, through `execute_slayer_sql` under both conformances; verify every `lang/discovery` › "DESCRIBE lists a relation's columns and relationships" scenario passes
- [x] 2.6 Lower SQL's `COUNT(*)` to the native spelling that is not deprecated, so a statement holding it returns no `deprecated_input` warning; verify `tests/test_dev2215_legacy_spellings.py::TestNeverSelfWarns::test_sql_statement` passes

## 3. Wire statements (`facade`, `pg_facade`, `flight`)

- [x] 3.1 Reduce `slayer/facade/translator.py` to routing: delete the `SELECT` translation, the metric lookups, the join overlay and `QueryResult`; a data statement is returned as its unchanged text. Verify `tests/test_law_one_sql_front_end.py` passes and the routing tests (probes, no-ops, read-only) pass
- [x] 3.2 Split a multi-statement simple query by source spans (design decision 2); verify the "Several statements in one string" scenario passes
- [x] 3.3 Run a data statement through `execute_slayer_sql` with the connection's conformance and bound values, on the Postgres wire and Flight, replacing each `QueryResult` use (design decision 8); verify every scenario of `facade/statements` › "A data statement returns what execute_slayer_sql returns" passes
- [x] 3.4 Answer Postgres `Describe` (statement and portal) and Flight `GetFlightInfo` / `CreatePreparedStatement` schemas from `describe_slayer_sql`, dropping Flight's `LIMIT 0` run; verify the "A statement's columns are typed without running it" scenarios pass
- [x] 3.5 Add the wire-side resolver for earlier schema names; verify the "public" scenario passes
- [x] 3.6 Replace the message-based SQLSTATE mapping with the class-based table (design decision 15) on simple, `Parse`, `Describe` and `Execute` paths and Flight; verify the "Errors carry a SQLSTATE by error type" scenarios pass
- [x] 3.7 Keep usage reporting and OpenTelemetry recording for wire queries; verify the "A wire query is counted" scenario and `tests/test_dev2172_usage_features.py` pass
- [x] 3.8 Run upstream's query cases through the Postgres wire on DuckDB under both conformances in the unit suite; verify all 52 × 2 have their declared state

## 4. Parameters on the wire

- [x] 4.1 Postgres: bind decoded values through `parameters=`, delete `_substitute_params`, `literal_for_substitution` and the `$N` regexes; count and type parameters from the statement (design decision 5); keep the empty-string rule. Confirm first which value types `literal_for_substitution` accepts today and accept at least those. Verify every `facade/parameters` scenario on the Postgres wire passes
- [x] 4.2 Flight: parameter schema from `CreatePreparedStatement`, stateless `DoPut` binding returning a handle that carries the bound row (design decision 6), one-row and count checks; verify the "Flight SQL binds parameters" scenarios pass with a pyarrow Flight SQL client

## 5. Conformance on a connection

- [x] 5.1 Postgres: `slayer.conformance` from startup `options`, `SET`, `RESET`, `SHOW`, `current_setting`; Flight: the `x-slayer-conformance` header; refusal of other values. Verify every `facade/conformance` scenario passes

## 6. Discovery

- [x] 6.1 Build the wire catalog from one snapshot of `lang`'s relation catalog per refresh (design decision 9): schemas are models, columns are fields then measures, listing rules for hidden / unsupported / query-backed datasets; delete the generated-metric catalog in `slayer/facade/catalog.py`. Verify `facade/discovery` › "The wire catalog is the relation catalog" and "One schema per model" scenarios pass
- [x] 6.2 `information_schema.columns`: `data_type` marker, `column_kind` `FIELD` / `MEASURE`, base `udt_name`; `pg_attribute` / `pg_type` base types; verify the "Measures are columns marked as measures" scenarios pass, the psycopg and pyarrow clients included
- [x] 6.3 Flight: type-name and remarks field metadata in `GetTables` schemas and statement schemas; verify the "Flight field metadata" and "A measure's description" scenarios pass
- [x] 6.4 `information_schema.table_constraints` and `key_column_usage` rows for relationships, with the SLayer columns; verify the "Relationships are RELATIONSHIP constraints" scenarios pass and Metabase's captured sync golden still returns no foreign keys
- [x] 6.5 Comments for tables, fields and measures; verify the "Labels and descriptions are comments" scenario passes
- [x] 6.6 Re-point `tests/test_dev2172_honest_catalogs.py` at the new catalog under both conformances (design decision 12); verify the "Every column of every relation" scenario passes

## 7. Restated facade specs

- [x] 7.1 Verify every scenario of the `facade/projection`, `facade/time-filter-translation` and `facade/list-values` deltas passes through the wire

## 8. Remnants of the dbt Semantic Layer stand-in

- [x] 8.1 Delete `INFORMATION_SCHEMA.METRICS` / `DIMENSIONS` (`slayer/facade/info_schema.py`, `catalog_sql.py`), the generated metric names and `row_count`, and quoted dotted joined-dimension names; verify the "A removed relation and name" scenario passes
- [x] 8.2 Delete `slayer/flight/_capture_stub.py`, `tests/flight/capture_dbt_jdbc.py`, `tests/flight/fixtures/capture-latest.jsonl`, the `capture_stub` fixture, and the `environmentId` handling in `slayer/flight/auth.py`; verify `tests/flight/` passes
- [x] 8.3 Delete the re-export shims `slayer/flight/translator.py`, `catalog.py`, `info_schema.py`, `probe_queries.py` and point their importers at `slayer.facade`; verify `la-arch-check` and the type check pass
- [x] 8.4 Drop "dbt-SL" / "dbt Semantic Layer JDBC" wording from `slayer/flight/cli.py`, `slayer/cli.py`, comments in `slayer/flight/handlers.py` and `slayer/facade/`; verify `slayer flight --help` no longer mentions it

## 9. Existing tests aligned with the plan (approved; design decision 20)

- [x] 9.1 `tests/facade/test_translator.py`, `test_translator_metabase_fingerprint.py`, `test_translator_cross_model_guard.py`, `test_translator_time_bound_instants.py`, `tests/flight/test_translator.py`: assert results and typed `lang` errors through the wire entry point instead of the built `SlayerQuery`; lifted refusals (one `JOIN`, non-`LEFT` join, aggregate over a saved metric, cross-dataset metric) become passing cases; routing tests stay
- [x] 9.2 `tests/facade/test_translator_time_filter_e2e.py`: keep the expected rows, drop the assertions on `date_range`
- [x] 9.3 `tests/facade/test_info_schema.py`, `test_catalog.py`, `test_catalog_joins.py`, `test_catalog_flatten_filter.py`, `test_catalog_grouped_by_schema.py`, `test_catalog_sql.py`, `test_catalog_sql_metabase_golden.py`: no `METRICS` / `DIMENSIONS` or generated names; schemas are models; the measure marker; relationship constraints
- [x] 9.4 `tests/test_dev2172_facade_projection.py`, `test_dev2215_facade_extraction.py`, `test_dev2172_list_dimensions.py`, `test_dev2137_facade_lists.py`, `test_list_set_equality_facade.py`, `test_time_of_day_outputs.py`: same catalog changes; unaliased result names follow `lang`
- [x] 9.5 `tests/pg_facade/test_connection.py`, `test_bind_empty_string_classifier.py`, `test_dev2018_bucket_oids.py`: bound values, not substituted text; types from `describe_slayer_sql`
- [x] 9.6 `tests/flight/test_handlers.py`, `tests/flight/conftest.py`: parameter binding added, capture fixture and dbt-driver notes removed
- [x] 9.7 `tests/integration/test_integration_pg_facade.py`, `test_integration_flight.py`, `test_integration_flight_pyarrow_client.py`, `test_metabase_e2e.py`: schema names, removed relations, result names; the strict xfail on `LEFT JOIN AVG` over a joined column is expected to pass and is then removed
- [x] 9.8 `tests/test_docs_guards.py`: remove `getting-started/flight-sql.md` from `NAV_EXEMPT`
- [x] 9.9 `tests/test_dev2220_compliance_page.py`: `OPEN_CLAIM_CONDITIONS` is `("l2-exact-numerics",)`
- [x] 9.10 `tests/test_dev2172_one_mode_b_reader.py`: extend its reader check to the wire packages

## 10. Architecture

- [x] 10.1 Add `tests/test_law_one_sql_front_end.py`: no module of `slayer.facade`, `slayer.pg_facade` or `slayer.flight` reads a statement tree of `core.syntax` or constructs a `SlayerQuery`; verify it fails on `main` and passes here
- [x] 10.2 Apply the three approved harness edits (design decision 19) and run `la-arch-diagrams`; verify `la-arch-check` and `npx -y likec4@1.47.0 validate architecture` pass
- [x] 10.3 `architecture/index.yaml`: add `python.protocols` to the `lang` group's `touches`; verify `la-arch-check` passes

## 11. Docs

- [x] 11.1 Rewrite `docs/interfaces/pg-facade.md` and `docs/interfaces/flight-sql.md` so each opens with a short usage section a new reader can follow top to bottom: start the server, connect with one common client (`psql` and psycopg for the SQL API; the ADBC Flight SQL driver for Flight), list the relations, `DESCRIBE` one, run a query with a measure and one with a bound parameter. Reference material follows below it: routing, parameters, the conformance setting, discovery, type mapping, errors, and how the datasource of a statement is chosen (the page says the startup database selects it; the code resolves per statement). Every command and query of the usage section is run against the demo and its real output shown; verify `tests/test_docs_guards.py` passes
- [x] 11.2 `docs/interfaces/slayer-sql.md`: the wire protocols take SLayer SQL; `DESCRIBE`; positional placeholders; the new spellings
- [x] 11.3 `docs/interfaces/ossie-compliance.md`: measure discovery delivered, `l2-measure-discovery` removed from the open conditions; verify `tests/test_dev2220_compliance_page.py` passes
- [x] 11.4 `docs/reference/cli.md` wording; delete `docs/getting-started/flight-sql.md` and any link to it; verify the nav-coverage test passes
- [x] 11.5 Upgrade note for the BREAKING items of the proposal, linked from the nav
- [x] 11.6 Add `docs/getting-started/sql-interfaces.md`, one simple page for both doors: when to use which, the two start commands, one connect-and-query example each (run against the demo, real output shown), and links to the two interface pages. Add it to the `nav` in `zensical.toml` and link it from `docs/getting-started/index.md`; verify the nav-coverage test passes

## 12. Gates

- [x] 12.1 Run the local test scope, `poetry run ruff check slayer/ tests/`, the type check against its baseline, `la-arch-check`, and `openspec validate --all --strict`; all pass
- [ ] 12.2 Run the Metabase live e2e (`poetry run pytest -m metabase_e2e tests/integration/test_metabase_e2e.py`); it passes
