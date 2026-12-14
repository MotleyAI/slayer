## 1. Corpora and capture tooling

- [x] 1.1 Build `tests/facade/fixtures/superset_v6_1_corpus.jsonl` from `tests/corpora/raw/superset_6_1_0_capture.jsonl` and `tableau_v2023_1_corpus.jsonl` from `tests/corpora/raw/tableau_2023_1_20_capture.jsonl`: one entry per distinct statement text (verbatim), with protocol (`simple` / `extended`, Tableau's Parse records are extended, with their parameter oids), class (`probe`, `catalog`, `noop`, `write`, `data`, `empty`), oracle tag (`differential`, `pinned`, `refused-25006`, `clock`) and, for a pinned entry, its rows and the reason when it is pinned because DuckDB reads the text otherwise. The raw files are already cleaned of non-tool traffic (psql probes, masked re-runs, two malformed probe charts); the Superset capture's statements were sent while `tests/corpora/superset/capture_serve.py` patched bugs 1–6, so they are what Superset sends once those are fixed. Verify: a loader test reads both fixtures and checks every entry has a known class and oracle, and every `differential` entry reads no measure column.
- [x] 1.2 Write the corpus golden `tests/facade/test_bi_corpora.py` (unit, in-process, DuckDB): build the jaffle demo with "today" frozen at 2026-12-10 (demo build and the engine's clock), serve it over the Postgres wire in-process, replay each entry with its protocol (extended entries Parse/Bind/Describe/Execute), and check its oracle plus row description == `Describe` (spec `facade/bi-corpora` › A captured BI corpus is answered as the tool needs). Pinned rows are generated once by a regeneration helper and reviewed. Verify: the test collects every entry and fails before §2–§7 land.
- [x] 1.3 Turn `tests/corpora/` probe scripts into committed capture tooling (not collected by pytest, ruff- and basedpyright-clean): the capturing server without the bug workarounds, the Superset driver(s) and Dockerfile, the Tableau `.twb` generator, REST driver, container hooks (`container/`) and `rpm-shim`, plus `tests/corpora/README.md` with the re-capture recipe (versions: Superset 6.1.0 + psycopg2, SQLAlchemy 1.4.54; Tableau Server 2023.1.20 + pgjdbc 42.7.4, trial via `pre_init_command`; current Tableau needs `LICENSE_KEY`, read from the environment, never committed) and the curation rules of 1.1. Drop `rerun_masked.py` and `analyze.py` if nothing in the recipe needs them. Verify: `poetry run ruff check tests/` passes.

## 2. Statement handling

- [x] 2.1 Probes answer their `pg_catalog.`-qualified spellings; `pg_backend_pid()` a per-connection integer; `server_version_num` `140000` in `SHOW`, `current_setting`, `pg_settings` (`slayer/pg_facade/probes.py`, `identity.py`, `facade/catalog_sql.py`). Verify: `facade/statements` › Qualified and driver probes.
- [x] 2.2 `SELECT … INTO`, `CREATE [LOCAL] TEMPORARY TABLE`, `DROP TABLE` routed as writes (`25006`) (`slayer/facade/translator.py`). Verify: › Temporary tables are writes.
- [x] 2.3 An empty / comment-only statement gets `EmptyQueryResponse` in the extended protocol (`slayer/pg_facade/connection.py`). Verify: › An empty statement in the extended protocol.
- [x] 2.4 Conversion raises only `SlayerError` subclasses (no pydantic `ValidationError` escapes `convert` / `describe_slayer_sql`), so `refusal_sqlstate` types every refusal. Verify: a test converting statements that hit native-model validation gets a typed error, never `XX000`.

## 3. The pg_catalog emulation

- [x] 3.1 Every served `pg_catalog` relation gets Postgres 14's columns, types and order; `int2vector` / `oidvector` / array columns become DuckDB arrays with 1-based subscripts, `unnest`, `generate_subscripts`, `= ANY`, `array_length`; relations drivers read and SLayer does not serve (`pg_sequence` and any the corpora read) are added empty; remove `_rewrite_pg_any_array`. Verify: `facade/discovery` › The catalog relations are Postgres's (Array columns).
- [x] 3.2 `format_type(oid, typmod)` from an OID → Postgres name table (`'???'` for unknown oids, `'-'` for 0); `json_build_object`, `pg_get_serial_sequence`, `pg_get_expr`, `pg_get_constraintdef`, `pg_get_indexdef`, `information_schema._pg_expandarray` as Postgres. Verify: › format_type; › SQLAlchemy reflects a table; › pgjdbc's key queries; the Metabase corpus golden stays green.

## 4. Keys

- [x] 4.1 Carry `primary_key` (with field order) through `slayer/lang/catalog.py` (`CatalogField`) and `slayer/facade/catalog.py` (`FacadeField`) into the snapshot.
- [x] 4.2 Derive PKs and FKs per `facade/discovery` › Primary and foreign keys are listed where the model declares a key (exact key match, ordered by key; `ONE_TO_MANY` inverted; `MANY_TO_MANY` none; hidden or withheld key fields disable the PK and every FK to it).
- [x] 4.3 List them in `pg_constraint`, `pg_index` + index `pg_class` rows, and `information_schema` `table_constraints` / `key_column_usage` / `referential_constraints` / `constraint_column_usage`; keep `RELATIONSHIP` rows as today. Verify: › A many-to-one relationship to a key; › Each cardinality; › A composite key; › No key, a partial key, a hidden key.
- [x] 4.4 Serve the keys through Flight's `GetPrimaryKeys` / `GetImportedKeys` / `GetExportedKeys` / `GetCrossReference` (`slayer/flight/handlers.py`) from the same snapshot. Verify: the Flight half of › A many-to-one relationship to a key.

## 5. SLayer SQL (lang / core.syntax)

- [x] 5.1 Decouple result names from native aliases in `slayer/lang/lower.py`: a select item whose SQL alias is not a valid native name, or clashes with another alias or a stage, gets a fresh native alias derived from it; the SQL alias is the result name only and is never parsed as an expression; quoted relation / CTE aliases of any text resolve. Verify: `lang/result-names` › Aliases that are no identifiers, › Two quoted aliases that repeat; `lang/statements` › Tableau's names.
- [x] 5.2 A top-level `*` (and each branch of an outermost set operation) under `slayer` reads as fields then measure columns; `ossie-l2` unchanged. Verify: `lang/conformance` › Star over a relation with measures, › Star means its explicit list, › A relation without measures, › Ossie Layer 2 keeps its refusal; `facade/statements` › A zero-row projection.
- [x] 5.3 BI spellings in `slayer/core/syntax.py` / `slayer/core/enums.py`: literal ISO `TO_DATE` / `TO_TIMESTAMP` (placeholders bound to strings included), `dow` (Postgres numbering, `day_of_week % 7`, custom aggregation `dow` still wins; `weekday` refused, error naming `date_part('dow', x)`), `epoch`, `<numeric> * INTERVAL`. Verify: `queries/date-functions` scenarios (Sunday is dow 0, Epoch seconds, Extract of dow and epoch, dow as a function, weekday and dow as parts, A multiplied interval, Stray interval rejected, An ISO format over a literal, Format argument refused, A malformed literal) on every Tier-1 dialect runnable locally; `queries/scalar-functions` › A format string over a column; `lang/statements` › Superset's time range, › Tableau's week arithmetic.

## 6. Session defaults

- [x] 6.1 `slayer.<setting>` session state for the eight settings: startup options, `SET`/`RESET`/`RESET ALL`/`DISCARD ALL`/`SHOW`/`current_setting`, value reading (flags as Postgres, `variables` through the option grammar at `SET`), `22023` refusals (`slayer/pg_facade/connection.py`, `slayer/facade/statements.py`, `slayer/lang/options.py`). Verify: `facade/session-settings` › SET, SHOW and RESET; › RESET ALL and DISCARD ALL keep startup values; › Refused values and names.
- [x] 6.2 One effective-settings merge (startup < `SET` < the statement's outermost `WITH`, `variables` whole-map) fed to Parse, Bind, Describe, parameter typing and Execute; outermost query only. Verify: › A default and an override; › Describe reads the defaults; › A default a statement cannot take; › CTEs keep their own settings.

## 7. Conformance

- [x] 7.1 `ossie-l3` refused on both doors with the message naming REST, MCP, the Python client and the CLI. Verify: `facade/conformance` › Ossie Layer 3; › An unknown value.

## 8. Live e2e

- [x] 8.1 `tests/integration/test_superset_e2e.py` (markers `integration`, `superset_e2e`) and its fixture: Superset 6.1.0 + psycopg2 image (from `tests/corpora/superset/Dockerfile`), host network, in-process token-protected `pg-serve` on the jaffle demo with "today" frozen; connection test, dataset creation for every jaffle dataset with columns, types, PK and FK, the fixed chart set with rows equal to the corpus pins, and a SQL Lab query. Register the marker; exclude it from the CI integration invocations as `metabase_e2e` is. Verify: `facade/bi-corpora` › Live Superset, run locally (Docker).
- [x] 8.2 `.github/workflows/superset-e2e.yml` modelled on `pg-facade-e2e.yml` (tested-tree gate, image cache, `SLAYER_REQUIRE_LIVE_ENV`), path-gated on `slayer/pg_facade/**`, `slayer/facade/**`, `slayer/lang/**`, `slayer/core/syntax.py`, `slayer/core/enums.py`, `slayer/core/errors.py`, `slayer/engine/slayer_sql.py`, the corpus fixtures, its tests and the workflow; document it in `.github/workflows/README.md`. Verify: `actionlint` (or the repo's workflow check) passes.
- [x] 8.3 Metabase e2e case: `orders.customer_id` synced as an FK to `customers.id`, and an MBQL question grouping `orders` by `customers.name` through it returns the rows of the equivalent SLayer SQL join. Verify: `facade/bi-corpora` › An implicit join in Metabase, run locally (Docker).

## 9. Existing tests aligned with the plan (approved)

- [x] 9.1 `tests/test_heal_date_parts.py`: `dow` / `DOW` leave the ambiguous-weekday parametrisations (line 33 `AMBIGUOUS_WEEKDAYS`, its use at line 182); `dayofweek` and `weekday` stay.
- [x] 9.2 `tests/test_wire_statements.py::test_a_zero_row_star_projection`: expected columns are `emp`'s fields then its measure columns, zero rows.
- [x] 9.3 `tests/test_slayer_sql_conformance.py` readings `"a top-level star"` and `"a top-level relation star"`: columns gain `dept_count`, rows gain its value.
- [x] 9.4 `tests/test_wire_discovery.py::test_a_relationship_is_no_foreign_key`: an FK exists exactly where a relationship references its target's declared PK, in `table_constraints` and `pg_constraint`; none for the others.
- [x] 9.5 `tests/facade/test_catalog_joins.py::test_a_relationship_is_listed_on_its_source_only`: the `pg_constraint == []` assertion becomes the PK / FK rows those fixtures declare; the `RELATIONSHIP` row stays on the source only.
- [x] 9.6 `tests/facade/test_catalog_sql.py`: `test_is_table_constraints_lists_a_relationship_on_its_source` and `test_is_key_column_usage_lists_a_relationships_source_columns` gain the `PRIMARY KEY` / `FOREIGN KEY` rows and key columns where the demo catalog declares keys; `test_a_relationship_is_no_primary_or_foreign_key` becomes the positive check of those rows.
- [x] 9.7 `tests/facade/test_catalog_sql_metabase_golden.py::test_corpus_15_fk_introspection_zero_rows`: Metabase's FK query returns the `orders.customer_id → customers.id` row.

## 10. Docs

- [x] 10.1 `docs/interfaces/pg-facade.md`: session settings (`slayer.<setting>`, precedence, values), primary and foreign keys, the verified tools and versions (Superset 6.1.0, Tableau 2023.1.20, Metabase), `ossie-l3` refusal; `docs/interfaces/flight-sql.md`: key commands; `docs/interfaces/slayer-sql.md`: quoted aliases, BI spellings, `dow` / `epoch`, the star rule; the date-function and scalar-function concept pages: `dow`, `epoch`, multiplied intervals, the `TO_DATE` / `TO_TIMESTAMP` carve-out; an upgrade note (star rule, keys). Verify: every page touched is in `zensical.toml` nav, and the docs build passes.

## 11. Gates

- [x] 11.1 Local test scope (`la-affected-tests --base main` plus the corpus goldens, the Metabase corpus golden, both e2e suites locally) green; `poetry run ruff check slayer/ tests/`; `poetry run basedpyright` (no new errors vs baseline); `poetry run la-arch-check`; `npx likec4 validate`.
