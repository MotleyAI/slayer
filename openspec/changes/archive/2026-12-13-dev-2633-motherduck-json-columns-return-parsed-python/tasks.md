## 1. Tests first (pr-tests)

- [x] 1.1 Codec unit tests (`core.format`): `JsonText` JSON form embeds the text verbatim (object, array, string,
  number with exact digits, `null`), at any depth (inside lists and dicts); text form is verbatim; `NaN`, `Infinity`,
  empty / whitespace-only and otherwise invalid text go out as a JSON string; duplicate keys kept; deep nesting; a
  plain `dict` / `list` keeps today's encoding — verify they fail before implementation
- [x] 1.2 Classifier unit tests: scalar JSON / list of JSON / ordinary list / other, per dialect, over description rows
  — case, `Nullable(JSON)`, `json[]`, `jsonb[]`, DuckDB `JSON[]`, Snowflake `VARIANT` / `OBJECT` (JSON) vs `ARRAY`
  (list), ClickHouse `JSON` / `Object('json')`, an unknown type code — verify they fail before implementation
- [x] 1.3 DuckDB in-process client tests (unit): object, JSON `null` vs SQL NULL, `"abc"`, a big number, `JSON[]`
  with `{"b":2}` / `null` / SQL NULL elements — assert `JsonText` cells from `SlayerSQLClient.execute()` directly
- [x] 1.4 Postgres client tests via `pytest-postgresql` (unit), each of psycopg, psycopg2, pg8000 (sync) and psycopg,
  asyncpg (async): `json` and `jsonb` object, `null` vs SQL NULL, `"abc"`, big number, `jsonb[]` / `json[]` elements
  — assert `JsonText` cells through real engines
- [x] 1.5 MotherDuck client tests over `tests/_motherduck_fake.py` returning OID 114 cells (`{"a":1}`, `null`,
  `"abc"`, SQL NULL) — assert row values, not only column metadata; extend the fake only as far as needed
- [x] 1.6 Reader-order regression tests: a result mixing a JSON column with a Snowflake `ARRAY` and with ClickHouse
  `Bool` / `Array(T)` columns (fake description rows) keeps each existing reader's output
- [x] 1.7 Output-path tests for an object cell and a JSON `null` / SQL NULL pair: MCP json / csv / markdown, REST,
  CLI json and table, Postgres wire, Arrow Flight — JSON forms carry the object and `null`; text forms carry the
  server's text and `null` vs empty / SQL NULL
- [x] 1.8 Integration (`@pytest.mark.integration`): MySQL, ClickHouse, Trino (testcontainers), Snowflake and BigQuery
  (live), MotherDuck live suite — one JSON-column scenario each (object, `null` vs SQL NULL). Before writing each,
  probe what its driver returns today; if a Tier-1 driver's decoding cannot be switched off, STOP and ask. Probed:
  MySQL, Trino, Snowflake and ClickHouse return text (marking only); BigQuery parses (decision 15). ClickHouse's JSON
  holds objects only and is never Nullable, so its scenario is the object alone
- [x] 1.9 Fix the dispatch wait in `tests/test_motherduck_statement_timeout.py`
  (`test_an_abandoned_statement_is_still_cancelled_at_its_timeout`): wait on the task and the server's receipt with a
  `_PROMPT` deadline; a task finished first is awaited so its error surfaces; the task is always awaited before the
  test ends — verify the test still passes and fails fast (not hangs) when `execute` raises early
- [x] 1.10 Leave `tests/integration/test_dev2172_postgres.py` unchanged; it must still pass after implementation
- [x] 1.11 Unit tests for decision 15: the parser attribute the wrapper replaces exists in the installed
  `google-cloud-bigquery`; code outside SLayer's execute / fetch still gets the library's parsed JSON

## 2. Implementation (pr-implement)

- [x] 2.1 Add `JsonText(str)` to `slayer/core/format.py` and its JSON / text forms in the one codec (strict validity
  check, verbatim embed, JSON-string fallback) — verify 1.1 passes
- [x] 2.2 Add the shared JSON-type classifier on the dialect (reads `json_db_types`, normalises case / wrappers /
  array forms, excludes `ARRAY`-typed) — verify 1.2 passes
- [x] 2.3 Replace `_fetch_rows`' reader application with one metadata-driven read step: classify each column once,
  apply the dialect's `result_readers`, then mark JSON cells and JSON list elements as `JsonText`, in that order —
  verify 1.6 passes
- [x] 2.4 Add one dialect hook that keeps JSON as text on an engine, installed on every engine path (factory sync
  engines, dialect `build_engine`, the client's async builder): DuckDB replaces duckdb-engine's JSON result
  processor; Postgres covers psycopg (sync and async), psycopg2, pg8000 and asyncpg, scalar and array JSON types;
  MotherDuck's psycopg too; any other driver 1.8's probes show decoding — verify 1.3, 1.4, 1.5 pass
  (BigQuery: decision 15)
- [x] 2.5 Make the integration tests of 1.8 pass where runnable locally (testcontainers suites; Snowflake / BigQuery
  with local credentials); the rest in CI
- [x] 2.6 Verify 1.7 and 1.10 pass

## 3. Docs and gates

- [x] 3.1 `docs/reference/python-client.md`: a JSON column's cells are `str` holding the database's JSON text (was a
  parsed `dict` / `list`); JSON `null` is the text `null` — verify the page builds in `zensical.toml` nav (already
  linked)
- [x] 3.2 `docs/interfaces/pg-facade.md`: a JSON value travels as the server's JSON text, JSON `null` as the text
  `null`
- [x] 3.3 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline),
  `poetry run la-arch-check` — all clean
