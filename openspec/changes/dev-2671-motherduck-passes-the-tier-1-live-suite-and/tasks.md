Credentials for local live runs: token in `~/.config/motherduck/token` (never write it into the repo or a command
line), region `eu-central-1`, admin database `slayer_probe`. Export them as `SLAYER_MOTHERDUCK_TOKEN`,
`SLAYER_MOTHERDUCK_REGION`, `SLAYER_MOTHERDUCK_DATABASE` from a scratch script, not inline.

## 0. Precondition

- [ ] 0.1 Confirm DEV-2482 (DuckDB 2.0 support) is merged into `main` and `main` is merged into this branch. The lock
      stays on DuckDB 1.5.x by DEV-2482's decision (`poetry run python -c "import duckdb; print(duckdb.__version__)"`
      prints 1.5.x; `latest-deps` runs 2.x); MotherDuck runs 2.0.1. A check that differs between 1.5 and 2.0 →
      STOP and ask (design decision 3)

## 1. Gate engines and dialects

- [ ] 1.1 `tests/_ossie_gate.py`: engine→dialect map; `motherduck` in `SERVER` and `TIER1`, `DISPLAY` "MotherDuck";
      new `TIER1_DIALECTS` (nine distinct dialects); verify `required_servers()` accepts `motherduck`
- [ ] 1.2 Switch every importer of `TIER1` that compiles or emits per dialect to `TIER1_DIALECTS`
      (`grep -rn "from tests._ossie_gate import" tests`); keep engine-keyed users (declarations, compliance page,
      appendix, required manifest) on `TIER1`; verify those test files pass unchanged in count of dialect cases
- [ ] 1.3 Datasource-type Tier-1 lists gain `motherduck` (`TIER1_TYPES` in `tests/test_law_one_thread_per_connection.py`,
      and any other list of datasource types found by grep); verify the law test runs a `motherduck` case
- [ ] 1.4 The gate's per-engine seed tables (`TYPES`, `literal()`, `schema_statements()`, `table_statements()`,
      `Table.stored()` in `tests/_ossie_gate_fixtures.py`) read through the engine's dialect; verify seeding statements
      for `motherduck` equal DuckDB's for every `gate_tables()` fixture (incl. `exact`, `odd_names`)
- [ ] 1.5 Declarations that list engines explicitly gain `motherduck` beside `duckdb` — incl. `refused(...)`,
      `refused_by_default(...)`, per-check `gap(..., default=, compile=)` and `EXACT_AGGREGATE_STATES`;
      `declaration_problems` is empty and no MotherDuck wide-table, query-case or exact-aggregates cell is gap or
      refused (verify `tests/test_ossie_gate.py`, `tests/test_dev2446_required_constructs.py`,
      `tests/test_ossie_l2_appendix.py`)
- [ ] 1.6 `docs/interfaces/ossie-compliance.md`: MotherDuck in the Layer 1, 2 and 3 claim rows and in both count
      tables, "all ten nightly"; verify `tests/test_dev2220_compliance_page.py`

## 2. Shared seeds gain DuckDB

- [ ] 2.0 Audit: list every shared check module (`tests/_*.py`, `tests/integration/_*.py`) that any Tier-1 server
      suite (`test_integration_{postgres,mysql,clickhouse,sqlserver,trino,snowflake,bigquery}.py`) imports; each joins
      2.1/3.3 unless it tests a construct only that server has, and each such exclusion is named in design.md's
      decision 20 (known so far beyond the lists below: `_cast_fixtures`, `_dev2046_fixtures`, `_dev2677_fixtures`)
- [ ] 2.1 Every shared server seed/type map used by the server suites gains a `duckdb` entry (`SERVER_TYPES` in
      `_dev1737`, `SERVER_LIB_TYPES` and `_SERVER_LIST_TYPES` in `_dev2120`, `_DDL_TYPES`/`_SERVER_PARAMS` in
      `_dev2101`, `_dev2137`, `_list_mixed_numbers`, `_dev2018`, `_dev2457`, `_dev2530`, `_dev2000`,
      `integration/_dev2015_server`, `integration/_dev2458_matrix`, `integration/_consecutive_periods_calendar`,
      `_reserved_alias_probe`, `_dotted_schema`, `_SERVER_COLUMNS` in `_exact_decimal_fixtures`, and
      `_dev1737.server_table_statements`, which `_array_agg_fixtures.orders_statements` seeds through); verify each
      module's statements for `duckdb` execute on an in-process DuckDB file

## 3. One DuckDB-family check module

- [ ] 3.1 New shared module (e.g. `tests/_duckdb_family.py`) with a provider abstraction: a file provider (in-process
      DuckDB) and a MotherDuck provider (decision 1: per-run `slayer_ci_<utc-stamp>_<rand>` database, raw psycopg
      autocommit admin connection, 6-hour sweep, teardown `engine_factory.reset_cache()` → close admin → drop owned
      database); verify a provider round-trip test seeds and reads a table on both
- [ ] 3.2 Move `test_integration_duckdb.py`'s checks and `test_schema_drift_duckdb.py`'s checks into the module,
      assertions unchanged; verify the DuckDB run passes with the same test count as before
- [ ] 3.3 Add the shared server checks to the module: casts, date functions (`_dev1737`), buckets/mixed (`_dev2018`),
      spines (`_dev2015`), consecutive periods, `_dev2101` forms, aggregate matrix (`_dev2458`), library + native JSON
      (`_dev2120`), lists and mixed numeric lists, `ARRAY_AGG` (`_array_agg_fixtures.check_array_agg`), exact
      decimals (`_exact_decimal_fixtures.check_decimal_scenarios`), time of day, windows and frames (`_dev2457`, `_dev2530`), instant
      typing (`_dev2000`), dotted schema, reserved aliases, JSON cells, ingestion (types, relationships, comments,
      re-ingest), drift; verify all pass on in-process DuckDB (unmarked, unit suite)
- [ ] 3.4 MotherDuck-only checks in the module's MotherDuck suite: read-only refusal of writes, client-side timeout
      (fails in about 1 s naming the datasource, connection usable after), wrong token, certificate by IP, one request
      per statement as `START TRANSACTION READ ONLY` + statement + `COMMIT` captured on the client wire (seeder closed
      first); verify on the live endpoint
- [ ] 3.5 Rewrite `tests/integration/test_integration_motherduck.py` to run the module on the MotherDuck provider
      (marked `integration`; skips without `SLAYER_MOTHERDUCK_*`, fails with `SLAYER_MOTHERDUCK_REQUIRED=1`); the
      hand-made `slayer_probe.shop` is no longer read
- [ ] 3.6 Tests for each spec scenario of `database/execution` "A MotherDuck datasource behaves as a DuckDB datasource"
      (library value, list filter, time of day µs, window frame rows, nested list as list, exact decimal quotient,
      `ARRAY_AGG` NULL elements, ingestion, drift)

## 4. Make MotherDuck pass

- [ ] 4.1 Run the live MotherDuck suite; for each failure: a translation or decoding in `MotherDuckDialect`
      (`DuckdbDialect` when not MotherDuck-specific), each with a unit test that fails without it (e.g. via
      `tests/_motherduck_fake.py`); STRUCT, MAP and nested-list text decoded by known column type, else fail closed.
      Watch the exact decimal quotient (`HUGEINT` scaling, `ERROR()`) and decimal result typing over the wire
- [ ] 4.2 A construct the endpoint cannot run: typed plan-time refusal naming function and database, a unit test, a
      per-function line in `docs/database-support.md`; any failure that looks outside this change → STOP and ask the
      user (searching Linear first) before any xfail or narrowing. A Layer 1 row may be refused this way; a wide-table,
      query-case or exact-aggregates cell may not (design decision 11) → STOP and ask
- [ ] 4.3 `tests/integration/_ossie_gate_servers.py`: `motherduck_provider` (decision 10) wired into `server_provider`,
      seeding every `gate_tables()` fixture; run `SLAYER_GATE_ENGINES=motherduck poetry run pytest
      tests/integration/test_integration_ossie_gate.py -m integration` (incl. odd names and exact aggregates); fix
      divergences per 4.1/4.2; verify green

## 5. CI

- [ ] 5.1 `integration-motherduck.yml`: nightly + by hand; drop commented PR/push triggers, their comment, and the
      `expensive-job-gate` job; a missing secret fails the run; `-E postgres` plus whatever the module needs; timeout =
      measured runtime + margin
- [ ] 5.2 `ossie-compliance.yml` (nightly + by hand; no weekly run, no `corpus` input): `motherduck` in the server
      matrix with `SLAYER_MOTHERDUCK_TOKEN` secret and `SLAYER_MOTHERDUCK_REGION`/`SLAYER_MOTHERDUCK_DATABASE` vars,
      failing when the token is unset; `.github/actions/engine-setup/action.yml` gains `motherduck` in its `engine`
      contract (Poetry env with the `postgres` extra, fails without the token), pinned in `tests/test_ci_workflows.py`
- [ ] 5.3 `.github/workflows/README.md` rows (`integration-motherduck.yml`: drop "also on the branch of a PR that
      touches the MotherDuck route" and the `expensive-job-gate.yml`/skip gating; `ossie-compliance.yml`) and
      `tests/test_ci_workflows.py` pins updated (`test_motherduck_is_gated_as_a_billed_workflow`,
      `test_motherduck_skips_without_its_token…`, the `("integration-motherduck.yml", "motherduck-gate")` entry;
      incl. fail-without-secret) — an existing-test alignment: ask the user's approval first; verify
      `tests/test_ci_workflows.py`
- [ ] 5.4 After push: `gh workflow run integration-motherduck.yml --ref <branch>` and `gh workflow run
      ossie-compliance.yml --ref <branch>`, both green before merge

## 6. Docs

- [ ] 6.1 `docs/database-support.md`: MotherDuck row in the Tier-1 table (live test = the suite; example "— (managed
      service)"); remove the Tier-2 MotherDuck paragraph, its list entry and "and MotherDuck" in the smoke-test line;
      one MotherDuck caveats section (behaves as DuckDB; client-side timeout; read-only transactions; per-function
      refusals); verify `tests/test_doc_examples.py` and any docs-table test. Gotcha: `tests/_docs_readers.py` fails a
      test whose module reads `docs/` unless it is listed in `DOCS_READERS` (`scripts/expensive_ci_gate.py`); list any
      new docs-reading test module there
- [ ] 6.2 `docs/configuration/datasources.md` and `docs/configuration/sql-clients.md`: tier wording; grep `docs/` for
      "Tier 2" near MotherDuck

## 7. Gates

- [ ] 7.1 Local test scope per `/la:pr` (`la-affected-tests --base main` plus the live MotherDuck suite and gate), lint
      (`poetry run ruff check slayer/ tests/`), `poetry run basedpyright` ratchet, `poetry run la-arch-check`,
      `openspec validate dev-2671-motherduck-passes-the-tier-1-live-suite-and --strict`
