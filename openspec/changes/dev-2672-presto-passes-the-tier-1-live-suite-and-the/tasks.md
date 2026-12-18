## 1. Tests: the Presto-family live suite

Calibration (from the plan's probe; design.md › Probe outcomes):
- The Presto image keeps catalogs in `/opt/presto-server/etc/catalog/`; `SERVER STARTED` precedes the `memory`
  connector seeing a worker, so seeding retries `NO_NODES_AVAILABLE` (as the smoke suite's `_run_once_workers_join`).
- Shared seed helpers hard-code `TIMESTAMP(6)` for `trino` (`tests/_dev1737_fixtures.SERVER_TYPES`,
  `tests/_dev2120_fixtures.SERVER_LIB_TYPES`); Presto needs `TIMESTAMP`. `COMMENT ON` does not parse on Presto.
- PyHive rows are tuples, not lists (the time-spine sequence checks compare to lists); PyHive returns
  `system.runtime.queries.created` as text (the one-request check calls `.isoformat()` on it).
- `check_lists` stopped at its first problem (`collect-city`); re-check the rest once cells decode.
- The full gate on one Presto container killed the server ~17 minutes in: size its JVM.

- [ ] 1.1 Move the Trino suite's checks into `tests/integration/_presto_family_suite.py` behind an engine profile
      (container, datasource fields, seed types, differing expectations); make `test_integration_trino.py` a thin
      profile + container file; verify `pytest tests/integration/test_integration_trino.py -m integration` collects
      the same test names as before and passes on `trinodb/trino:483`
- [ ] 1.2 Add the Presto profile and container to `test_integration_presto.py` (`memory`, empty `dotted` memory
      catalog, `hive` file-metastore catalog, `postgresql` / `mysql` federation catalogs, worker-join wait, sized
      JVM), keeping its three smoke tests; verify it collects every family check
- [ ] 1.3 Give the shared live-suite fixtures (`_dev1737`, `_dev2120`, `_dev2018`, `_dev2137`, `_list_mixed_numbers`,
      `_dev2457`, `_consecutive_periods_calendar`, `_dev2015_server`, `_one_request`, `_dotted_schema`, `_cast_fixtures`,
      `_reserved_alias_probe`) a `presto` entry; verify every Presto seed statement runs on the container
- [ ] 1.4 Presto profile expectations: millisecond epoch (`queries/time-points` › epoch), comments seeded in `hive` by
      `CREATE TABLE … COMMENT` (`database/execution` › Presto ingestion imports comments, both scenarios), timeout
      error `EXCEEDED_TIME_LIMIT`, query-log readback; verify each differing expectation is named once in the profile
- [ ] 1.5 Add the live zone-conversion check to the family suite (`queries/time-zones` › Executed on Trino and
      Presto); verify it runs on both engines
- [ ] 1.6 Live checks for the remaining Presto scenarios: time of day at millisecond and its refusals
      (`queries/time-of-day`), sub-millisecond time points refused and millisecond ones kept (`queries/time-points`),
      `offset` pages (`queries/result-order`), typed result cells and lists (`database/execution`,
      `queries/list-functions`), timeout set / enforced / restored / probe timed, warm statements under half a second,
      catalog-qualified spelling for typed-field and URL-only datasources and the case-differing stored table
      (`models/table-names`), views listed as views (`database/client-contract`); verify each fails today

## 2. Tests: unit and gate

- [ ] 2.1 Unit tests for each Presto translation: `regexp_count` (plain, `'i'`, NULL, empty match refused),
      `concat_ws`, `log(b, x)`, `round(int, -d)`, the BIGINT minimum literal, `trunc(x, 38)`, `OFFSET` emulation (no
      `OFFSET` in any rendered Presto statement, single and multistage, with and without `limit`), time-of-day parts and
      `current_time()`, the sub-millisecond refusals, zone conversion and instant literals; verify each fails today
- [ ] 2.2 Unit tests for the PyHive cell readers (every type and case in `database/execution` › Presto result cells),
      for `build_engine`'s poll interval (typed fields and `connection_string`), for the session-property timeout set
      and restore, and for Presto's current catalog; verify each fails today
- [ ] 2.3 Add `presto` to the gate (`SERVER`, `TIER1`, `DISPLAY`, seed type map, schema statement, `server_provider()`
      dispatch, `required_servers()` validation, `presto_provider` on the `memory` catalog with the worker-join wait);
      give the compile test a Presto-shaped datasource (`catalog` / `schema_name`, no `database`); verify the
      declaration completeness check reports every declaration lacking a Presto cell
- [ ] 2.4 Declare every gate item's Presto cell (the microsecond `TIME` row `refused`, all else `pass`); add Presto to
      the library matrix (`tests/test_dev2120_library_matrix.py`) and every other `TIER1` consumer; verify
      `pytest tests/test_ossie_gate_compile.py tests/test_dev2446_required_constructs.py` runs Presto cells
- [ ] 2.5 Update the compliance-page check's expectations (ten Tier-1 databases, Presto's counts); verify
      `tests/test_dev2220_compliance_page.py` fails until the page is updated

## 3. Implementation: Presto translations (`slayer/sql/dialects/presto.py`)

- [ ] 3.1 Time of day at millisecond precision: parts, `current_time()` from `time with time zone`, time text; verify
      the 1.6 / 2.1 time-of-day tests pass
- [ ] 3.2 Sub-millisecond refusal of time-of-day and timestamp literals, string-literal casts and time points; SLayer's
      own instants at millisecond precision; verify the 1.6 / 2.1 time-point tests pass
- [ ] 3.3 `regexp_count` (back in `library_functions`), `concat_ws`, `log(b, x)`, `round(int, -d)`, the BIGINT
      minimum literal, `trunc(x, 38)`; verify the library matrix and gate Layer 1 rows pass on Presto
- [ ] 3.4 `OFFSET` emulation by `ROW_NUMBER()` over the statement's order; verify the result-order tests pass
- [ ] 3.5 Zone conversion and instant literals without `with_timezone`; verify the zone tests pass on Presto
- [ ] 3.6 Check Athena inherits each SQL translation and none of the PyHive pieces; verify Athena's emission tests

## 4. Implementation: Presto connections

- [ ] 4.1 PyHive cell readers (`slayer/sql/dialects/_presto_cells.py`) wired through `result_readers`; verify 2.2's
      reader tests and the live typed-cell and list tests pass, `test_array_agg_same_value` and
      `test_decimals_are_exact` included
- [ ] 4.2 Statement timeout through the pooled connection's own `session_props`, restored after the call; verify the
      live timeout tests pass, sync and async
- [ ] 4.3 `poll_interval` ≤ 0.05 s in `build_engine`; verify the warm-statement test
- [ ] 4.4 Lower-case name equality, views listed as views, the connection's catalog as the current catalog; verify the
      table-names, schema-drift and client-contract tests on Presto
- [ ] 4.5 Comment import: column comments from `information_schema.columns`, the table comment from
      `"<table>$properties"`, a missing table read as no comment; verify both comment scenarios

## 5. CI, docs, gates

- [ ] 5.1 `integration-presto.yml`: run the family suite nightly on main and by hand (never per PR),
      `SLAYER_REQUIRE_LIVE_ENV=1`, the timeout sized to the measured run; `ossie-compliance.yml` matrix + `presto`;
      `engine-setup` action's engine list and the `testcontainers.core` / `pyhive.presto` import check; verify with
      `workflow_dispatch` runs of both workflows on the branch
- [ ] 5.2 Docs: Presto in `docs/database-support.md`'s Tier-1 table (Docker example "—") and every Tier-2 claim about
      it removed; the portable-library table (`regexp_count` ✓); the time-of-day section (millisecond); a Presto
      limits section (sub-millisecond literals refused, millisecond epoch and time of day, table comments only from
      connectors with `$properties`, `OFFSET` emulated, a decimal result past 38 digits of precision fails with
      Presto's overflow error rather than losing fractional digits as on Trino); `docs/configuration/datasources.md`
      first-class table; the compliance page (Presto in each per-database Layer 1, 2 and 3 row, Layer 1 counts
      228 / 1 / 0, Layer 2 counts 62 / 0 / 0); verify the docs checks pass
- [ ] 5.3 Run the Presto suite and the gate on Presto live; verify both green, then run the local test scope, ruff,
      basedpyright and `la-arch-check`
