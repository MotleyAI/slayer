## Context

See proposal.md for motivation. `PrestoDialect` (`slayer/sql/dialects/presto.py`) already inherits the Presto-family
grammar from `PrestoFamilyDialect` (`trino.py`); `AthenaDialect` inherits `PrestoDialect`. Presto connects through
PyHive. The Trino live suite (`tests/integration/test_integration_trino.py`, ~1,580 lines) is the shape every
Presto-family check takes; Presto's own suite is a three-test smoke file.

### Probe outcomes (`prestodb/presto:0.300`, testcontainers, 14 Dec 2026)

- **Ossie gate** with a Presto provider on the `memory` catalog: 716 of 727 cells pass. Real failures:
  `HOUR(TIME '10:30:00')` (refused: no time-of-day parts), `TIME '10:30:00.123456'` (server: "Value cannot be cast
  to time"), `REGEXP_COUNT` (refused; `cardinality(regexp_extract_all(...))` works), `ROUND(1250, -2)` (returns 1250:
  Presto rounds no integer to negative digits; `round(DECIMAL '1250', -2)` is 1300), `TRY_CAST(2.5 AS INT)` (parser
  rejects the literal `-9223372036854775808`; `-9223372036854775807 - 1` works). Appendix A.7.joined failed only
  because the shared server died ~17 minutes into the run; it passes alone.
- **The Trino suite run against Presto** (container, URL and seed types swapped): date functions, windows, federation
  (Presto ships `postgresql` and `mysql` connectors), Mode-A escaping, the aggregate matrix and decimals pass. Gaps:
  `concat_ws` and two-argument `log` not registered; `OFFSET` refused ("Offset support is not enabled": a server
  setting, no session property); no statement timeout; PyHive returns `date` / `timestamp` / `time` cells as text and
  `array` / `map` / `row` cells as JSON text (`'[ "a", "b" ]'`); the dotted-schema listing reports a view as a table
  though `information_schema.tables` says `VIEW`; a case-differing spelling is not matched; `trunc(2.5, 38)` fails
  ("Cannot cast DECIMAL '2.5' to DECIMAL(38, 38)").
- **Engine facts**: no `TIMESTAMP(p)` / `TIME(p)`; a `TIMESTAMP` literal with microseconds silently truncates to
  milliseconds; `with_timezone`, `current_catalog` and `version()` are absent; `AT TIME ZONE` and `at_timezone` work;
  `query_max_run_time` is a session property; identifiers fold to lower case; the `memory` connector keeps no comment
  and Presto has no `COMMENT ON`; a `hive` catalog on `hive.metastore=file` keeps column comments
  (`information_schema.columns.comment`) and the table comment (`"<t>$properties".comment`); `CREATE TABLE … COMMENT`
  sets both.
- **PyHive**: `Connection` hands its `session_props` dict to each cursor it opens; the default `poll_interval` of 1 s
  makes `SELECT 1` take 1–2 s (0.07–0.14 s at 0.05 s).

### Re-probe after merging `origin/main` (18 Dec 2026)

- **Ossie gate** on Presto (sized JVM, the 0.3.0 corpus): 793 pass, 4 skipped, 5 fail — the same five Layer 1 rows as
  above. Every row main added passes: GREATEST/LEAST NULL propagation, true division and rounding, the exact-aggregates
  case and the new fixtures. Appendix A.7 holds with the sized JVM.
- **Family suite**: `test_decimals_are_exact` passes on Presto and Trino; `test_array_agg_same_value` passes on Trino
  and fails on Presto only on list cells as JSON text (decision 15).
- **Skipped local times** (19 Dec 2026): `CAST('2025-03-09 02:30:00.000 America/New_York' AS TIMESTAMP WITH TIME
  ZONE)` fails with `Value cannot be cast to timestamp with time zone` (`parse_datetime` too); the offset arithmetic of
  decision 7 gives the instant of one of the two offsets.
- **Decimal overflow**: a decimal result whose precision would pass 38 digits fails on Presto with `Decimal overflow`
  (`NUMERIC_VALUE_OUT_OF_RANGE`), where Trino cuts fractional digits; `queries/exact-decimals` already lets an overflow
  reach the caller, so only the docs state it.

## Goals / Non-Goals

**Goals:** one definition of every Presto-family live check; Presto passing it and the Ossie gate; each Presto-only
difference expressed once — in the dialect, or in the suite profile when it is an engine fact.

**Non-Goals:** a Docker example (`examples/presto/`); live Athena; ingesting a schema in another catalog (DEV-2554);
connection-level read-only on Presto (it has none; it stays "No", as Trino); `UNNEST … WITH ORDINALITY` (list
positions are not `OFFSET` and stay as they are).

## Decisions

1. **One Presto-family suite** (user). The Trino suite's checks move to `tests/integration/_presto_family_suite.py`,
   driven by an engine profile: container fixture, datasource fields, seed types, and the few expectations that
   differ (epoch digits, comment seeding catalog, timeout error, query-log readback). `test_integration_trino.py` and
   `test_integration_presto.py` stay thin and keep their file names, so the Trino workflow's paths, CLAUDE.md's
   `--ignore` list and the nightly Presto workflow are unchanged in shape. Presto's existing smoke tests (bounded
   strings, decimals, arrays; another catalog; cross-catalog types) stay in its file. Alternative rejected: a copied
   Presto suite — ~1,500 duplicated lines, a Sonar duplication failure, and two suites that drift.
2. **Comments** (user). Column comments from `information_schema.columns` (every connector); the table comment from
   `"<table>$properties"`, where Hive-family connectors keep it; the connector's "table not found" error reads as no
   comment, any other error fails. Alternative rejected: column comments only — loses every Hive table's description.
   The suite seeds its commented table in a `hive` catalog on a file metastore in the same container.
3. **No Docker example** (user); Presto's Tier-1 row reads "—".
4. **PyHive poll interval** (user): `build_engine` passes `poll_interval` ≤ 0.05 s. Without it every Presto query
   costs 1–2 s and the suite outgrows its workflow budget.
5. **Sub-millisecond values** (default, sql P9 fail closed): a time-of-day or timestamp literal, a string literal cast
   to either, or a time point, with a non-zero sub-millisecond digit is refused at plan time on Presto, because Presto
   rejects (`TIME`) or silently truncates (`TIMESTAMP`) it. SLayer's own instants (the query's "now") are written at
   millisecond precision there, so no SLayer-written value trips the refusal.
6. **`OFFSET`** (default): emulated with `ROW_NUMBER()` over the statement's order on Presto, because a stock server
   disables the clause and the issue turns refusals into translations. Every OFFSET SLayer renders goes through the
   emulation; a unit check asserts no Presto statement holds one.
7. **Zone conversion** (default; revised after the live run, user): an instant converts with `AT TIME ZONE`; a naive
   wall clock becomes its instant by offset arithmetic: read as UTC, less the source zone's offset found in two passes,
   because Presto refuses the text cast of a skipped time. Millisecond precision, Presto lacking `with_timezone`; the
   live check sits in the family suite, so it runs on Trino too.
8. **Athena** (default): inherits every SQL translation (each valid on its engine, which also holds milliseconds); the
   PyHive pieces (cell readers, poll interval, session-property timeout) stay Presto-only.
9. **Engine limits kept and documented** (default): millisecond precision; no table comment on a connector without
   `$properties`.
10. **Image** (default): `prestodb/presto:0.300`, the current release; the container's JVM is sized so the full suite
    and the gate run without the server dying.
11. **`regexp_count`** (codex): returns to `PrestoDialect.library_functions` with its translation; the library matrix
    and gate cover the plain, case-insensitive, NULL and empty-match forms (the existing empty-match refusal stays).
12. **Current catalog** (codex): Presto has no `current_catalog`; its current catalog is the one its datasource
    connects to (typed `catalog`, or the `connection_string` path, default `hive`), read from the connection, so the
    identifier rule and drift checks resolve catalog-qualified spellings. Tested for typed-field and URL-only
    datasources.
13. **Timeout mechanics** (codex): `query_max_run_time` goes in the `session_props` dict owned by that pooled PyHive
    connection — copied at connect, so configured properties survive — and is restored after the call. A pooled
    connection serves one statement at a time (`database/execution` › one thread at a time), so no other statement
    sees it. Tests mirror Trino's: async, sync, restore after a raise, the type probe timed.
14. **Pagination paths** (codex): see decision 6; list positions keep `WITH ORDINALITY`.
15. **Cell-reader contract** (codex): per type, as `database/execution` › Presto result cells states, with a unit case
    for each, NULLs, nesting and a malformed payload included.
16. **Gate wiring** (codex): `server_provider()` dispatch, `required_servers()` validation, the `engine-setup` action's
    engine list and an import check for `testcontainers.core` and `pyhive.presto`; `SLAYER_GATE_ENGINES=presto`
    fails rather than skips.
17. **Stale Tier-2 claims** (codex): every Tier-2 mention of Presto in `docs/database-support.md`,
    `docs/configuration/datasources.md` and the compliance page (nine-engine wording, count tables) is removed.
18. **rejected (codex)**: remove the `pull_request` branches of `integration-presto.yml`'s concurrency block — the
    nightly Oracle and Spark workflows share that block; `SLAYER_REQUIRE_LIVE_ENV=1` is already part of the plan.
19. **DST on Trino and Presto** (user): a skipped or repeated wall-clock time reads by the engine's own rule, as on BigQuery, Snowflake and SQL Server; Trino reads a repeated time as its earlier occurrence (probe, 14 Dec 2026), where DuckDB reads the later.
20. **Merge of `origin/main`** (user): the gate delta is rebuilt on main's two rewritten requirements (Presto in the
    Tier-1 list, "all ten" in the Layer 2 and Layer 3 claim scenarios, the exact-aggregates case in the Presto
    scenario); main's ARRAY_AGG and exact-decimal live checks move into the family suite, running on both engines.

## Risks / Trade-offs

- [The shared suite restructures a Tier-1 suite] → the Trino workflow runs it on the PR; every Trino test id keeps
  its check, only its module changes.
- [The Presto JVM dies under the full gate] → size the container's heap and query memory; the gate's A.7 failure is
  the canary.
- [`$properties` is a connector convention] → the missing-table case is matched on Presto's error class in one
  dialect hook; any other error fails loudly.
- [Refusing sub-millisecond literals on Presto breaks a query that ran truncated before] → it was silently wrong; the
  refusal names the literal and Presto, and the docs state the limit.
- [Sub-50 ms polling sends more requests per long statement] → each is a small `GET`; latency of every statement
  drops by about a second.
