## Context

See proposal.md for motivation. Current state:

- `MotherDuckDialect` subclasses `DuckdbDialect`: DuckDB's SQL over MotherDuck's Postgres endpoint through psycopg,
  read-only transactions, client-side statement timeout. `tests/integration/test_integration_motherduck.py` is a smoke
  suite over a hand-made database (`slayer_probe`, schema `shop`).
- The server Tier-1 suites (Trino, ClickHouse, MySQL, SQL Server, Snowflake, BigQuery) call shared check modules
  (`tests/_cast_fixtures.py`, `_dev1737`, `_dev2000`, `_dev2018`, `_dev2101`, `_dev2120`, `_dev2137`, `_dev2457`,
  `_dev2530`, `_list_mixed_numbers`, `_dotted_schema`, `_reserved_alias_probe`, `_exact_decimal_fixtures`,
  `_array_agg_fixtures`, `integration/_dev2015_server`, `integration/_dev2458_matrix`,
  `integration/_consecutive_periods_calendar`, `integration/_one_request`, `integration/_json_cells`), each seeding
  through a per-backend type/DDL map, none of which has a `duckdb` server entry.
- `tests/_ossie_gate.TIER1` is both the gate's engine list and, for about 20 emission tests, a list of sqlglot dialect
  names.
- The gate seeds every fixture `gate_tables()` returns (Layer 1, every fixture a case script connects to, Appendix A,
  exact aggregates, mixed case, odd names) and declares cells per check (strict, default, compile).
- The compliance page claims Layers 2 and 3 in full on every Tier-1 database, and the spec forbids any wide-table or
  query-case gap at the pinned release.
- The lock pins DuckDB 1.5.2 (DEV-2482's decision 2); `latest-deps` runs the unit suite on 2.x. MotherDuck's endpoint
  runs DuckDB 2.0.1.
- The DuckDB dialect's exact decimal quotient scales to `HUGEINT` and raises through `ERROR()`; neither is probed on
  the endpoint.

### Probe results (live, 2026-12-14, `eu-central-1`)

| Probe | Result |
|---|---|
| `SELECT version()` | `PostgreSQL 18.2 on MotherDuck running DuckDB v2.0.1`; session `TimeZone` UTC |
| Raw psycopg, autocommit | `CREATE/DROP SCHEMA`, `CREATE/DROP DATABASE`, `CREATE TABLE` with `INTEGER[]`, `INSERT`, `COMMENT ON TABLE` all work |
| Values through `SlayerSQLClient` | ints, `DECIMAL`, `HUGEINT`/`UBIGINT` (as `Decimal`), bool, date, `TIME` (µs), `TIMESTAMP`, `TIMESTAMPTZ` (UTC-aware), `INTERVAL` (`timedelta`), `UUID`, `BLOB`, `NaN`, flat / empty / NULL lists: native |
| | `STRUCT`, `MAP`, `INTEGER[][]`: arrive as text (`"{'a': 1, 'b': x}"`, `'{k=1}'`, `'[[1, 2], [3]]'`) |

## Goals / Non-Goals

**Goals:**

- Principles that apply: system P4 (AST-built SQL), P9 (one writer of result values: decoding fixes live in the
  dialect's result-column hooks, the shared codec stays the only encoder); sql P2 (quirks only in `dialects/`, no
  dialect-name branches), P9 (fail closed: a refusal is typed and at plan time), P14 (emitted types are logical
  types); database P1, P3, P5, P7 for production code. The suite's raw seeding connection is test code; P5's
  read-only-transaction allowance covers MotherDuck's one-request check.
- No architecture change: no new capability, no node, no arrow.

**Non-Goals:**

- Re-targeting the unit tests that execute on in-process DuckDB at MotherDuck (DEV-2482 runs them on DuckDB 2).
- DuckDB-version differences (DEV-2482's).
- An `examples/motherduck/` example.
- Replacing the hand-written dialect lists in emission tests with a shared list.

## Decisions

1. **A fresh MotherDuck database per run.** A raw psycopg autocommit connection (`verify-full`, the host's CA file)
   opens in `$SLAYER_MOTHERDUCK_DATABASE`, runs `CREATE DATABASE slayer_ci_<utc-stamp>_<rand>`, seeds through it, and
   at teardown runs `engine_factory.reset_cache()`, closes itself and drops exactly that database. A session-start
   sweep drops `slayer_ci_*` databases whose stamp is over 6 hours old.
   The dotted-schema check, whose `--all-schemas` ingestion reads a whole database, seeds a second database of the
   run, `slayer_ci_<utc-stamp>_<rand>_dotted`, created and dropped with it. Options: per-run database; per-run schema in
   the configured database (schema listings, whole-database ingestion and drift would see other runs). `(user)`
   Teardown order and exact-owned drop `(codex)`. Removing the age sweep: rejected (codex) — a crashed run would leak
   databases forever against an unknown plan limit; 6 hours is far above every job timeout.
2. **No `examples/motherduck/`; the Tier-1 table's example cell reads "— (managed service)".** Options: none; an
   example with a CI `verify.py`. `(user)`
3. **This change starts after DEV-2482 has merged into `main`.** DuckDB-version differences are DEV-2482's; this
   change fixes only MotherDuck-versus-DuckDB-2 differences. `(user)` DEV-2482 merged with the lock on 1.5.x, so the
   in-process provider runs 1.5.x on pull requests and 2.x in `latest-deps`; a check that tells 1.5 and 2.0 apart is a
   suspected unrelated gap, put to the user. `(default)`
4. **One provider-parametrized DuckDB-family check module.** The shared server checks and
   `test_integration_duckdb.py`'s own checks run through one module on two providers: in-process DuckDB (a local file,
   unmarked, so every pull request runs it) and MotherDuck (the per-run database). The DuckDB suite's assertions do
   not change, only where they live; `test_schema_drift_duckdb.py`'s checks join it. Options: run the shared checks on
   MotherDuck only (a seed bug would surface only nightly). `(user)`
5. **Unit tests executing on in-process DuckDB are not re-targeted at MotherDuck.** `(default)`
6. **Seeding uses raw psycopg over the same endpoint**, not the native `md:` client: no new dependency, the server SLayer
   reads. `(default)`
7. **Every shared seed map gains a `duckdb` entry; MotherDuck seeds from DuckDB's** (its server is DuckDB). `(codex)`
8. **MotherDuck-specific fixes live in `MotherDuckDialect`**, wire decoding in its result-column hooks; a fix that is
   not MotherDuck-specific lives in `DuckdbDialect`. `(default)`
9. **The gate's engines map to their SQL dialect.** `tests/_ossie_gate.py` gains an engine→dialect map: `TIER1` is the
   twelve engines, a new `TIER1_DIALECTS` the eleven distinct dialects. Importers that compile or emit per dialect switch to
   `TIER1_DIALECTS`; datasource-type lists (e.g. `TIER1_TYPES` in `test_law_one_thread_per_connection.py`) gain
   `motherduck`; hand-written dialect lists in emission tests stay, MotherDuck's SQL being DuckDB's. The gate's
   per-engine seed tables (`TYPES`, `literal()`, `schema_statements()`) are read through the engine's dialect.
   `(codex)` Replacing every duplicated list: rejected (codex) — outside this change's scope.
10. **`motherduck_provider`** in `tests/integration/_ossie_gate_servers.py`: the per-run database of decision 1, every
    fixture the gate seeds (`gate_tables()`, no list of its own) inside it, datasource fields `type`, `region`, `password`, `database`,
    `schema_name`, readback through `engine_factory`, the teardown of decision 1. `unavailable` fails the run when
    `SLAYER_GATE_ENGINES` names `motherduck` and the token is unset. `(codex)`
11. **Declarations are expectations the live run checks.** Each MotherDuck cell starts at DuckDB's state; a
    declaration that lists engines explicitly gains `motherduck` explicitly; a divergence found live is fixed, or put
    to the user. `(codex)` Every MotherDuck wide-table, query-case and exact-aggregates cell is pass, as the spec
    requires at the pinned release: one that cannot pass is put to the user, never declared gap or refused.
    `(default)`
12. **One request per statement on MotherDuck** is `BEGIN READ ONLY`, the statement and `ROLLBACK`, captured on
    the client connection's wire; the seeding connection is closed before capture. `(codex)`
13. **`integration-motherduck.yml`** runs nightly on `main` and by hand; its commented PR/push triggers, their
    "restore when Tier 1" comment and its `expensive-job-gate` job are removed; a missing secret fails the run rather
    than skipping it; the job timeout is the measured runtime plus margin. A by-hand run of it and of
    `ossie-compliance.yml` on this branch is green before merge. `(default)` Fail on a missing secret `(codex)`
14. **`ossie-compliance.yml`'s server matrix gains `motherduck`** (nightly and by hand; main retired the weekly
    upstream run), with the `SLAYER_MOTHERDUCK_*` secret and variables. `(default)`
15. **Docs: MotherDuck in the Tier-1 table; one MotherDuck caveats section** ("behaves as DuckDB", then the endpoint
    differences and any per-function refusal); the function tables gain no MotherDuck column; the Tier-2 MotherDuck
    paragraph and list entry go. `(default)`
16. **Specs: one narrow "behaves as DuckDB" requirement** in `database/execution`, with its exceptions stated, plus
    MODIFIED gate requirements. Codex proposed MODIFIED edits to every requirement that lists databases: rejected
    (codex) — the rule adds MotherDuck wherever DuckDB is named without contradicting those lists, and states its
    exceptions. `(default)`
17. **`SLAYER_MOTHERDUCK_DATABASE` keeps its meaning** (the database the admin connection opens in); `slayer_probe` is
    left as is. `(default)`
18. **The gate's MODIFIED requirements are main's current text plus MotherDuck.** After main reworded "The gate runs
    every claimed suite…" and "The compliance page states what the gate proves", and renamed the schedule requirement
    to "…on pull requests and on a nightly schedule", the delta keeps all of main's wording and scenarios and only adds
    MotherDuck ("all twelve"), the shared-dialect rule and the MotherDuck scenarios. `(default)`
19. **Main's new Tier-1 checks join the module:** exact decimals (`_exact_decimal_fixtures`) and `ARRAY_AGG`
    (`_array_agg_fixtures`) on both providers, and the gate's odd-names and exact-aggregates suites on MotherDuck; the
    "behaves as DuckDB" requirement gains a scenario for each of the first two. `(default)`
20. **The module runs the union of the server suites' shared checks.** Every shared check module any Tier-1 server
    suite imports (`_cast_fixtures` and `_dev2046_fixtures` included) joins it, Postgres's suite counted; a check of a
    construct only one server has is excluded: `_dev2399_fixtures` (BigQuery's `GRAPH_EXPAND` measure relations).
    `(codex)`
21. **"Behaves as DuckDB" covers planning, results, typing and ingestion, not connections.** Connection and
    file-database requirements stay those of `motherduck`; the SQL may differ by a MotherDuck translation that returns
    DuckDB's result, a refusal only where none exists. `(codex)`
22. Replacing `expensive-job-gate` with another billing guard: rejected (codex) — the gate only throttles pull-request
    runs, and the workflow has none; Presto and Spark run nightly with no gate.
23. **`engine-setup` gains `motherduck`** in its engine contract for the gate's matrix job. `(codex)`

## Risks / Trade-offs

- [The local token expires 2027-01-07; the CI secret may be the same token] → the nightly runs fail from then; a
  non-expiring service-account token with create-database rights avoids it (the user's action, outside this PR).
- [The plan's database-count limit is unknown] → one database per run, the sweep keeps the count near zero.
- [Every statement crosses the network to the region] → the suite runs serially; the job timeout is calibrated.
- [The exact decimal quotient's `HUGEINT` scaling or `ERROR()` may not run on the endpoint] → a MotherDuck-only
  translation in `MotherDuckDialect`, keeping the result exact.
- [A STRUCT, MAP or nested-list decode depends on the endpoint's text form] → decoded only where the column's type is
  known to be that DuckDB type; anything else fails closed.
