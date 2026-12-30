## Context

This change builds on DEV-2804 (PR #855), which raises sqlglot to `>=30.20,<30.21` and fixes what 30.20 itself
moves. Its branch merges `origin/main` once DEV-2804 lands, before any test is written. The figures below were
measured at DEV-2804's head (`18c157f74`; `594bdb298` for the 30.20–30.41 sweep, differing only by a main merge),
in a venv per release layered over the project venv.

**What moves inside the range.** The full unit suite on 30.20 is clean. On 30.41 it fails 82 tests, plus 5 that are
artifacts of the probe venv: the two release-gate tests and three tests backed by basedpyright. Running the failing
set on every release from 30.20 to 30.41 shows each change landing in one release and staying; each failing output
is byte-identical from its first release on.

| # | From | Change | Tests that pin it today |
|---|------|--------|-------------------------|
| E1 | 30.21 | ClickHouse `VAR_POP` → `varPop` | `test_dev1934_dialect_hooks[var_pop-clickhouse]` |
| E2 | 30.22 | integer division: MySQL/MariaDB `CAST(x / n AS SIGNED)` → `x DIV n`; Snowflake `CAST(x / n AS INT)` → `TRUNC(x / n)`; Oracle `CAST(x / n AS INT)` → `CAST(TRUNC(x / n) AS INT)` (the 30.20 cast rounds); Redshift `DIV(x, n)` → `CAST(TRUNC(CAST(x AS DOUBLE PRECISION) / n) AS BIGINT)`; ClickHouse `Int32` → `Int64`; T-SQL `INTEGER` → `BIGINT` | 56 `test_date_functions` goldens (diff hour/minute/week/week_sunday), `test_dev2015_golden_sql[tsql-spine/quarter_hour]`; none for Oracle and Redshift |
| E3 | 30.22 | BigQuery `VAR_SAMP` → `VARIANCE` | `test_dev1934_dialect_hooks[var_samp-bigquery]`, `test_dev1915_golden_sql[bigquery-var_samp]` |
| E4 | 30.22 | Trino typed timestamp literal `CAST(… AS TIMESTAMP)` → `TIMESTAMP(0)` | `test_quoted_aggregation_placeholders[trino-TIMESTAMP]` |
| E5 | 30.25 | Oracle JSON type probe path `'$.a.type()'` | `test_oracle_library::test_a_fractional_json_number_reads_into_an_integer` |
| E6 | 30.29 | BigQuery identifier escape: doubled backtick → backslash | `test_ingestion::test_bigquery_dataset_is_quoted_and_escaped` |
| E7 | 30.32 | BigQuery `t, UNNEST(…)` → `t CROSS JOIN UNNEST(…)` | `test_dev2696_result_keys::test_a_read_qualified_by_an_unnest_alias_is_encoded` |
| E8 | 30.32 | Oracle `TRUNC` masks (`'MINUTE'` → `'MI'`), ISO weekday | `test_oracle_temporal` second truncation, `test_oracle_library` ISO weekday ×2 |
| E9 | 30.35 | BigQuery drops `NULLS LAST` from a window `ORDER BY` with a `ROWS` frame | `test_dev2530_window_frames[rows-frame]` |
| E10 | 30.38 | ClickHouse `percentile_approx` `quantile(p)` → `quantileExact(p)` | `test_dev2458_emission[clickhouse]` |
| R1 | 30.22 | a list comprehension's variable parses as `Identifier`, not `Column`, so `root_scope` qualifies it as a field (DuckDB binder error) | `test_dev2171_bound_variables` ×2, `test_dev2243_documents` ×2, `test_list_membership_queries` ×2 |
| R2 | 30.22 | `$` names in Oracle / Snowflake star expansion | `test_dollar_names` ×4 |
| R3 | 30.30 | Postgres `TABLE t` parses as `SELECT * FROM t` (30.20 misparses it as a column `TABLE` aliased `t`) | `test_write_statement_refused[postgres-TABLE t]` |
| R4 | 30.34 | parameter binding of unanalysable Mode A text resolves a reference | `test_dev1901_param_binding::test_default[wbad_var]` |
| R5 | 30.36 | `SET x = +5` wraps the literal in `exp.Pos` | `facade/test_translator[postgres-SET x = +5-x-5]` |
| E11 | 30.21 | control characters in string literals (LIKE placeholder bytes, the regex `\s` class): BigQuery, ClickHouse, Snowflake raw byte → `\x01`; Redshift, Spark → octal `\001`; MySQL/MariaDB `\f\v` → raw bytes (30.20's `\f`, `\v` read as letters on MySQL and Spark) | none |
| E12 | 30.25 | SQLite `CAST(x AS TIMESTAMP)` → `DATETIME(x)` (the cast has NUMERIC affinity: `'2024-01-02'` reads as `2024`) | none |
| E13 | 30.25 | DuckDB lambda `e -> x` → `LAMBDA e : x` | none |
| E14 | 30.26 | DuckDB, Postgres: a date addition inside a comparison gains parentheses (LookML durations) | none |
| E15 | 30.26 | DuckDB quotes the aliases `generated` and `columns` (BI catalog SQL) | none |
| E16 | 30.26 | Postgres `DATETIME_ADD(…)` / `TIMESTAMP_ADD(…)` → `x + INTERVAL '1 HOUR'` in reference-closure text, never sent to a database | none |
| E17 | 30.26 | DuckDB Ossie export: `MAX(DATE_TRUNC('HOUR', …))` gains `CAST(… AS TIMESTAMP)` | none |
| E18 | 30.22 | BigQuery `SUM(x) FILTER (WHERE p)` → `SUM(IF(p, x, NULL))` in the Ossie render and the expression digest | none |
| E19 | 30.32 | LookML import, BigQuery → DuckDB `TIMESTAMP_DIFF(a, b, DAY)`: `DATE_DIFF('DAY', b, a)` → `DATE_SUB('HOUR', b, a) // 24` | none |
| E20 | 30.33 | SQLite date addition with a time unit in the Ossie render: `DATE(x, '1 HOUR')` → `DATETIME(x, '1 HOUR')` (`DATE` drops the time) | none |
| E21 | 30.33 | Postgres `ARRAY_LENGTH(a, 1)` → `CARDINALITY(a)` in reference-closure text, never sent to a database | none |
| E22 | 30.38 | Postgres `STRUCT(1 AS a)` → `ROW(1)` in the expression digest and export | none |
| E23 | 30.41 | a bare `exp.Bracket` is no longer re-based on 1-based dialects: Postgres `regexp_extract` reads group g − 1 (`[g+1]` → `[g]`) | none |
| R6 | 30.41 | Postgres parses `x[1]` with its written index (was 0), so the catalog's `current_schemas(true)[1]` rewrite stops matching and emits `(LIST_VALUE('public'))[1]` | none |
| R7 | 30.39 | ClickHouse types an integer literal `UTINYINT` (was `INT`); both read as `Integer` | none |

E-rows are listed by what their tests observe; E5 and E8 may turn out to be readings (a test re-parsing emitted
SQL). Implementation classifies each by its cause, and decision 1 covers both kinds the same way.

E11–E23, R6 and R7 were found by the emission diff probe (decision 18); no unit test pins them. The probe's other
differences are its own artifacts: Hypothesis examples drawn without `CI` (byte-identical with `CI=1`), and first
renders cached on whichever test an xdist worker runs first.

**Below the floor.** No `sqlglotc` wheels exist before 30.11, and `sqlglot[c]` cannot be installed before 30.7.
30.11–30.13 mistranslate list functions and `ARRAY_AGG` (wrong results); 30.14 changes percentile and median
emission; 30.15 renders Oracle `REGEXP_LIKE` as a value; 30.16–30.18 lack `Scope.set_operation_scopes` (a test helper
only); and 30.11–30.19's `sqlglotc` cannot parse any `GLOBAL` join after an `ON` join (`TypeError`), which the SQL
client's read check hits on every DEV-2804 ClickHouse keyed restriction.

## Goals / Non-Goals

**Goals:**
- One SLayer version emits one SQL text per query and reads every text one way, on every release in range.
- Each construct sqlglot renders differently inside the range is verified live on its Tier-1 database.

**Non-Goals:**
- A floor below 30.20 (decision 2).
- A permanent nightly matrix over every release (decision 4).
- MariaDB live verification: MariaDB is not Tier-1 and follows the MySQL dialect.
- The snowflake-sqlalchemy 2.x bound, which stays with DEV-2468.

## Decisions

1. **One output per SLayer version.** Each construct whose rendering differs inside the range is pinned in
   `slayer/sql/dialects/`, so goldens stay single and exact and pass on both ends of the range. Weighed: accepting
   sqlglot's per-release spelling with version-keyed goldens, which lets a user's sqlglot upgrade change SQL and
   cost (null placement, `quantile` vs `quantileExact`). (user)
2. **Floor 30.20.** Weighed: 30.16 and 30.14 (measured above). Below 30.20, ClickHouse keyed restrictions would have
   to nest every join after the first `GLOBAL` one in a subquery; under decision 1 that SQL ships to every user, to
   gain at most six releases. (user)
3. **Lock the newest release, plus a floor leg.** `poetry.lock` pins the newest `sqlglot` / `sqlglotc`;
   `latest-deps.yml` gains a leg that installs `sqlglot[c]` at the `pyproject.toml` floor (read like the pyparsing
   leg's floor) and runs the full unit suite. Weighed: locking the floor with no new job, which tests on every PR a
   release no fresh install resolves. (user)
4. **Intermediate releases: one by-hand run.** `latest-deps.yml` gains a `workflow_dispatch` input `sqlglot` (a
   release, or `all`), run once with `all` on this change's head before merge; afterwards CI tests the floor and the
   newest. Weighed: a permanent nightly matrix over every release, about 20 times the latest-deps cost and growing.
   (user)
5. **arc42 principle** — `architecture/system.arc42.md` §3, after item 17 (user, approved wording):
   `18. **One behaviour per SLayer version**: on every sqlglot release the dependency range allows, SLayer renders the same SQL and reads every text the same. [review]`
6. **Readers accept every parsed shape in range** (R-rows) rather than pinning sqlglot's parser. One exception: where a
   parser in range marks a node with a flag its generators read (Snowflake's type-preserving `DATE_TRUNC`, a
   boundary-counting `TIMESTAMPDIFF`, DuckDB's written `LAMBDA e :`), a parser pin sets that flag on every release, so
   an emission pin sees one tree. Likewise, where a release in range misreads the dialect (30.20 reads Postgres `@x`,
   the absolute-value operator, as a bind parameter), a parse pin rewrites the node to what the dialect means. A
   tokenizer pin likewise sets an escape the newest tokenizer reads where an older one does not (BigQuery's `` \` ``
   inside a quoted name), so the text SLayer writes is text it reads on every release. (user)
7. **`TABLE t` is refused on every release**: 30.20 cannot classify it, and the client fails closed (sql §3.9).
   The refusal names the leading keyword, like the other refused leads. (default)
8. **Pinned-form rule.** The newest release's spelling when a live run on the dialect's Tier-1 database shows it
   correct, meaning it returns the specified result and agrees with the existing specs; else the 30.20 spelling when
   the run shows that correct; else stop and ask. Expected outcomes, to be confirmed or overturned only by the run:
   E1, E2, E3, E7 newest; E9 the 30.20 form (`NULLS LAST` kept); E10 the 30.20 form, since
   `aggregations/distinct-and-percentiles` requires "the database's own approximate percentile"; E4, E5, E6, E8 decided
   by the run. A pin that restates the newest spelling is a no-op on new releases and goes when the floor passes its
   release. (default)
9. **One `AGG` shape.** sqlglot parses `AGG(…)` as `exp.Agg` from 30.19, so `slayer/core/ossie_validity.py` reads
   `exp.Agg` only; the `exp.Anonymous` branches, the `anonymous` shape in `tests/_dev2394_fixtures.py` and the
   both-shapes parametrisations go, and so does the spec scenario "Both sqlglot shapes of AGG are checked" (decision
   20).
   `slayer/storage/declared_aggregations.py`'s `exp.Anonymous` reads are about unknown functions in general and
   stay. (default)
10. **Spec home.** A new capability `compatibility/sqlglot-releases`, under the existing cross-cutting
    `compatibility` group in `architecture/index.yaml`. (default)
11. **Measurement baseline.** DEV-2804's head, since this branch's own commit carries DEV-2804's tests without its
    fix. (default)
12. **The nightly `sqlglot-latest` job is dropped**, with its gate, record job, `changes` output and paths, README
    rows and `ci.yml`'s pointer. The lock pins the newest release, and the nightly latest-deps run covers a release
    newer than the lock. The one loss, a PR on the `AGG` readers' paths testing the lock rather than a just-released
    sqlglot, surfaces the next night. Its `tests/test_ci_workflows.py` tests and
    `test_ossie_schema_drift::test_ci_runs_the_agg_shape_tests_on_the_newest_sqlglot` go with it. (user)
13. **The nightly run is the guarantee for future releases.** The spec states it as a scenario of "CI proves the
    range". Weighed: a bounded range raised by hand, which the issue rules out. (codex)
14. **The `all` dispatch has a discovery job.** It reads PyPI and emits a JSON matrix for `fromJSON(…)`, keeping only
    final, non-yanked releases from the floor that publish both `sqlglot` and `sqlglotc` wheels for the job's Python.
    A summary job then fails if any release failed. About 22 releases × 4 shards × 2 Pythons stays below the 256-job
    limit. (codex)
15. **Both Pythons.** The floor leg uses the existing leg's Python matrix (3.11 and 3.14), and so does the `all`
    dispatch: `sqlglotc` is compiled per Python, so a wheel fault can be Python-specific. Cost: four more nightly
    shards, and the one-time run doubles. (codex)
16. **Pins prefer the dialect hook.** A pin rewrites the AST SLayer builds, in the dialect's hook, wherever it can.
    Only where it cannot does it become a sqlglot generator `TRANSFORMS` entry, through one installer. That
    installer is idempotent, drops `_DISPATCH_CACHE` the way `install_select_needs_from` does, and fails at import
    when those internals are missing. Each such entry gets a test that the construct renders unchanged on every
    other dialect; MySQL and MariaDB share one sqlglot dialect. A parser pin (decision 6) goes through one installer
    of the same kind, wrapping the dialect parser's function builder, or, for a node no builder makes (DuckDB's
    lambda), the dialect's `parse`. It is idempotent, fails at import when what it wraps is missing, and gets a test
    that it sets the flag on its own dialect only. (codex)
17. **Live runs are recorded.** Each touched live suite runs for this change and is recorded in the PR: through
    testcontainers for MySQL, ClickHouse, SQL Server, Trino and Oracle, and with credentials for BigQuery (ADC) and
    Snowflake. A skipped run does not count. The goldens remain the deterministic check in CI. (codex)
18. **Emission diff probe.** A one-time probe script, not production code, captures every statement the unit suite
    renders, keyed by test id, on 30.20 and on the newest release, and diffs the two. Each difference that is not
    already an E- or R-row becomes one and follows decision 8. (codex)
19. **`AGG` audit.** Every reader of an `exp.Anonymous` `AGG` call across the repo (`is_agg_call` and its callers,
    test helpers) either drops the generic shape or is shown to concern unknown functions in general. The vendored
    validator is untouched. (codex)
20. **The scenario is dropped by renaming its requirement.** OpenSpec cannot drop a published scenario from a MODIFIED
    block, so the delta removes "The native validity check agrees with upstream's validator" and adds the same text,
    minus the two-shape scenario, as "SLayer's validity check agrees with upstream's validator". No open change
    references the old name; the three test docstrings that cite it are updated. Weighed: keeping the scenario and the
    unreachable `exp.Anonymous` branch, which reverses decision 9. (user)
21. Rejected (codex): MariaDB live coverage, because MariaDB is not Tier-1 and follows the MySQL dialect. Also
    rejected: the claim that removing `sqlglot-latest` loses the scheduled newest check, because `latest-deps.yml` has
    its own schedule; and naming the enforcement mechanism in principle 19, because arc42 principles carry no
    mechanisms and the wording is approved.

Principles that apply: system §3.4 (AST-built SQL) and §3.19 (new); sql §3.1 (AST end to end: pins return AST with
typed operands), §3.2 (every pin lives in `dialects/`), §3.9 (fail closed: R3), §3.14 (emitted types are logical
types: E2 casts stay 64-bit, per `sql/statement-assembly` "A cast to INT is 64-bit").

## Risks / Trade-offs

- [A later sqlglot release changes output or a parse shape] → the nightly latest-deps run fails on the newest release,
  and the fix follows decision 8.
- [A generator `TRANSFORMS` pin leans on sqlglot internals that a release may move] → decision 16: one installer that
  fails at import, and the nightly run on the newest release.
- [A mid-range regression introduced by later SLayer code] → caught only by a by-hand `all` run (decision 4).
- [The emission diff only sees statements the unit suite renders] → the goldens and dialect emission tests are the
  corpus; constructs no test renders stay unverified, as today.
