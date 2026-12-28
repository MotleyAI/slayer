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
| E2 | 30.22 | integer division: MySQL/MariaDB `CAST(x / n AS SIGNED)` → `x DIV n`; Snowflake `CAST(x / n AS INT)` → `TRUNC(x / n)`; ClickHouse `Int32` → `Int64`; T-SQL `INTEGER` → `BIGINT` | 56 `test_date_functions` goldens (diff hour/minute/week/week_sunday), `test_dev2015_golden_sql[tsql-spine/quarter_hour]` |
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

E-rows are listed by what their tests observe; E5 and E8 may turn out to be readings (a test re-parsing emitted
SQL). Implementation classifies each by its cause, and decision 1 covers both kinds the same way.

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
6. **Readers accept every parsed shape in range** (R-rows) rather than pinning sqlglot's parser. (default)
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
    other dialect; MySQL and MariaDB share one sqlglot dialect. (codex)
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
    its own schedule; and naming the enforcement mechanism in principle 18, because arc42 principles carry no
    mechanisms and the wording is approved.

Principles that apply: system §3.4 (AST-built SQL) and §3.18 (new); sql §3.1 (AST end to end: pins return AST with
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
