## 1. Tests (written first; they fail until sections 2–4 are done)

Spec: `sql/statement-assembly` › A restriction across a to-many relationship runs on every database, plus the
modified requirements in `database/client-contract`, `queries/cross-model-aggregates`, `sql/forced-filters`,
`queries/semantics`. Tests that execute on SQLite / DuckDB are unit tests, not `integration`. The form is forced in
unit tests by setting the dialect fact on a dialect copy (design › The dialect fact). No test asserts wording.

- [x] 1.1 `tests/_to_many_restrictions.py` (new, shared): the `customers`/`orders` and `accounts`/`entries` tables,
  datasets `buying_customers` (`orders.amount > 0`) and `idle_customers` (`orders.id is null`), and the scenarios
  "A dataset filter across a to-many hop", "A dataset filter that holds on a row with no related row", "A filter
  that holds on a null-extended related row", "NULL keys, equal keys and repeated rows", each with its exact
  expected rows. Verify: imported by 1.2 and 1.9 and nothing else defines these rows.
- [x] 1.2 `tests/test_to_many_restriction_forms.py` (new): the four shared scenarios on SQLite and DuckDB under
  every form the engine runs (SQLite: all four values; DuckDB: all but join `ON`). Verify: the keyed-join cases fail
  today (no such form); the others pass.
- [x] 1.3 Same file, "Every form returns the same rows": one case per kind the scenario lists — reuse the existing
  fixtures of `tests/test_mariadb_semi_join_spine.py` (its `Shape`s), `tests/test_dev2537_semi_join_attachments.py`,
  `tests/test_dev2137_list_children.py`, `tests/test_dev1841_association_exec.py`, `tests/_dev2210_fixtures.py` —
  and one per body a semi-join restricts (the seven `_semi_join_exists_conditions` sites in
  `slayer/sql/generator.py`: find a query reaching each and name it in the test id). Verify: keyed-join cases fail
  today.
  Calibration: no query in the suite reaches the gated one-row base (generator.py, the `host_gated` placeholder) with a semi-join; it has no parity case.
- [x] 1.4 `tests/dialects/test_to_many_restriction_emission.py` (new): for Trino, Presto, Spark, Snowflake,
  Redshift and BigQuery, the null-extended filter and an attached-value filter hold no outer reference outside a subquery's
  `WHERE`, and `orders.status = 'ok'` is still a correlated `EXISTS`; a dialect declaring nothing gets the
  `WHERE`-only statement; Oracle's statement holds no outer reference inside a derived table. Verify: fails today
  on each (the spine).
- [x] 1.5 Same file: no ClickHouse statement — the dataset filters, the query filters, `orders.status = 'ok'`, a
  query under a join-based session policy, a pushdown inside an expanded query-backed stage — holds a correlated
  subquery or the `allow_experimental_correlated_subqueries` setting. Verify: fails today.
- [x] 1.6 Same file, "Statements that ran before are unchanged": capture today's statements for Postgres, MySQL,
  SQL Server, SQLite and DuckDB for each shape (spine, flat, attached value, list hop, multi-hop, two
  first-level hops, dataset-filter association) into a golden under `tests/fixtures/` generated from this branch's
  base commit, and assert equality. Verify: passes today and must still pass after section 2.
- [x] 1.7 ClickHouse without the gate: a server profile reporting correlated subqueries disabled, an unreadable
  profile, a 24.8 version and `readonly = 1` each leave the query running, in `dry_run`, EXPLAIN and execution
  paths, with no profile read made for it (`tests/_ch_fake_http.py` records the requests). Verify: fails today
  (refused).
- [x] 1.8 Align the existing tests that pin what changes — an approval request to the user per file, naming what
  changes in it; never a choice. Known: `tests/test_dev1840_clickhouse_gate.py` (the gate: removed or rewritten to
  1.7), `tests/test_clickhouse_server_profile.py`, `tests/dialects/test_server_profile_hooks.py`,
  `tests/test_law_ast_dialect_hooks.py` (the three removed hooks), `tests/test_mariadb_semi_join_spine.py` (keyed on
  `spine_carries_outer_keys`), `tests/test_dev2537_semi_join_attachments.py`, `tests/test_dev2137_list_children.py`,
  `tests/test_dev2367_list_elements_across_joins.py`, `tests/test_dev2189_statement_consumers.py` and
  `tests/_dev2189_fixtures.py` (the list-refusal scenario), `tests/test_session_policy.py`,
  `tests/test_session_policy_engine.py`, `tests/test_offline_engine.py`, `tests/test_engine_client_factory.py`,
  `tests/dialects/test_dev2210_filtered_dataset_emission.py` and `tests/test_dev1914_association_dialects.py`
  (`EXISTS` asserted on every Tier-1 dialect). Verify: `la-affected-tests --base main` scope lists no test pinning a
  removed flag, hook or refusal.
- [x] 1.9 Live: the four shared scenarios of 1.1 in every Tier-1 server suite — `test_integration_postgres.py`,
  `test_integration_mysql.py`, `test_integration_mariadb.py`, `test_integration_sqlserver.py`,
  `test_integration_oracle.py` (18, 21, 23), `test_integration_clickhouse.py`, `_presto_family_suite.py` (Trino and
  Presto), `test_integration_spark.py` (3.5.10 and 4.3.0), `test_integration_bigquery.py`,
  `test_integration_snowflake.py`, `test_integration_redshift.py`, `test_integration_motherduck.py`. Verify locally
  on the testcontainers engines: they fail today on Trino, Presto, ClickHouse, Spark 3.5.10, MariaDB (dataset
  filter) and Oracle (wrong rows), and pass on Postgres, MySQL, SQL Server.
- [x] 1.10 Live ClickHouse (`test_integration_clickhouse.py`): the dataset filter and the null-extended filter on
  24.8 and for a `readonly = 1` user; on `Distributed` tables under `distributed_product_mode = 'deny'` (the
  existing sharded fixtures); a list unnest beside a restriction on 25.4; a pushdown inside an expanded
  query-backed stage. Verify: fail today. If the `GLOBAL` join does not run under `deny`, STOP and ask the user.
- [x] 1.11 If DEV-2723 has merged into this branch's base: drop all four entries (`presto`, `trino`, `clickhouse`,
  `spark-3.5.10`) of `_NO_CORRELATED_MEMBER_ROWS` in `tests/integration/test_integration_composites.py`. Verify:
  `git grep _NO_CORRELATED_MEMBER_ROWS` is empty, or the file is absent and this task is checked as not applicable.

## 2. The dialect fact and the one builder

- [x] 2.1 `slayer/sql/dialects/base.py`: one field naming where a correlated subquery may read the outer row
  (nowhere / `WHERE` only — the default / join `ON` / derived table) replaces `spine_carries_outer_keys`,
  `joined_membership` and `correlated_subqueries_gated`. Set it: ClickHouse nowhere; MariaDB and Oracle join `ON`;
  Postgres, MySQL, SQL Server, SQLite, DuckDB, MotherDuck derived table; Trino, Presto, Spark, Snowflake, Redshift,
  BigQuery left at the default. Verify: 1.4's "declares nothing" case and `git grep` for the three old names is
  empty in `slayer/`.
- [x] 2.2 `slayer/sql/generator.py`: one semi-join builder taking the hops and a predicate renderer bound to a
  row-source alias (design decision 14); `_association_exists` and `_build_semi_join_exists` both call it and keep
  only what differs (how the predicate renders, the key-read context). Verify: 1.6 passes unchanged.
- [x] 2.3 Same builder: the keyed join (design › Shape of the keyed join; decisions 9, 15, 16) — second read of the
  row source, hops as plain joins, every attached value joined inside, `DISTINCT` over every source column read,
  join-back through `build_grain_joinback_condition`. Applied as a restriction of the body's root rows, so the
  seven condition sites receive nothing for a group lowered this way; the gated one-row base keeps its `LIMIT 1`
  over the restricted rows. Verify: 1.2 and 1.3 pass.
- [x] 2.4 Form selection from the fact: nowhere → keyed join always; `WHERE` only → flat when no first-level hop is
  null-extended and no attached value's join reads the outer row, else keyed join; join `ON` → flat, else the
  constant spine with correlated `ON`; derived table → flat, else today's spine. Verify: 1.4, 1.5 pass.
- [x] 2.5 Delete what nothing reads any more: `_as_membership`, and the outer-key rebinding only if no form still
  uses it (the derived-table form does: keep it there). Verify: `poetry run ruff check slayer/ tests/` and the
  scope-closure validator stay green on the affected tests.

## 3. ClickHouse without the gate

- [x] 3.1 Remove `_require_correlated_subqueries` and its call (`slayer/engine/query_engine.py`),
  `correlated_setting_probe`, `correlated_subquery_refusal`, `attach_correlated_setting` and their ClickHouse
  implementations with `_exists_beside_array_join` and the version constants they alone read
  (`slayer/sql/dialects/base.py`, `clickhouse.py`), and the probe entry in `slayer/database/server_profiles.py`.
  Verify: 1.7 passes.
- [x] 3.2 Remove the association-metadata chain as one unit (design decision 13): `_stamp_association`,
  `association_datasets`, `PlannedStatement.associated`, the `associated` arguments in `generator.py` and
  `query_engine.py`. Verify: `git grep -n "associated" slayer/sql/generator.py slayer/engine/query_engine.py` shows
  no statement-level association left; `poetry run basedpyright` reports no new error.
- [x] 3.3 `ServerProfile.correlated_subqueries` stays a field, accepted and ignored; mark it deprecated the way the
  repo marks a deprecated field (see `tests/test_law_removal_tripwire.py`). Verify: a `ServerProfile` built with it
  validates and 1.7's custom-client case passes.
- [x] 3.4 `slayer/sql/session_policy.py`: the non-correlated `IN` is chosen by the fact being "nowhere"; the keyed
  join on `Distributed` tables is `GLOBAL` wherever `global_in_subqueries` makes `IN` global today. Verify: 1.5's
  session-policy case and 1.10 pass; the existing `sql/forced-filters` tests stay green.
- [x] 3.5 `pyproject.toml`: sqlglot `>=30.20,<30.21` (design decision 22), `poetry lock`; then fix what 30.20 moves:
  `tests/_unrelated_datasets_fixtures.py` stops reading the removed `Scope.union_scopes`; ClickHouse keeps
  `lagInFrame` / `leadInFrame` (`tests/test_conditioned_join_sql.py`); `slayer/sql/root_scope.py` refuses a fragment
  that parses to a set operation with SLayer's own error, not sqlglot's `OptimizeError`
  (`tests/test_sql_generator.py::TestMeasureFilterInjection::test_union_select_rejected`). Verify: the ClickHouse
  `attached-value` emission case parses, and those tests pass.

## 4. Docs

- [x] 4.1 `docs/database-support.md` › ClickHouse: drop "A filter across a to-many relationship needs server 25.4"
  and "…needs 25.8"; keep the list-filter line only if a list filter still needs a version, checked against 1.10.
  Verify: no remaining sentence states a requirement 1.10 shows is gone.
- [x] 4.2 `docs/configuration/sql-clients.md`: `ServerProfile`'s correlated-subquery field is accepted and unused.
  Verify: the page builds and stays in the `zensical.toml` nav.

## 5. Gates

- [x] 5.1 The local test scope (`la-affected-tests --base main` plus the goldens and fixtures above) is green.
- [x] 5.2 Live, locally (testcontainers): sections 1.9 and 1.10 green on Postgres, MySQL, MariaDB, SQL Server,
  Oracle, ClickHouse, Trino, Presto and Spark; BigQuery, Snowflake, Redshift and MotherDuck in CI.
- [x] 5.3 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new error vs the baseline),
  `poetry run la-arch-check`, `openspec validate dev-2804-presto-trino-and-clickhouse-a-dataset-filter --strict`.
