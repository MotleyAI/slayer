## Context

See proposal.md for motivation. The Tier-1 engine list is `SERVER` / `TIER1` / `TIER1_DIALECTS` in
`tests/_ossie_gate.py`; about a hundred test modules parametrise over it. The gate's server engines are
seeded by `tests/integration/_ossie_gate_servers.py` from the canonical tables of
`tests/_ossie_gate_fixtures.py`. `PrestoDialect` (DEV-2672) and MotherDuck (DEV-2671) are the latest
engines to join; their changes are the shape this one follows.

**Principles that apply.** sql P1 (SQL built as AST), sql P2 (dialect quirks only in `dialects/`), sql P9
(fail closed). No arc42 or model edit is needed. No capability is added, so no spec attaches to a new
element.

### Probe facts (21 Dec 2026, this tree, probe edits reverted)

- **The gate passes whole on Spark.** A probe provider on the Thrift server gave 798 passed, 4 skipped
  (the SQL Server 2025 rows) on `apache/spark:3.5.10` and on `apache/spark:4.3.0`, in under 4 minutes
  each. No refusal, no gap: Layer 1 is 229 / 0 / 0, the Layer 2 query cases 62 / 0 / 0.
- **What the probe provider needed:**
  - tables `USING parquet`; types `INT`, `DOUBLE`, `STRING`, `BOOLEAN`, `DATE`, `TIMESTAMP_NTZ`,
    `DECIMAL(18,4)`;
  - a naive timestamp literal written `TIMESTAMP_NTZ '…'`;
  - string literals with `\\` for a backslash and `\'` for a quote (`'a''b'` reads as `ab` on 3.5 and 4.0);
  - `CREATE DATABASE` per fixture schema;
  - the datasource's `schema_name` naming the gate's own database (a Spark datasource does not read
    `database`);
  - statements run on an impyla cursor without fetching (a DDL's result set cannot be fetched).
- **Parquet keeps the odd column names** (`Order Total`, `1st`, `Select`) and the mixed-case ones on both
  versions.
- **The unit matrices with `spark` in `SERVER`:** 363 failures and 61 errors in 19 files; all but one are
  test plumbing (decision 9).
- **The one real failure:**
  `tests/test_dev2189_statement_consumers.py::test_cache_tables_are_the_executed_statements_physical_tables[spark-list_unnest-join_multi_hop]`
  raises `ForcedFilterError: table '' is not covered by the policy`.
- **Select-list generators** work on both versions:
  - `LATERAL (SELECT explode(t.xs) AS value)`, correlated;
  - the same under `LEFT JOIN LATERAL … ON TRUE`, with `filter(t.xs, e -> e IS NOT NULL)` and with
    `COUNT`;
  - `LATERAL (SELECT value, p + 1 AS pos FROM (SELECT posexplode(t.xs) AS (p, value)))`;
  - `(SELECT explode(array(1, 2)) AS value)` as a first FROM item.

**Structural cause of the failure.** `SparkFamilyDialect.list_relation` builds the only list relation that
is a table function (`exp.Table(this=EXPLODE(…))`), and `physical_tables`
(`slayer/sql/physical_tables.py`), a dialect-agnostic fail-closed walk, reads it as a stored table with no
name. `SparkFamilyDialect.build_integer_sequence` already uses the select-list form.

## Goals / Non-Goals

**Goals:** see proposal.md, What Changes.

**Non-Goals:**

- Databricks as Tier 1 (DEV-2735). Its list SQL changes with Spark's, tested by emission only.
- A per-pull-request Spark workflow: Spark runs nightly on main and by hand.
- A Docker example for Spark.
- Spark 4.0 to 4.2 in CI.
- MotherDuck in the Tier-1 lists of specs other than `compatibility/ossie-compliance`: they stay as they are.

## Decisions

1. **The forced-filter failure is fixed by Spark emitting the generator in the SELECT list.** The list
   relation holds no table function, so `physical_tables` is unchanged. Alternative: the walk skips a
   list relation the dialect names, which adds a dialect-supplied exemption to a fail-closed walk. `(user)`
2. **The forced-filter failure is in scope.** Spark cannot join the matrix while it fails, and no tracker
   issue covers it (searched 21 Dec 2026). `(default)`
3. **One gate job per Spark version** in `ossie-compliance.yml`, as `integration-spark.yml` has.
   `SLAYER_SPARK_IMAGE` narrows a run to one image; unset, a local run of the gate on Spark runs both.
   Alternative: one job running both versions in turn. `(default)`
4. **One Spark container module** (`tests/integration/_spark_container.py`) holds the two images and the
   Thrift-server container; the live suite and the gate both read it. `(default)`
5. **No Docker example;** Spark's Tier-1 row reads "—", as Presto's and MariaDB's do. `(default)`
6. **Every Spark cell is `pass`.** The compliance page gains no refusal row. `(default)`, probed
7. **Other specs' Tier-1 lists stay without MotherDuck.** `(default)`
8. **`queries/list-children` names Spark and Presto** in its two native-list lists. Spark: the change
   rewrites that relation on Spark. Presto: it was missing, and it renders lists with Trino's code; no
   Presto-specific check of the clause was run for this change. `(user)`
9. **Existing tests aligned.** No check is removed or weakened. A file outside this list that pins the old
   shape is brought to the user before it is touched. `(user)`
   - A pinned count or engine list: `tests/test_ossie_gate_engines.py` (13 engines, 12 dialects),
     `tests/test_dev2220_compliance_page.py` ("thirteen", test names included),
     `tests/test_ossie_compliance_workflow.py` (one Spark job per version),
     `tests/test_set_operation_emulation.py` (Spark classified),
     `tests/test_dev2120_library_matrix.py` (the server-dialect count; Spark's list cases expect SQL).
   - Spark listed twice: `tests/test_dev2169_dialect_library_support.py` (`DS_TYPES`, `ALL_POSITIONS`),
     `tests/dialects/test_time_of_day_emission.py` (`HOLDERS`).
   - A Spark-shaped datasource: `tests/test_ossie_gate_compile.py`, `tests/test_dev2243_corpus.py`,
     `tests/test_dev2501_join_dialects.py`, `tests/test_law_one_thread_per_connection.py`,
     `tests/gql/test_member_types.py`, and the shared fixture modules they read their datasource from.
   - A missing Spark entry in an expectation table or golden: `tests/dialects/test_date_functions.py`,
     `tests/dialects/test_dev1737_date_add_parity.py`, `tests/test_dev1934_formula_agg.py` (each with its
     golden), `tests/dialects/test_dev2000_zone_emission.py`,
     `tests/dialects/test_dev2015_spine_emission.py`, `tests/test_dev1753_last_four_scalars.py`.
   - The old list SQL or the moved container: `tests/dialects/test_spark_family_emission.py`,
     `tests/integration/test_integration_spark.py`.

Codex findings on the plan:

- **C1** The fail-first test covers one list shape. Physical-table and cache assertions also cover the
  leading (first FROM item) and the positioned list relation, on Spark and on Databricks. `(codex)`
- **C2** `queries/list-children` omits Spark from its native-list lists: folded as decision 8. `(codex)`
- Rejected (codex): the Tier-1 lists of `queries/scalar-functions`, `queries/date-functions` and
  `queries/time-points` are missed. The plan already modifies all three.

## Risks / Trade-offs

- [The new list SQL was never run by DEV-2673's live suite] → the Spark live suite's list, `collect` and
  `ARRAY_AGG` tests are re-run on both versions before the PR; the nightly workflow runs them after.
- [Databricks inherits list SQL never run on Databricks] → emission tests pin it; select-list generators
  are Spark SQL's original form.
- [`SparkFamilyDialect` notes that Spark 3.5 fails a correlated `EXPLODE` inside a subquery (the `EXISTS`
  form)] → the lateral form was probed correlated on 3.5.10; list filters keep the `exists` lambda.
- [Two more Thrift servers lengthen the nightly gate] → one matrix job per version, about 4 minutes of
  gate each.
- [A hundred test modules gain Spark cells] → all in-process emission; the probe run showed which fail.
