## 1. Tests: the forced-filter fix

Calibration (design.md › Probe facts): the failing cell today is
`test_cache_tables_are_the_executed_statements_physical_tables[spark-list_unnest-join_multi_hop]`, reachable only once
`spark` is in `SERVER` (task 2.1). Until then, reach it with a Spark-typed engine directly.

- [x] 1.1 Fail-first: under a join ruleset, a query reading a list's elements on Spark and on Databricks is scoped,
      not refused, for the joined, the leading and the positioned list relation; `physical_tables` of each
      statement holds stored tables alone (`sql/forced-filters` › A list's elements are scoped on Spark; C1);
      verify each fails today with `ForcedFilterError`
- [x] 1.2 Emission tests of the new list SQL in `tests/dialects/test_spark_family_emission.py`: the generator in
      the SELECT list, `posexplode(…) AS (p, value)` wrapped when positioned, no `exp.Table` over a function, on
      Spark and Databricks; read the file first and list what it pins of `FROM EXPLODE(…)`; verify the new
      assertions fail today

## 2. Tests: Spark in the Tier-1 list and the gate

- [x] 2.1 Add `spark` to `SERVER` and `DISPLAY` in `tests/_ossie_gate.py`; gate-engine checks in
      `tests/test_ossie_gate_engines.py` (Spark a server engine, its own dialect, 13 engines, 12 dialects,
      `SLAYER_GATE_ENGINES=spark` accepted, a required Spark without Docker or impyla fails, an unrequired one
      skips); verify the declaration completeness check reports no Spark cell missing (every declaration that
      derives from `TIER1` covers it)
- [x] 2.2 Spark seed SQL in `tests/_ossie_gate_fixtures.py` (`TYPES`, literal escaping, the `TIMESTAMP_NTZ`
      literal, `CREATE DATABASE` per schema, `USING parquet`), with unit checks of the emitted statements and a
      check that every other engine's seed SQL is byte-identical to today's
- [x] 2.3 `tests/integration/_spark_container.py`: the two images, `SLAYER_SPARK_IMAGE`, the Thrift-server
      container; `tests/integration/test_integration_spark.py` imports them; verify the live suite collects the
      same test ids as before
- [x] 2.4 `spark_provider` in `tests/integration/_ossie_gate_servers.py` and its dispatch; the gate's `provider`
      fixture runs Spark once per selected image (`compatibility/ossie-compliance` › The gate runs on Spark);
      verify `pytest tests/integration/test_integration_ossie_gate.py --co` with `SLAYER_GATE_ENGINES=spark` lists
      both versions, and one with `SLAYER_SPARK_IMAGE` set
- [x] 2.5 Align the existing tests of design.md decision 9, file by file; run the unit tests that read `TIER1` /
      `TIER1_DIALECTS` and verify the only failures left are those tasks 1.x, 3.x and 4.x fix; a failing file
      outside decision 9's list goes to the user before it is touched
- [x] 2.6 Compliance-page and workflow-shape expectations (`tests/test_dev2220_compliance_page.py`: thirteen
      databases, a Spark column; `tests/test_ossie_compliance_workflow.py`: one Spark job per version, each
      failing rather than skipping); verify both fail until tasks 4.1 and 4.2

## 3. Implementation

- [x] 3.1 `SparkFamilyDialect.list_relation` (`slayer/sql/dialects/spark.py`): the generator in the SELECT list
      for the plain, positioned and leading forms, as `build_integer_sequence` already does; verify tasks 1.1 and
      1.2 pass and `tests/test_dev2189_statement_consumers.py` passes on Spark
- [x] 3.2 Run the Spark live suite's list, `collect`, `ARRAY_AGG` and list-filter tests on both images
      (`tests/integration/test_integration_spark.py -k "List or ArrayAgg or collect"`); verify green

## 4. CI, docs, gates

- [x] 4.1 `ossie-compliance.yml`: Spark in the server matrix, one job per image, `SLAYER_SPARK_IMAGE` set from
      the matrix; `engine-setup`: `spark` in the engine list and an import check of `testcontainers.core` and
      `impala.dbapi`; `.github/workflows/README.md`; verify task 2.6's workflow check passes
- [x] 4.2 `docs/interfaces/ossie-compliance.md`: Spark in the Tier-1 sentence ("all thirteen"), the three claim
      rows, both count tables (229 / 0 / 0 and 62 / 0 / 0) and "Spark on 3.5 and 4.3"; verify task 2.6's page
      check passes
- [x] 4.3 `docs/database-support.md`: a Spark row in the Tier-1 table (Docker example "—"); Spark leaves the
      Tier-2 section, whose sentences keep Databricks as Tier 2 generating Spark's SQL; the time-of-day sentence
      naming "every other Tier-2 database but Spark"; `docs/configuration/datasources.md`: Spark in the
      first-class table; `docs/concepts/time.md`; grep the docs for any other Tier-2 claim about Spark; verify the
      docs checks pass
- [x] 4.4 Run the gate on Spark live on both images (`SLAYER_GATE_ENGINES=spark`); verify 798 passed on each;
      then the local test scope, ruff, basedpyright and `la-arch-check`
