## Context

See proposal.md (Why). Today `AGG(source.m)` is recognised by `core/ossie_validity.py` (`source_measure`, `reads_source_measure`, `SOURCE_MEASURE_REASON`). It is refused in three places:
- at load, with a load warning (`storage/semantic_models.py:_metric`);
- at save (`engine/field_dependency.py:check_evaluated_metrics`);
- at query time (`engine/binding.py:_check_evaluable`).

A non-`AGG` `source.col` binds to a hidden reader field, `__slayer_source_<col>` (`engine/definitions.py:_metric_readers`, `binding.py:_source_column_key`). `_bind_evaluated` refuses field keys. Live column types are reflected only for `sql_table` sources (`query_engine.py:_live_column_types`). Saves run no live checks, except the `CLIENT_SOURCE` hook (`storage/base.py`), which the engine's storage view sets.

### Probe evidence (2026-12-12 … 2026-12-16)

The full per-engine tables go on the new docs page. In brief:
- **BigQuery `GRAPH_EXPAND`** (project `motley-test`): every Ossie measure-relation condition holds. `AGG(m)` stays once per measure KEY under inner, left, full, cross and self joins (EU 80 against a naive 160; inner grand total 220 against 300). The measure survives CTEs, `SELECT *` in a derived table (D1, D3), projections and filtered subqueries.
  - Refused natively: a measure outside `AGG`, `AGG(DISTINCT)`, `AGG() OVER`, `ROLLUP`/`CUBE`/`GROUPING SETS`, a measure through an aggregation or `UNION ALL`, and a top-level `SELECT *` returning a measure.
  - The catalog is `CALL BQ.SHOW_GRAPH_EXPAND_SCHEMA` (`is_measure`).
  - Caveats: KEY uniqueness is not enforced; measures need on-demand or Enterprise edition; graph changes don't invalidate the query cache.
- **Snowflake semantic views** (10.44.101): any join in the semantic block is refused (010275), as are windows and `ROLLUP`. A view over several tables fails condition 1 (ENT/GOV/SMB with one metric, ENT/SMB with another) and fans out (`region × customer_count` sums to 7 against 4).
- **DuckDB `yardstick`** (DuckDB 1.5.2): an inner-join grand total gives 360 where 220 is correct; grouping by a joined column raises a binder error; `SUM(measure)` silently returns NULL.
- **Spark metric views** (4.2.1, 4.3.0): every join fails with an INTERNAL_ERROR or a resolution error; the measure can't pass through a subquery; `MEASURE(m) FILTER (…)` silently ignores the filter.
- **Oracle analytic views** (26ai Free 23.26.4): `FACT ROWS` + `AV_AGGREGATE` refuses every join (ORA-18388); the hierarchical form duplicates under joins without any error (300 against 220).
- **Databricks metric views**: from the docs only ("cannot be directly joined with other tables at query time"); Tier 2.

## Goals / Non-Goals

**Goals:** the specs in `specs/`.

**Non-Goals:**
- Snowflake semantic views, Databricks and Spark metric views, Oracle analytic views, DuckDB `yardstick`: none is a measure relation (probe evidence above). They keep the refusal, with a reason that names the engine.
- Any other source form over `GRAPH_EXPAND` (projections, predicates, joins, CTEs inside the source), and `flatten_results => FALSE`. Rule 9 lets a consumer reject a source it does not support; dataset fields and `filters` express the same things.
- Ingesting property graphs into datasets automatically.
- Policing BigQuery's unenforced KEY uniqueness (documented on the engine-compliance page).

## Decisions

### Applicable principles

- **System:** P4 (SQL as AST), P10 (one typing), P11 (fail at save time), P13 (one SQL front end).
- **Core:** P4 (one key kind per meaning), P5 (typed errors).
- **Engine:** P3 (resolution pure; storage consulted once), P10 (dependencies are closures).
- **SQL:** P2 (dialect quirks only in `dialects/`), P9 (fail closed), P10 (one composition primitive), P13 (one relation door), P14 (emitted types are logical types).
- **Database:** P1 (one database door).
- **live_schema:** P2 (one treatment per model source).

**No arc42 or `.c4` change.** A source-measure producer is still a producer rooted where its rows live (sql P10). It differs only in its body, so no principle is strained. Every import arrow needed exists.

**Spec attachment.** The new capability `compatibility/measure-relation-sources` falls under the cross-cutting `compatibility` group in `architecture/index.yaml`, whose `touches` already lists every node involved.

### Approach

1. **Support detection is a dialect capability** (sql P2). `SqlDialect` gains a measure-relation hook, implemented only by `BigqueryDialect`. It recognises the canonical source on the parsed AST and returns either the catalog-request parameters (graph, `start_node`, flatten) or the deviation's reason. The AST check:
   - exactly one `SELECT`, with a star projection only;
   - `FROM` a single `GRAPH_EXPAND` call, unaliased;
   - arguments: a string-literal graph, an optional named `start_node` string, and an optional `flatten_results => TRUE`;
   - no `WHERE`, `GROUP BY`, CTE, set operator or other argument.

   The base dialect returns "this engine exposes no measure relation SLayer can evaluate", naming the engine. The static refusals (load warning, save refusal) read this hook; it needs no client.
2. **Discovery.** The catalog read is a `CALL BQ.SHOW_GRAPH_EXPAND_SCHEMA(...)`, built as `exp.Command` with literal-escaped arguments (the precedent is T-SQL `sp_describe_first_result_set` and Oracle `ALTER SESSION`; sqlglot has no AST for `CALL`). It runs through `SqlClient` (database P1).
   - The result is a typed column list (name, logical type, is_measure).
   - It is resolved into the source bundle at the top of execution (engine P3), for `sql` sources, separately from `sql_table` live-type reflection.
   - Cache key: (datasource identity, graph, `start_node`, flatten), with the live-type cache's lifetime.
   - A failed read at query time is a typed error (fail closed).
3. **Binding.** `AGG(source.x)` binds to a new key kind, a source-measure aggregate (core P4), only when `x` is a measure in the bundle's catalog. Otherwise it is the rule-9 typed error. A non-`AGG` `source.x` keeps the hidden reader `FieldSqlKey`.
4. **Rule-9 reader check.** It walks every reader of source columns through the dependency closure (engine P10):
   - field expressions, derived fields included;
   - dataset `filters`;
   - relationship join keys;
   - primary and unique keys;
   - the default time dimension;
   - metric text outside `AGG`.

   It runs at save when `CLIENT_SOURCE` yields a client, skipping when the catalog read fails, and again at query time.
5. **Rendering.** The new kind renders through the dialect as `AGG(<relation alias>.<column>)`, wrapped in the logical-type `CAST` (sql P14), with the type from the catalog (system P10). Relation wrappers pass measure columns through unchanged: the `filters` subquery, the `sql` embed, the row-number wrapper. The untrusted to-one `SELECT DISTINCT` projection never projects a measure column.
6. **Producers across joins.** When a source-measure aggregate crosses a join (a fan-out dimension, or a to-one dataset's metric read from the many side), the producer stays rooted at the measure dataset. Its body is single-level, `SELECT <grain>, AGG(m) FROM <measure relation> <joins> GROUP BY <grain>`, never the association producer's per-entity pick and re-aggregation. The engine guarantees no duplication (condition 4). A metric mixing `AGG(source.m)` with ordinary aggregates routes each aggregate by its own kind.
7. **Fail closed** (sql P9): wherever SLayer would emit, over a measure, a construct BigQuery refuses (`AGG … OVER`, `ROLLUP`/`CUBE`/`GROUPING SETS`, `AGG(DISTINCT)`, a measure through an aggregation or a set operator), it raises a typed error instead.
8. **Query cache.** Statements reading a `GRAPH_EXPAND` source execute with `job_config=QueryJobConfig(use_query_cache=False)`, through sqlalchemy-bigquery's `job_config` execution option (≥ 1.13; the pin moves from `>=1.11`). The dialect decides and the client applies it.
9. **Source parsing.** `parse_source` refuses a string that is neither a name nor a query, such as a bare function call, with a typed error suggesting `SELECT * FROM <source>`.
10. **SLayer SQL.** No lowering change. `catalog_dataset` reads the metric's type from the catalog-backed derivation.

### Decisions log

1. **Engines: BigQuery `GRAPH_EXPAND` only.**
   - Weighed: B, which would also accept Snowflake semantic views over one table, with joins and windows only after aggregation.
   - Taken: A. Rule 7 says "If the `source` is not a measure relation, a dataset-scoped metric MUST NOT call `AGG`", and Snowflake fails condition 4. Snowflake's behaviour also contradicts its own docs (the 010234 refusal doesn't fire). *(user)*
2. **A separate docs page on engine compliance**, recording the probe findings for every engine. This is an extension of the issue's scope. *(user)*
3. **Discovery from the catalog, with the source form restricted** to `SELECT * FROM GRAPH_EXPAND(...)`.
   - Weighed: B, the engine as oracle, with a dry run per metric or field and classification of BigQuery's error text.
   - Taken: A. It gives exact, typed and complete measure information from one catalog read. Rule 9 lets a consumer reject a source it does not support. *(user)*
4. **The bare function-call source misparse is in scope**, refused on every engine. Searched Linear ("table-valued function source", "parse_source"): only DEV-2663 (structured table sources) is close, and it doesn't cover string sources that parse as function calls. *(user)*
5. **`SHOW_GRAPH_EXPAND_SCHEMA` rather than `INFORMATION_SCHEMA.PROPERTY_GRAPHS`.** The latter would mean reimplementing `GRAPH_EXPAND`'s flattened naming and its expansion rules (`start_node` reachability, ignored edges). *(default)*
6. **`CALL` as `exp.Command`,** following the existing dialect precedent; sqlglot has no `CALL` AST. *(default)*
7. **The live rule-9 check runs at save when the engine's client is available, skipping when the catalog read fails; it is repeated at query time** (system P11). *(default)*
8. **Across joins, `AGG` is emitted directly over the joined rows,** from a producer rooted at the measure dataset (condition 4; rule 9; sql P10). *(default)*
9. **The capability goes under `compatibility/`,** in the cross-cutting group already mapped. *(default)*
10. **Rejected Codex finding: "`SELECT * FROM GRAPH_EXPAND` cannot be the source relation".** The "Returning MEASURE" error fires only at the top level, and SLayer embeds a `sql` source as a derived table; probes D1 and D3 return correct values. A live test pins the embedded form. *rejected (codex)*
11. **Discovery covers `sql` sources, separately from `sql_table` live types.** Query-backed datasets and stages are unsupported sources, since stages read evaluated values. *(codex)*
12. **An explicit single-level producer body for source measures across joins,** tested on both triggers: a fan-out dimension, and a to-one metric read from the many side. *(codex)*
13. **Measure identity stays distinct.** The new key kind is used only for catalog measures; ordinary `source.col` keeps its reader field. Tests assert both. *(codex)*
14. **The rule-9 reader check walks every reader through the dependency closure,** with one test per reader kind. *(codex)*
15. **Catalog cache key** (datasource, graph, `start_node`, flatten), with the live-type cache's lifetime. A failed read fails the query and skips the save-time check. *(codex)*
16. **Live tests add the typed refusals** (`AGG` of a non-measure, a field reading a measure). Other refusals are unit-tested with a stub catalog. *(codex)* Live tests for views, CTAS, correlated subqueries and `UNION` over sources were **rejected**, because SLayer never emits them. *rejected (codex)*
17. **The canonical form is validated on the AST, with a typed reason per deviation.** *(codex)*
18. **Query-cache retrieval is disabled for `GRAPH_EXPAND` statements.** BigQuery's docs: "Changes to the underlying graph don't invalidate cached results for queries that call the `GRAPH_EXPAND` function. To ensure correct output, disable the retrieval of cached results." sqlalchemy-bigquery ≥ 1.13 supports a per-statement `job_config` (installed: 1.17). *(default)*
19. **The corpus scenario "The source-measure document loads and round-trips" needs no change.** The harvested document's sources are tables, so it raises the typed error on BigQuery too. *(default)*

## Risks / Trade-offs

- **BigQuery's measure surface is new** (GA 2026-11-11) and may change. → The live tests in CI's `bigquery-example` job pin it, and the engine-compliance page records the version observed.
- **`SHOW_GRAPH_EXPAND_SCHEMA` is a multi-statement script** (`DECLARE` + `CALL` + `SELECT`) and may not return rows through SQLAlchemy as a single `SELECT` does. → pr-tests probes it live first. If it doesn't, the dialect runs it through the client's script path, still behind `SqlClient`.
- **An extra catalog round trip** per (datasource, graph) per cache lifetime. → It is cached exactly like the live column types.
- **Disabling the query cache** costs repeated scans for repeated `GRAPH_EXPAND` queries. → That is correctness over cost, and it is scoped to `GRAPH_EXPAND` statements only.
