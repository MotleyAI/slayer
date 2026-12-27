# Semantic-layer probe suite

This suite reproduces the adversarial probing behind our comparison of SLayer with other semantic layers. Each
probe runs a query on one or more engines and checks the result against hand-written DuckDB SQL (`truth_sql`) on
the same data. Some probes expect a specific error or warning instead of a result.

## Engines

| Engine | Version | Runner |
|---|---|---|
| SLayer | this repository at HEAD (2.6.0), Python `duckdb` 1.5.2 | `slayer/run_slayer.py` |
| Malloy | `@malloydata/malloy` and `@malloydata/db-duckdb` 0.0.443 (bundled DuckDB 1.5.5) | `malloy/run_malloy.mjs` |
| Cube Core | `@cubejs-backend/server` and `@cubejs-backend/duckdb-driver` 1.8.46 (bundled DuckDB 1.5.6) | `cube/run_cube.py` |
| MetricFlow v1 | `metricflow` 0.214.0, `dbt-metricflow` 0.16.0, `dbt-core` 1.12.8, `dbt-duckdb` 1.12.0 (DuckDB 2.0.1) | `metricflow/run_metricflow.py` |
| MetricFlow v2 (pre-release) | `metricflow-sql` (with its `server` extra) and `dbt-metricflow-sql` (with `metricflow-sql-sidecar`) 0.8.0, sqlglot 30.41.0, `dbt-core` 1.12.8, `dbt-duckdb` 1.12.0 (DuckDB 2.0.1); Python 3.12 or later | `metricflow_v2/run_metricflow_v2.py` |

The Node versions are pinned exactly in each `package.json` and `package-lock.json`; the MetricFlow versions in
`metricflow/requirements.txt` and `metricflow_v2/requirements.txt`, each installed into its own venv because of
dbt-core's dependency pins. MetricFlow v2 releases several times a week; the pin is the release the table was graded
on.

## Contents

| Path | Purpose |
|---|---|
| `dataset.sql` | The shared dataset: `regions`, `customers`, `orders`, `returns`, `events` and the `orders_flat` view |
| `probes.yaml` | One entry per probe, with one block per engine (field reference at the top of the file) |
| `slayer/models/` | SLayer datasets, including the saved query-backed `monthly_rev` and `avg_customer_rev` |
| `slayer/evals.yaml` | The C31 eval for `slayer eval` |
| `malloy/model.malloy` | Malloy sources; each probe's query is appended to it |
| `cube/model/` | Cube base cubes: plain dimensions, base measures and joins |
| `cube/model_declared/` | Cube multi-stage measures, rolling windows and `sub_query` dimensions, layered on `cube/model/` |
| `cube/model_variants/` | Cube models that fail to compile, each loaded on its own |
| `metricflow/dbt_project/` | MetricFlow v1 dbt project: staging views, a day time spine, semantic models with one simple metric per measure (`semantic.yml`), and model-declared metrics (`model_declared.yml`) |
| `metricflow_v2/dbt_project/` | MetricFlow v2 dbt project: staging views, a day `calendar`, the baseline datasets, `customer` entity and `sales` constellation (`models/semantics.yml`), model-declared semantics (`models/model_declared/`), and the C31 eval (`models/evals.yml`) |
| `slayer/extra_datasets/` | SLayer datasets saved only for the probes that name them (`extra_datasets`): relationship cycles, and `events_utc` with a UTC source zone |
| `run_all.sh` | Runs every engine |
| `matrix.yaml` | The feature matrix of the five-engine comparison: the tools and their pinned versions, then verdicts, examples and comments per row |
| `export_matrix.py` | Exports `matrix.yaml`, with each row's probe links, to `matrix.json`; refuses a row without a cell for every tool, and a cell saying "verified" without a probe for that engine on its row; rerun after editing either file |
| `matrix.json` | Generated; the website's copy of the four-engine table comes from the `1.x` branch |

The dataset keeps edge cases that break naive joins:

- Frank has no orders.
- Eve has a NULL region.
- Oslo appears in two regions.
- East has no customers.
- Order 20 has a NULL `customer_id`.
- There are no orders in 2024-04..11 or 2025-04.
- `returns` is a second fact on `return_date`: 2024-06 has returns but no orders, return 3 has a NULL
  `customer_id`, and Eve returns once.
- `events` has sub-hour timestamps for 15-minute buckets.
- `customers.tags` is a list: Alice repeats `vip`, Carol has a NULL element, Dave's list is empty and Eve's is NULL.

The [four-engine post on motley.ai](https://motley.ai/blog-posts/four-open-source-semantic-layers-54-capabilities)
renders the table kept on the `1.x` branch; this branch holds the five-engine table.

Each runner seeds a fresh DuckDB file in a temp directory and computes the ground truth there. The SLayer runner
pins "now" at 2025-07-15 12:00 for relative time filters and the time spine's default upper bound, and defines two
datasource granularities: `fiscal_year` (12 months from 2024-04-01) and `quarter_hour`. Probes with `steps` (rows
C24–C29) instead drive SLayer's MCP server on their own copy of the database, with the embedding search channel off.
Probes with `osi_roundtrip` (row C23) export the probe models with `slayer export-osi`, re-import them with
`slayer import-osi` into a fresh store, and check the re-imported models, a query on them, or the export report.
Probes with `sql` run a SLayer SQL statement; probes with `otel` (row C30) run a query under an in-memory OpenTelemetry
tracer and check the recorded spans.

## Running

Prerequisites: Poetry, Node 22 or later, and npm.

```bash
# From the repository root
poetry install -E all
poetry run python examples/comparisons/slayer/run_slayer.py [--row Q4] [--id Q10] [--verbose]

(cd examples/comparisons/malloy && npm ci --ignore-scripts && node run_malloy.mjs [--row Q4] [--id Q10] [--verbose])

(cd examples/comparisons/cube && npm ci)
poetry run python examples/comparisons/cube/run_cube.py [--planner tesseract|legacy|both] [--row Q4] [--id Q10] [--verbose]

# MetricFlow v1: its own venv (python3 -m venv, or uv venv where ensurepip is missing)
(cd examples/comparisons/metricflow && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt &&
  .venv/bin/python run_metricflow.py [--row Q4] [--id Q10] [--verbose])

# MetricFlow v2: its own Python 3.12 venv
(cd examples/comparisons/metricflow_v2 && python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt &&
  .venv/bin/python run_metricflow_v2.py [--row Q4] [--id Q10] [--verbose])

# Everything
examples/comparisons/run_all.sh
```

`--row` keeps one feature-matrix row, `--id` keeps ids containing a substring, and `--verbose` prints the
generated SQL, the returned rows and the truth rows.

The Cube runner starts Cube Core itself (`node cube/node_modules/@cubejs-backend/server/bin/server`, dev mode,
DuckDB driver) and always stops it. It runs both SQL planners by default: Tesseract, and legacy via
`CUBEJS_TESSERACT_SQL_PLANNER=false`. It starts one server per planner and schema, because a compile error fails the
whole schema. Ports 4000 (REST) and 15432 (SQL API) must be free; `--port` and `--sql-port` change them. Dev mode
also starts Cube Store on ports 3030, 3031 and 13306. If `npm ci` fails to download the prebuilt native module, run
`npm rebuild @cubejs-backend/native`.

The MetricFlow v2 runner runs `dbt run`, which writes the semantic bundle to `target/metricflow/`, starts one
`metricflow-serve` over it, compiles each probe's MetricFlow SQL through the server's `/v1/compile`, and runs the
compiled SQL in DuckDB. Compile errors and warehouse errors are probe data.

The C31 eval is checked once by hand, since it needs an LLM: with Claude Code signed in and Node's `npx` on `PATH`,

```bash
cd examples/comparisons/metricflow_v2/dbt_project
export MF_PROBE_DB=$PWD/probe.duckdb
../.venv/bin/python -c "import duckdb; duckdb.connect('probe.duckdb').execute(open('../../dataset.sql').read())"
../.venv/bin/dbt run --project-dir . --profiles-dir .
PATH=../.venv/bin:$PATH dbtsl eval --project-dir . --profiles-dir . --target eval
```

The `eval` target attaches the database read-only; every trial is written to `target/eval_trials.jsonl`.

SLayer's C31 eval is checked the same way, with a store holding the probe datasets (`slayer/models/`) over the
`probe` DuckDB datasource. Run it from `examples/comparisons`, two levels up from the dbt project:

```bash
cd ../..  # from metricflow_v2/dbt_project
slayer eval slayer/evals.yaml --storage <store>
```

Its agents read the store through a read-only SLayer MCP server; every trial is written to `eval_trials.jsonl`.

## Reading the output

Each probe prints one line: status, id, matrix row, title and a short detail. A summary table of counts per row
follows. The Cube runner prints one summary per planner for query-only probes and another for model-declared ones; the
MetricFlow runners print one summary for query-only probes and another for model-declared ones.

| Status | Meaning |
|---|---|
| `PASS` | Matches `truth_sql`, or fails with the expected error or warning |
| `KNOWN-BUG` | A known bug still reproduces: the result differs from the truth and shows the recorded buggy value |
| `FIXED` | A known bug no longer reproduces; update the probe's expectation |
| `FAIL` | Anything else |

Runners exit non-zero only on `FAIL`.

Some probes record a semantic difference rather than a bug. Examples are Malloy's row-based `lag` and Cube's root
selection. For these, `truth_sql` encodes what the engine does, and `contrast_sql` holds a plausible answer that the
engine must not return. Documented by-design limitations with an upstream ruling are reported as `KNOWN-BUG` with a
"by design" note.

Probes that appear on several engines share one `truth_sql`, so a PASS on one engine next to a KNOWN-BUG on another
compares them directly.

## Cube scope

- Cube Core only. No Cloud or Enterprise features.
- Query-semantics rows are graded only on what a query can express against the base model in `cube/model/`. That
  means REST `/load` (measures, dimensions, time dimensions with granularity, `dateRange` and `compareDateRange`,
  and/or filters, order, limit, timezone, `joinHints`) and the SQL API (plain queries, pushdown, and post-processing
  over a nested semantic query).
- Model-declared features are tagged `model_declared: true` and reported separately. These are multi-stage measures
  (`grain`, `time_shift`, `rank`), `rolling_window` and `sub_query` dimensions.
- The comparison grades Cube on the default Tesseract planner. The legacy planner is deprecated and due for removal;
  it still runs on 1.8.46, and its differences are recorded.
- Probes whose result depends on the planner are tagged `planners: [...]` or carry `planner_expect`. The two
  planners choose different root cubes for the same query: Tesseract usually roots at the dimension's cube, legacy
  at the measure's cube. In the SQL API, the first cube in `FROM` is the root on both planners.

## MetricFlow v1 scope

- Open-source MetricFlow v1 only (Apache-2.0). dbt platform features (JDBC/GraphQL APIs, caching, exports, the
  Semantic Layer MCP tools) are out of scope.
- The baseline model has one simple metric per measure. Query-semantics rows are graded on what `mf query` (or the
  Python `MetricFlowEngine`) can express against it: metrics, group-by items, Jinja `where` filters, order, limit,
  start and end.
- Derived, ratio, cumulative, offset and filtered metrics are model changes: they live in `model_declared.yml`, are
  tagged `model_declared: true`, and are reported separately.
- Measures on a table without a date column still need an aggregation time dimension, so `customers` and `regions`
  carry a constant one; `metric_time` means nothing for their metrics.

## MetricFlow v2 scope

- Open-source MetricFlow v2 only (Apache-2.0): `metricflow-sql` and the dbt v1 plugin `dbt-metricflow-sql`, run
  locally with no dbt platform account. The dbt platform's endpoints (Trino-protocol SQL, JSON API, GraphQL, MCP),
  publishing, document indexes, permissions enforcement and `eval-platform` are out of scope, as are dbt v2 nightly
  builds.
- The model is written natively, not through the automatic v1 conversion. The baseline (`models/semantics.yml`) has
  the datasets with their primary keys and relationships, one aggregate calculation per measure, the `customer`
  entity, a day `calendar`, and the `sales` constellation over orders, returns and events: these are structure, like
  the other engines' joins. Query-semantics rows are graded on what MetricFlow SQL can express against it.
- Anything more (calculations beyond a base aggregate, other constellations, saved MetricFlow SQL models, parameters,
  permissions) lives in `models/model_declared/`, is tagged `model_declared: true`, and is reported separately.
- The column is a pre-release: a bug lowers a verdict as for any engine, and its caveat says "pre-release".

## Known issues

**SLayer**

None open. By design, orphan orders (NULL `customer_id`) land in the NULL-region cell, since a cross-dataset aggregate is a field
of a dataset keyed on the query grain (`Q8c`, `B1`, `B1-assoc`, `C20-spine-per-group`).

**Malloy**

1. [malloydata/malloy#3105](https://github.com/malloydata/malloy/issues/3105): an analytic function inside an
   aggregate, such as `sum(row_number())`, passes the compiler and fails in the database. When it is the only
   aggregate, the compiler overflows its stack. Probes: `Q7-3105-*`.
2. [malloydata/malloydata.github.io#346](https://github.com/malloydata/malloydata.github.io/issues/346): the
   aggregates page swaps "forward" and "backward" for illegal asymmetric aggregates. The compiler accepts
   `orders.sum(credit)` (`Q9a-sum-parent`) and rejects `source.sum(orders.amount)` (`Q9a-traverses`).

**Cube Core**

1. Ordering by a member that is not selected is dropped from the SQL without an error. Tesseract still honours an
   unselected measure; legacy drops both. A 2019 maintainer reply in
   [cube-js/cube#282](https://github.com/cube-js/cube/issues/282) explains why an ungrouped column can't be ordered
   by, but not why the order is dropped silently. Probes: `Q13-cube-order-*`.
2. [cube-js/cube#12024](https://github.com/cube-js/cube/issues/12024): `number_agg` without `multi_stage: true`
   fails schema validation, although the measures reference lists it as a plain type and Tesseract treats it as a
   built-in aggregation. Related: [#10799](https://github.com/cube-js/cube/issues/10799) (still reproduces on
   1.8.46), [#10798](https://github.com/cube-js/cube/issues/10798). Probe: `Q3-cube-number-agg-plain`.
3. [cube-js/cube#12025](https://github.com/cube-js/cube/issues/12025) (closed as not planned: the legacy planner is
   deprecated and due for removal in the next minor release): the legacy planner silently ignores a multi-stage
   `grain` (`Q1-cube-keep-only`, `Q2-cube-share-of-region`, `Q3-cube-grain-include`), and drops months with no
   prior-year value from a `time_shift` query, along with their revenue (`Q4-cube-prior-year-with-revenue`).
4. [cube-js/cube#10166](https://github.com/cube-js/cube/issues/10166) (feature request, our repro added): the
   `timezone` query option treats `DATE` values as UTC midnight, so a negative-offset zone moves every date back
   one day. Probe: `Q30-cube-timezone`.
5. By design: measures from two facts under one time dimension are grouped by that dimension's own cube, so
   returns land in their customers' order months, without a warning; a model-declared dates cube is the remedy.
   Probe: `C19-cube-two-facts`.

**MetricFlow v1**

1. Cumulative metrics at a coarser grain: `period_agg: first` / `last` take the first or last day that has a value,
   not the period's first or last calendar day, so a month whose last day has an empty window still reports a value.
   Probes: `Q11-mf-90d-last`, `Q4-mf-ytd-first`.
2. A `where` filter without Jinja (`revenue > 100`) binds to the row-level measure column named like the metric and
   filters individual orders before aggregation. Probe: `Q9-mf-raw-where-alias`.
3. By design: a count metric is NULL, not 0, for a parent with no children, so a metric filter `= 0` matches nothing
   (`Q10-mf-antijoin-eq0`), and for a `metric_time` bucket with no rows (`Q26-per-month`).

**MetricFlow v2** (pre-release, 0.8.0)

1. [dbt-labs/metricflow#2173](https://github.com/dbt-labs/metricflow/issues/2173): under a `HAVING`, `PARTITION BY EXCLUDING` compiles to `OVER ()`, a grand
   total, where the query's other grouped columns should partition the window. New in 0.8.0. Probe:
   `Q1-mf2-having-excluding`.
2. [#2166](https://github.com/dbt-labs/metricflow/issues/2166): `IGNORE NULLS` is dropped from a
   window inside a filled `PER` (`Q11-mf2-last-ignore-nulls`). Fixed in sqlglot, not yet released into MetricFlow.
3. [#2170](https://github.com/dbt-labs/metricflow/issues/2170): `AGG` over a derived table passes the compiler and
   fails in the warehouse (`Q9-mf2-agg-derived-table`). Nested windows, the other case, work since 0.8.0.
4. By design, upstream's ruling on [#2168](https://github.com/dbt-labs/metricflow/issues/2168): an aggregate
   calculation read without `AGG` is NULL, not an error, so BI tools can select it, and `WHERE revenue > 100` keeps no
   rows. Probes: `Q9-mf-raw-where-alias`, `C7-mf2-aggregate-without-agg`.
5. By design, locally: permissions (`where`, `mask`) apply only under the dbt platform's groups (`C3a`,
   `C12-mf2-mask`), and `WITH FILL` spans only the first to the last value with rows, so a `WHERE` can shrink it
   (`C20-mf2-where-shrinks-fill`, `C14-slayer-quarter-hour-spine`).

Fixed in 0.8.0: [#2165](https://github.com/dbt-labs/metricflow/issues/2165) (`HAVING` under `GROUP BY ALL` regrouped),
[#2167](https://github.com/dbt-labs/metricflow/issues/2167) (`IGNORE NULLS` with `ORDER BY ... WITH FILL`) and
[#2169](https://github.com/dbt-labs/metricflow/issues/2169) (a misspelled table argument is refused when its parameter
has no default).
