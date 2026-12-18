# Importing dbt Semantic Layer Definitions

SLayer can import dbt Semantic Layer definitions (semantic models and metrics) and convert them to SLayer datasets. This document describes the conversion process, output format, and limitations.

For a comparison of SLayer vs dbt expressiveness, see [SLayer vs dbt](slayer_vs_dbt.md).

## Quick Start

```bash
slayer import-dbt ./my_dbt_project --datasource my_postgres --storage ./slayer_data
```

This reads all `.yaml`/`.yml` files in the project directory, extracts `semantic_models` and `metrics`, and writes SLayer dataset YAML files to the storage directory.

## What Gets Converted

### Semantic Models (1:1 mapping)

Each dbt semantic model becomes one SLayer dataset:

| dbt field | SLayer field |
|-----------|-------------|
| `name` | `name` |
| `model: ref('x')` | `source: x` |
| `description` | `description` |
| `defaults.agg_time_dimension` | `default_time_dimension` |

### Dimensions

- `categorical` → `datatype: string`
- `time` → `datatype: time`
- `expr` → `expression`, the entry for the datasource's dialect (the shorthand for one column; omitted if same as name)
- `label` and `description` preserved directly
- an `expr` reads the physical columns whatever dimensions the model declares (`status: UPPER(status)` upper-cases the
  physical `status`)
- unquoted names in model SQL and member `expr`s are read as the datasource's database folds them (on Postgres,
  Redshift, Snowflake and Oracle `OrderAmount` is stored as `orderamount`), relation names follow dbt's quoting policy
  (the adapter default, overridden by `dbt_project.yml` `quoting:` for models and by a source's own `quoting:` for its
  relations; per-model overrides are reported, not applied), `{{ source('s', 't') }}` reads the relation `sources:` declares for it, and an import whose
  datasource is not configured is refused when a name's case cannot be determined
- a field's type is the live database type when `--datasource` resolves (with or without
  `--include-hidden-datasets`), else the `data_type` declared for it in `schema.yml` or the manifest (`array<string>`,
  `text[]` and `ARRAY<INT64>` become lists of their element type), else the measure's aggregation; a `min`/`max`
  measure over a column none of these sources types, or an aggregation SLayer refuses over a list, is dropped with a
  report

### Entities → Primary Keys + Relationships

dbt entities are converted to two things:
1. **Primary/unique entities** → the field reading it, a member of the dataset's `primary_key`
2. **Foreign entities** → a `DatasetRelationship` to the dataset that owns the matching primary entity

The converter builds an entity registry by scanning all semantic models, then resolves foreign entity references to explicit SLayer relationships. For example:

```yaml
# dbt: orders model has foreign entity customer_id
# dbt: customers model has primary entity customer_id (expr: id)

# SLayer output: orders dataset gets a relationship
relationships:
  - to: customers
    from_columns: ["customer_id"]
    to_columns: ["id"]
    cardinality: many_to_one
```

An entity's `expr` names a physical column, so each join key names the field that reads it: a dimension whose `expr` is that column, otherwise a new (hidden, for a foreign entity) field; when a field reading something else holds the column's name, a hidden field `<column>_raw` reads it (and carries the primary key).

Each generated relationship carries a [`cardinality`](../concepts/datasets.md#relationship-cardinality) read source→target: a foreign→primary entity reference is `many_to_one`, while a **peer** relationship (two datasets sharing the same primary/unique entity) is `one_to_one` and is declared once per pair — every edge traverses [in both directions](../concepts/datasets.md#bidirectional-traversal) automatically.

### Measures — DatasetField + DatasetMetric Split

dbt bakes aggregation into each measure (`agg: sum`). SLayer separates them — a row-level expression lives on a `DatasetField`, and the aggregation is named on a `DatasetMetric` expression.

Each unique SQL expression among the dbt measures of a semantic model becomes one SLayer `DatasetField`; each dbt measure becomes one `DatasetMetric` whose expression references that field with its aggregation:

```yaml
# dbt: {name: revenue, agg: sum, expr: amount}
# SLayer:
fields:
  - name: amount
    datatype: number
    format: {type: float}
metrics:
  - name: revenue
    expression: sum(amount)
```

When the dbt expression is a SQL fragment rather than a bare identifier (e.g. `amount * quantity`), the field is named `<first_dbt_measure_name>_col`:

```yaml
# dbt: {name: line_total, agg: sum, expr: amount * quantity}
fields:
  - name: line_total_col
    sql: amount * quantity
    datatype: number
    format: {type: float}
metrics:
  - name: line_total
    expression: sum(line_total_col)
```

If the natural field name would collide with a `DatasetMetric` name on the same dataset, the field is suffixed with `_col`. The dbt measure's `label` and `description` are written verbatim onto the `DatasetMetric` only — never onto the underlying `DatasetField`.

### Measure Consolidation

When multiple dbt measures share the same SQL expression but differ in aggregation, they collapse into a single SLayer field; each dbt measure still becomes its own DatasetMetric:

```yaml
# dbt: {name: revenue_sum, agg: sum, expr: amount} + {name: revenue_avg, agg: average, expr: amount}
fields:
  - name: amount
    datatype: number
    format: {type: float}
metrics:
  - name: revenue_sum
    expression: sum(amount)
  - name: revenue_avg
    expression: avg(amount)
```

### Metrics

dbt metrics fold into `DatasetMetric` expressions on their source semantic model. No separate query file is produced.

#### Simple metrics (with filter)

Converted to a `DatasetField` carrying the filter (with no `allowed_aggregations` whitelist) plus a `DatasetMetric` referencing it:

```yaml
# dbt metric: loss_payment_amount (filter: has_loss_payment = 1)
fields:
  - name: loss_payment_amount_col
    sql: claim_amount
    datatype: number
    format: {type: float}
    filter: "has_loss_payment = 1"
metrics:
  - name: loss_payment_amount
    expression: sum(loss_payment_amount_col)
```

At query time, `loss_payment_amount` generates:

```sql
SUM(CASE WHEN has_loss_payment = 1 THEN claim_amount END)
```

#### Simple metrics (without filter)

Nothing to add — the underlying measure is already directly queryable.

#### Derived / ratio / cumulative metrics → `DatasetMetric`

All three fold into a `DatasetMetric` on the source semantic model. Inputs are referenced by **bare DatasetMetric name**, so the expression parser resolves them locally:

- **Derived**: `expression: "metric_a + metric_b"`. An `offset_window` on a single-aggregate input (a measure or simple metric) lowers to a `time_shift`: a `1 month` offset becomes `time_shift(metric_a, -1, 'month')`.
- **Ratio**: `expression: "numerator / nullif(denominator, 0)"` — the denominator is NULL-guarded to prevent divide-by-zero.
- **Cumulative (unbounded)**: `expression: "cumsum(measure_name)"`.

#### Supported mappings

Every legal dbt construct that reaches the importer is either represented exactly or [failed cleanly](#clean-fail-and-unsupported). Represented exactly:

| dbt construct | SLayer representation |
| --- | --- |
| Measure `agg: sum/avg/min/max/count/count_distinct/median` | `DatasetMetric` `<agg>(col)` |
| Measure `agg: percentile` (continuous) | `percentile(col, p=<value>)` |
| Measure `agg: percentile` with `use_discrete_percentile` (with or without `use_approximate_percentile`) | `percentile_disc(col, p=<value>)` |
| Measure `agg: percentile` with `use_approximate_percentile` | `percentile_approx(col, p=<value>)` |
| Measure `agg: count_distinct_approx` | `count_distinct_approx(col)` (dialect-aware) |
| Measure `agg: sum_boolean` | a field whose dialect entry is `CASE WHEN (<expr>) THEN 1 ELSE 0 END`, datatype `Integer`, `sum(col)` |
| Metric-level / per-input `filter` | pushed down into a leaf `DatasetField.filter` (CASE-inside-aggregate) |
| Filter as string **or** list (`WhereFilterIntersection`) | AND-joined into one filter |
| Ratio metric | `num / nullif(den, 0)` |
| Derived metric | `DatasetMetric` expression over inputs |
| Derived input `offset_window` (single aggregate) | `time_shift(input, -<count>, '<grain>')` (plural grains normalized) |
| Unbounded cumulative | `cumsum(measure)` |
| `config.meta`, semantic-model `label` | carried onto the corresponding entity's `meta` |

#### Clean-fail and unsupported

Constructs that cannot be expressed exactly are **failed cleanly** — never converted to approximate or wrong SQL. Each is routed to the conversion report with a category, severity, and documented workaround, and the raw construct is stashed into the owning entity's `meta` so nothing is silently lost.

| dbt construct | Why | Workaround |
| --- | --- | --- |
| Cumulative `window` (rolling) | Query-grain-dependent re-aggregation | Query with `window=` (e.g. `sum(measure, window='30d')`), or `cumsum(measure)` for an unbounded total |
| Cumulative `grain_to_date` | Reset-at-grain can't bake into a saved metric | `cumsum(measure)` + put the grain dimension in the query |
| Cumulative `period_agg` ≠ `first` | Only the default running total is exact | Use the default `period_agg` |
| Derived input `offset_to_grain` | No truncate-to-grain shift transform | Use `cumsum(...)` + grain dimension |
| `offset_window` on a ratio/derived input | Multi-aggregate offset isn't exactly expressible | Restructure as a multi-stage `source_queries` dataset |
| Non-standard granularity (e.g. `fortnight`) | Not a SLayer granularity | Use day/week/month/quarter/year |
| `non_additive_dimension` (semi-additive) | Not exactly expressible | `last(balance, <time>)` / `first(...)`, or a multi-stage query |
| Conversion metrics (funnel) | Sequential-event SQL unsupported | Express the funnel as a multi-stage query |
| Measure-less simple metric (`metric_aggregation_params`) | Unsupported shape | Define an explicit measure |
| Cross-model filter on an unreachable model | No relationship from the source dataset | Add the required relationship, or filter locally |
| Transform- or aggregation-name shadowing | A measure/metric named after a transform (`cumsum`, `lag`, `lead`, `change`, `change_pct`, `time_shift`, `rank`, `percent_rank`, `dense_rank`, `ntile`) or a built-in aggregation (`sum`, `first`, `last`, …) would shadow it | Rename the dbt measure/metric |

A percentile/median measure is dropped with a report when the target datasource's dialect cannot compute it.

#### Conversion report

`ConversionResult.render_report()` groups every clean-fail and caveat by category, each with the entity, severity (`unconverted` / `dropped` / `info`), reason, and workaround. `slayer import-dbt` prints this report plus a final tally (`N datasets, M unconverted, K dropped`).

## Filter Syntax Conversion

dbt uses Jinja templates for filter references:

```jinja
{{ Dimension('claim_amount__has_loss_payment') }} = 1
{{ TimeDimension('metric_time', 'day') }} >= '2024-01-01'
{{ Entity('customer_id') }} IS NOT NULL
```

The converter resolves these to plain SLayer filter strings:

- `Dimension('entity__dim')` → `dim` (if entity is the semantic model's own primary) or `target_dataset.dim` (if entity is foreign)
- `TimeDimension('name', 'grain')` → `name` (granularity is query-time in SLayer)
- `Entity('name')` → the entity's SQL expression field name

A date compared in a filter keeps dbt's SQL meaning: `metric_time >= '2024-01-01'` and `metric_time <= '2024-12-31'` compare with the date's midnight, so the second leaves out the rest of Dec 31 (write `< '2025-01-01'` for the whole day).

## Output

The converter produces:
1. **Dataset YAML files** (or rows in SQLite storage) — one per dbt semantic model. Every metric folds into a `DatasetMetric` on its source dataset.
2. **Console report** — the [conversion report](#conversion-report) grouped by category, plus a final tally (`N datasets, M unconverted, K dropped`).

## Regular dbt Models (Hidden Import)

By default, `import-dbt` ingests only dbt models that are wrapped by a `semantic_model`. Every other dbt model — staging tables, marts that never got a semantic layer, raw sources materialized as models — stays invisible to SLayer.

Pass `--include-hidden-datasets` to change that. SLayer will use dbt's own parser to enumerate every regular model in the project, skip the ones already represented by a `semantic_model`, introspect the materialized tables via SQL, and register each one as a **hidden** SLayer dataset (`hidden: true`).

Hidden datasets are queryable by name via the REST API, MCP, and SQL engine but are excluded from discovery surfaces (`slayer datasets list`, MCP `datasource_summary`, and the hidden fields/metrics of `GET /datasets/{name}`). Agents looking for what's available see only the curated semantic layer; agents that already know a table's name can still reach it.

### Prerequisites

Install the optional `dbt` extra so SLayer can invoke `dbt parse` and read `target/manifest.json`:

```bash
pip install 'motley-slayer[dbt]'
# or, with Poetry:
poetry install -E dbt
```

The datasource passed to `--datasource` must be able to open a live connection — SQL introspection reads actual column types from the warehouse.

### Usage

```bash
slayer import-dbt ./my_dbt_project \
  --datasource my_warehouse \
  --include-hidden-datasets
```

Each hidden dataset is printed with a `[hidden]` marker. The final line summarises how many are visible vs hidden.

### Metadata Carried Over

When the dbt manifest supplies column-level documentation, it is overlaid onto the introspected fields:

- Model `description` → SlayerDataset `description`
- Column `description` → matching `DatasetField.description` (only fills blanks — introspected values are not overwritten)

Columns without a dbt description fall back to whatever SQL introspection produced.

### Failure Semantics

Hidden-dataset import is deliberately best-effort:

- **dbt-core not installed**: logged once, the regular-model pass is skipped entirely, semantic-model import still runs.
- **Table not materialized yet / connection error**: one warning per failed model, SLayer keeps going for the rest.
- **Name collision**: if a regular model shares a name with a semantic model, the regular one is skipped — the visible semantic model wins.

### Toggling Hidden Later

The `hidden` flag lives on each SlayerDataset and DatasetField. You can flip it with the MCP `edit_dataset` tool:

```json
{"dataset_name": "raw_events", "hidden": false}
```

This lets you promote a silently imported table to first-class visibility once you have decided it belongs in the semantic layer.

## Limitations

- **Non-additive dimensions** (`non_additive_dimension`): not converted. Use `last(balance, time_col)` for snapshot metrics, or multi-stage queries for complex patterns.
- **Rolling-window cumulative**: not converted; express the trailing window at query time with `window=` (e.g. `sum(measure, window='30d')`).
- **Grain-to-date cumulative**: not supported.
- **Conversion metrics**: not supported.
- **Per-measure `agg_time_dimension`**: SLayer has one `default_time_dimension` per dataset. Specify at query time.
- **dbt `ref()` resolution**: the converter extracts the model name from `ref('name')` but does not resolve the full dbt DAG. The `source` is set to the bare model name — the actual table/view name in the database may differ if dbt uses custom schemas or aliases.

## CLI Reference

```text
slayer import-dbt <dbt_project_path> [options]

Arguments:
  dbt_project_path          Path to dbt project root or models directory

Options:
  --datasource NAME         SLayer datasource name for imported datasets (required)
  --storage PATH            Storage directory for output (default: platform path, see Storage docs)
  --include-hidden-datasets Also import regular dbt models (not wrapped by a
                            semantic_model) as hidden SLayer datasets via SQL
                            introspection. Requires the `dbt` extra.
```

## Hard Failures

The converter raises `DbtConversionError` (and aborts) when a dbt semantic model defines both a dimension and a measure with the same name. SLayer fields and named metrics share a single namespace per dataset, so the names must be disjoint — rename one side in the dbt project.
