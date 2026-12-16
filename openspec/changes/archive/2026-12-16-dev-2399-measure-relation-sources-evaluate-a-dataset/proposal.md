## Why

Ossie (Metric Scoping rules 7–9) lets a dataset-scoped metric evaluate a measure of its dataset's `source` with `AGG(source.measure)` when the source is a measure relation. SLayer loads such metrics but refuses every query that reads them. Live probes (2026-12) show that one engine SLayer supports exposes a real measure relation: BigQuery's `GRAPH_EXPAND`, whose measures stay exact under any join. These metrics should evaluate there, and stay refused with a precise reason everywhere else.

## What Changes

- A dataset on a BigQuery datasource whose source is exactly `SELECT * FROM GRAPH_EXPAND('<graph>'[, start_node => '<label>'][, flatten_results => TRUE])` evaluates `AGG(source.m)` metrics: alone, inside larger metric expressions, through model-scoped `AGG(dataset.metric)`, and across joins with no duplication.
- SLayer learns which source columns are measures, and their types, from BigQuery's catalog (`BQ.SHOW_GRAPH_EXPAND_SCHEMA`).
- Ossie rule 9 is enforced. `AGG` of a column that is not a measure is refused, and so is any read of a measure outside `AGG` (fields, dataset filters, keys, join keys, the default time dimension, metric text). The check runs at save when the engine's client is available, and always at query time.
- Every other engine and source form keeps loading such metrics with a warning and refusing them. The warning and the typed error now name the engine or the unsupported source form.
- Statements reading a `GRAPH_EXPAND` source run with BigQuery's query cache disabled, because graph changes do not invalidate cached results.
- A string `source` that is neither a name nor a query (e.g. `GRAPH_EXPAND('ds.g')`) is refused with a typed error suggesting `SELECT * FROM <call>`. Today its arguments are silently dropped.
- New docs page: engine compliance for measure-relation sources, recording the per-engine probe findings (BigQuery, Snowflake, DuckDB `yardstick`, Databricks, Spark, Oracle).
- `sqlalchemy-bigquery` minimum version rises from 1.11 to 1.13, for per-statement job configuration.

## Capabilities

### New Capabilities
- `compatibility/measure-relation-sources`: which sources are measure relations SLayer evaluates, measure discovery, the rule-9 checks, evaluation semantics (including joins), the query-cache rule, and the refusals for every other engine and source form.

### Modified Capabilities
- `models/semantic-model-documents`: "Entities SLayer cannot evaluate yet still load" now applies to a source-measure metric only on an unsupported engine or source. Added: a string `source` that is neither a name nor a query is refused.
- `queries/model-scoped-metrics`: "AGG evaluates a dataset metric as one component" points `AGG(source.x)` at the new capability.

## Impact

- **Code**:
  - `slayer/core/ossie_validity.py`, `slayer/core/keys.py` (new key kind), `slayer/core/errors.py`;
  - `slayer/engine/` (`binding.py`, `definitions.py`, `field_dependency.py`, `query_engine.py`, `compile/`, `slayer_sql.py`);
  - `slayer/sql/` (`generator.py`, `render/`, `untrusted_projection.py`, `ossie_source.py`, `dialects/base.py`, `dialects/bigquery.py`);
  - `slayer/database/client.py`;
  - `slayer/storage/` (`semantic_models.py`, `base.py`).
- **Dependencies**: `sqlalchemy-bigquery >= 1.13`.
- **Docs**:
  - new `docs/interfaces/engine-compliance.md` (+ `zensical.toml` nav);
  - `docs/concepts/semantic-models.md`, the model-scoped metrics page, `docs/database-support.md`.
- **Tests**: unit tests with a stub catalog; live BigQuery tests in `tests/integration/test_integration_bigquery.py` (CI `bigquery-example` job).
