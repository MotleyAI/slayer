## Why

dbt Labs published MetricFlow v2 as open source (the `v2` branch of dbt-labs/metricflow, `metricflow-sql` on PyPI,
Apache-2.0, pre-release). It is a rewrite with a different model (datasets, calculations, relationships, entities,
constellations) and a SQL query surface (`AGG`, `PER`, `PARTITION BY EXCLUDING`, `WITH FILL`), so the MetricFlow v1
verdicts in the comparison do not describe it. The comparison table on `main` was also last brought up to date for
SLayer 1.8.x, while SLayer is at 2.3 (DEV-2713).

## What Changes

`examples/comparisons/` on `main` becomes a new table for a new blog post (website side: DEV-2716): five engines, 62
rows, every cell reviewed. The four-engine table on the `1.x` branch, which the website syncs today, is not touched.

- **MetricFlow v2 engine**: `examples/comparisons/metricflow_v2/` with pinned requirements, a native v2 model of
  `dataset.sql` in a dbt project, and a runner; a `metricflow_v2:` block in `probes.yaml`; `run_all.sh` runs it.
- **Five tools**: `metricflow` is labelled "MetricFlow v1", `metricflow_v2` is added. `matrix.yaml` gains a `tools:`
  block (key, label, pinned version, prerelease flag) that `export_matrix.py` writes into `matrix.json`.
- **A MetricFlow v2 verdict on every row**, graded by the rule the other engines are graded by.
- **Six new rows**: Q28 Semantic SQL as a query language, Q29 Set queries and explicit joins, Q30 Time zones and time
  of day, Q31 Queries by concept (ontologies), C30 OpenTelemetry, C31 Agent evals (conditional, see design).
- **SLayer cells brought up to 2.3**, each new claim with a probe.
- **Review of Malloy, Cube Core and MetricFlow v1**: pins move to the newest releases, every engine block re-runs,
  cells without a probe are re-checked against current docs and source, linked upstream issues are re-read.
- **Exporter checks**: every row has a cell for every tool; a cell that says "verified" needs a probe with that
  engine's block on its row.
- README, tests in `tests/test_comparison_matrix.py`, regenerated `matrix.json`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. The comparison suite is an example with no spec; no specified SLayer behaviour changes
(`skip_specs: true`).

## Impact

- `examples/comparisons/`: `matrix.yaml`, `matrix.json`, `probes.yaml`, `export_matrix.py`, `run_all.sh`,
  `README.md`, new `metricflow_v2/`, pins and runners of `malloy/`, `cube/`, `metricflow/`, models and probes of
  `slayer/`.
- `tests/test_comparison_matrix.py`.
- No `slayer.*` package, no architecture model or arc42 file, no docs page.
- motley-website cannot consume `main`'s `matrix.json` until DEV-2716; its existing pages keep reading `1.x`.
- Follow-up, not in this change: backporting to `1.x` the cells found wrong at the old post's versions.
