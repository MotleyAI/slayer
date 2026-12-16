## 1. Live probes before tests (pr-tests)

- [x] 1.1 Probe live on `motley-test` whether `DECLARE s STRING; CALL BQ.SHOW_GRAPH_EXPAND_SCHEMA(...); SELECT s` returns rows through SQLAlchemy (sqlalchemy-bigquery). Record the outcome in a comment on DEV-2399; the outcome picks the execution path (design Risks). Verify: the comment exists. Probe scripts live in the scratchpad, not the repo.
- [x] 1.2 Probe live that `SELECT t.*, ROW_NUMBER() OVER () AS rid FROM (SELECT * FROM GRAPH_EXPAND('ds.g')) AS t` passes the measure through to an outer `AGG`, and that `CAST(AGG(m) AS FLOAT64)` and `HAVING AGG(m) > x` run. Record the outcome on DEV-2399. A failure is a plan question, raised before tests are written.

## 2. Tests (pr-tests)

- [x] 2.1 Unit tests for the canonical-source AST check: the accepted forms (graph only, `start_node`, `flatten_results => TRUE`), and one typed reason per deviation (`WHERE`, CTE, alias, `UNION`, projection, other argument, `flatten_results => FALSE`, a table source, every non-BigQuery dialect). Verify: they fail before implementation.
- [x] 2.2 Unit tests for `parse_source` refusing a bare function-call source on every dialect, while names and queries still load.
- [x] 2.3 Unit tests with a stub catalog client:
  - discovery, cache key and reuse, a failed read failing the query;
  - binding (catalog measure → new kind; non-measure → typed error; ordinary `source.col` unchanged);
  - the rule-9 reader check, one test per reader kind;
  - save-time behaviour with a client, without a client, and with a failed read.
- [x] 2.4 Emission tests (BigQuery dialect, stub catalog) for every shape in design §Approach 5–7:
  - plain group-by, a filter, a time grain, `HAVING`;
  - dataset `filters`, no primary key (row-number wrapper), an untrusted to-one hop;
  - a fan-out dimension, a to-one metric read from the many side;
  - transforms (running total, change), a mixed metric, a model-scoped `AGG(dataset.metric)`;
  - the fail-closed constructs.

  Each test asserts `AGG(...)` reads the measure and no per-entity pick appears.
- [x] 2.5 Unit tests for `GRAPH_EXPAND` statements carrying `use_query_cache=False` and other statements not carrying it.
- [x] 2.6 Live BigQuery tests in `tests/integration/test_integration_bigquery.py` (temporary dataset + property graph, data from the spec). They cover:
  - every value scenario of `compatibility/measure-relation-sources`;
  - the fan-out join (North 80);
  - the to-one read from the many side;
  - the redefined-graph cache scenario;
  - typed refusals for `AGG` of a non-measure and a field reading a measure;
  - a catalog-typed metric via `inspect` and via SLayer SQL discovery.
- [x] 2.7 Update the scenarios of `models/semantic-model-documents` and `queries/model-scoped-metrics` in existing tests (`tests/test_dev2394_source_measures.py`, `tests/test_dev2243_corpus.py`, `tests/test_saves_revalidate.py`) only after the user approves each test file's change. Verify: the approval is recorded on DEV-2399.

## 3. Implementation (pr-implement)

- [x] 3.1 Dialect measure-relation hook in `slayer/sql/dialects/base.py` + `bigquery.py` (canonical-form check, catalog request as `exp.Command`, query-cache flag); verify 2.1 and 2.5 pass.
- [x] 3.2 `parse_source` refusal; verify 2.2 passes.
- [x] 3.3 Catalog read through `SqlClient` and its resolution into the source bundle, cached by (datasource, graph, `start_node`, flatten); verify the discovery tests of 2.3 pass.
- [x] 3.4 The new source-measure key kind, binding, and the rule-9 reader check (save via `CLIENT_SOURCE`, query-time backstop); load warnings and reasons per engine and source form; verify 2.3 passes.
- [x] 3.5 Rendering, wrappers, the single-level producer body across joins, and the fail-closed constructs; verify 2.4 passes.
- [x] 3.6 SLayer SQL measure-column types from the catalog; verify the SLayer SQL test of 2.6 passes.
- [x] 3.7 Raise the `sqlalchemy-bigquery` pin to `>=1.13` in `pyproject.toml` and update `poetry.lock`; verify `poetry check`.
- [x] 3.8 Run the live BigQuery suite locally (`GCP_PROJECT_ID=motley-test poetry run pytest tests/integration/test_integration_bigquery.py -m integration`); verify 2.6 passes.

## 4. Docs (pr-implement)

- [x] 4.1 New page `docs/interfaces/engine-compliance.md`: for each engine probed (BigQuery, Snowflake 10.44.101, DuckDB `yardstick` on DuckDB 1.5.2, Databricks from its docs, Spark 4.2.1/4.3.0, Oracle 26ai Free 23.26.4), give the object, its evaluator, a verdict on each Ossie condition 1–4 with the evidence and numbers (design.md Context), and the BigQuery caveats (edition, KEY uniqueness, cache). Add it to the `zensical.toml` nav. Verify: the docs nav check passes.
- [x] 4.2 Update `docs/concepts/semantic-models.md` (the source-measure paragraphs), the model-scoped metrics page, and the BigQuery section of `docs/database-support.md` to describe supported sources and link the new page. Verify: `tests/test_doc_examples.py` passes.

## 5. Gates

- [x] 5.1 Run the enforcement bundle (`poetry run la-arch-check`, LikeC4 validate, `la-typecheck`), `poetry run ruff check slayer/ tests/`, and the local test scope; verify all green.
