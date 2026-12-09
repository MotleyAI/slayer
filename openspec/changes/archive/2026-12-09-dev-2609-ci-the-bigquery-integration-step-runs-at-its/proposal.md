## Why

The BigQuery integration CI step runs at its 10-minute limit. A per-call profile shows 81% of its time goes to schema-drift checks reading every dataset in the GCP project, including datasets leaked by earlier runs killed before teardown: explicit validation lists and reflects every schema of the catalog, and query-time attribution lists every schema. The same scan makes ingest and validation cost grow with the size of a customer's database rather than with what is checked.

## What Changes

- Drift checks (explicit validation, ingest validation, `--force-clean`, query-time attribution; table-backed and `sql`-mode alike) read only the connection's default schema and the schemas the checked datasets name, and introspect only the objects those datasets name. Enumerating schema names stays; listing objects in or introspecting any other schema stops.
- Fail-closed behaviour is kept: an unreadable needed listing or every wanted object unreadable gives no verdict.
- A scoped ingest (`include_tables`, `exclude_tables`, a schema subset) no longer reports a relationship to a stored dataset outside its scope as dropped.
- The BigQuery integration module sweeps `slayer_test_*` datasets older than 6 hours at start.
- The BigQuery CI step's time limit is lowered to about twice its measured run time.
- BigQuery CI runs are no longer serialized: `bigquery-example` and the Ossie gate's BigQuery leg leave the shared `bigquery-shared-gcp-project` concurrency group.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/schema-drift`: drift checks read only what the checked datasets reference; a scoped ingest judges relationship targets against every stored dataset.
- `compatibility/ossie-compliance`: jobs on the shared BigQuery project no longer queue behind each other.

## Impact

- `slayer/live_schema/schema_drift.py` (schema refs, live-table collection, explicit and snapshot paths, `sql`-mode source introspection), `slayer/live_schema/ingestion.py` (ingest validation's `available_in_ds`).
- Tests: new unit tests on in-process DuckDB and SQLite; `tests/integration/test_integration_bigquery.py` (sweep, no-foreign-request assertion).
- `.github/workflows/ci.yml` (`bigquery-example`: step `timeout-minutes`, job `concurrency` block removed).
- `.github/workflows/ossie-compliance.yml` (`server`: the BigQuery leg takes the per-run group the other engines use); tests: `tests/test_workflow_bigquery_concurrency.py` deleted, `tests/test_ci_workflows.py::test_bigquery_keeps_its_cross_pr_queue` replaced by a check that `bigquery-example` has no `concurrency` block.
- No API, storage or docs change.
