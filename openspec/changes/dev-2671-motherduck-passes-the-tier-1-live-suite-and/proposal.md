## Why

MotherDuck generates DuckDB's SQL, yet only a smoke test runs against its endpoint, so it is listed as Tier 2. Running
the same live checks every Tier-1 database runs, plus the Ossie compliance gate, makes it Tier 1.

## What Changes

- A live MotherDuck suite runs every check the Tier-1 suites run: casts, date functions, time buckets and spines, the
  aggregate matrix, the portable library and JSON, list fields and `ARRAY_AGG`, exact decimals, time of day, windows
  and frames, instant typing, dotted schemas, reserved aliases, one request per statement, ingestion and drift, read-only connections and
  statement timeouts. It seeds a fresh MotherDuck database per run and drops it afterwards.
- The shared checks and the DuckDB suite's own checks become one provider-parametrized module that runs on in-process
  DuckDB (on every pull request) and on MotherDuck.
- Where SLayer refuses on MotherDuck what DuckDB runs, or returns a different value, the dialect translates or
  decodes it; a refusal stays only where the endpoint cannot run the construct, documented per function.
- The Ossie compliance gate gains a MotherDuck provider and runs on it nightly and by hand; every MotherDuck
  wide-table, query-case and exact-aggregates cell passes, and the compliance page claims Layers 1–3 on MotherDuck in
  its own column.
- `integration-motherduck.yml` runs nightly on `main` and by hand, never per pull request, and fails without its
  secret; the Ossie gate's nightly run includes MotherDuck.
- `docs/database-support.md` lists MotherDuck under Tier 1.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `compatibility/ossie-compliance`: MotherDuck joins the Tier-1 databases the gate runs on, the page's claims and the
  nightly server runs.
- `database/execution`: a `motherduck` datasource behaves as a `duckdb` one wherever a requirement names DuckDB, save
  the stated endpoint differences.

## Impact

- `slayer/sql/dialects/motherduck.py` (and `duckdb.py` where a fix is not MotherDuck-specific): translations and
  result decoding found by the suite.
- Tests: `tests/integration/test_integration_motherduck.py`, `tests/integration/test_integration_duckdb.py`, a new
  shared DuckDB-family check module, the shared seed modules (`duckdb` entries), `tests/_ossie_gate.py`,
  `tests/_ossie_gate_fixtures.py`, `tests/integration/_ossie_gate_servers.py`, the gate's declarations, and the
  importers of the gate's Tier-1 list.
- CI: `.github/workflows/integration-motherduck.yml`, `.github/workflows/ossie-compliance.yml`,
  `.github/workflows/README.md`, `tests/test_ci_workflows.py`.
- Docs: `docs/database-support.md`, `docs/configuration/datasources.md`, `docs/interfaces/ossie-compliance.md`.
- Precondition: DEV-2482 (DuckDB 2.0 support) is merged first (done; the lock stays on DuckDB 1.5.x).
