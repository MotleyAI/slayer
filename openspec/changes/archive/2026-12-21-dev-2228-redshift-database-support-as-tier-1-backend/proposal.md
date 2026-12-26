## Why

Redshift is Tier 2: SQL generation is unit-tested but nothing runs against a live instance, it translates only a
sliver of the portable library, refuses every list construct, has no statement timeout, no typed connection
fields and no read-only connections. A Redshift Serverless workgroup now exists for CI (DEV-2228), so Redshift can
join the Tier-1 set — live-instance tests that must not regress, and a dialect at Tier-1 parity.

## What Changes

- Redshift connects through `redshift+redshift_connector` by default (`motley-slayer[redshift]`, in `all`), also
  through `redshift+psycopg2`; any other driver, or a non-`redshift` URL backend on a `redshift` datasource, is
  refused with a typed error. SLayer's `sqlalchemy` floor rises to 2.0.45.
- A `redshift` datasource connects from typed fields (host, port, database, username, password, schema name,
  connect timeout) and always over TLS verified against the host name; a URL weakening verification is refused.
- Redshift gets a session statement timeout and read-only connections (`default_transaction_read_only` per
  session, on both drivers), and runs in autocommit (one request per warm statement).
- The portable library, `TRY_CAST`, time-zone conversion and the other Tier-1 enumerations are widened to what
  Redshift computes with exactly their meaning, verified live; the rest stays refused.
- **Lists on `SUPER`**: Redshift becomes a native-list database — list columns, list functions, literals, element
  access, list children, element-set grouping and comparison, `collect` and `ARRAY_AGG`. Ingestion infers a
  `SUPER` column's list-ness and element type. Lists are built from rows by `LISTAGG`, whose 16 MB ceiling fails
  with the database's own error.
- A live suite (`tests/integration/test_integration_redshift.py`), Redshift in the Ossie compliance gate, a
  path-gated billed CI workflow, `examples/redshift/`, and docs moving Redshift to Tier 1.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `database/execution`: Redshift's default driver, supported drivers, install hint, statement timeout (not best
  effort), read-only connections, verified TLS, one request per warm statement, and its typed connection fields.
- `database/client-contract`: Redshift serves schema locations with dotted schema names.
- `models/list-columns`: Redshift `SUPER` arrays are native lists, with an inferred element type, re-typed from
  JSON on re-ingest; a list too large to build fails with the database's error; Redshift leaves the list-less
  databases.
- `models/table-names`: Redshift dotted schemas; Redshift's name equality by `enable_case_sensitive_identifier`.
- `aggregations/collect`: `collect` runs on Redshift.
- `aggregations/array-agg`: `ARRAY_AGG` runs on Redshift.
- `aggregations/distinct-and-percentiles`: Redshift joins the exact-percentile databases.
- `queries/list-functions`: Redshift joins the databases with native lists.
- `queries/list-children`: Redshift joins the list-children database enumerations.
- `queries/scalar-functions`: Redshift translates the portable library as Tier 1 does, as far as it computes
  each function exactly.
- `queries/json`: Redshift `SUPER` is a native JSON type.
- `queries/time-zones`, `queries/time-of-day`, `queries/time-points`, `queries/date-functions`,
  `queries/window-functions`: Redshift joins each Tier-1 enumeration.
- `results/value-encoding`: Redshift `SUPER` cells are JSON text; a top-level JSON `null` reads as NULL there.
- `compatibility/integrator-1x-calls`: the Redshift list-element query renders instead of being refused.
- `compatibility/ossie-compliance`: Redshift is a Tier-1 database of the gate.

## Impact

- Code: `slayer/sql/dialects/redshift.py` (connection, TLS, timeout, read-only, library, time zones, lists,
  result readers), `slayer/sql/dialects/base.py` (the `TIER2_LIBRARY` comment), list-database refusal texts in
  `slayer/engine/elaborate_env.py` (generated from the registry), ingestion of `SUPER` columns.
- Dependencies: new extra `redshift` (`sqlalchemy-redshift>=1.0.0`, `redshift-connector>=2.2`), in `all`;
  `sqlalchemy>=2.0.45,<2.1`.
- Tests: new live suite; Redshift in `tests/_ossie_gate.py` `TIER1`; tests pinning Redshift as Tier 2 aligned.
- CI: `.github/workflows/integration-redshift.yml`, `ossie-compliance.yml`, `engine-setup`, workflow tests, the
  CI README; repo secrets `REDSHIFT_HOST`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`.
- Docs: `docs/database-support.md`, `docs/configuration/datasources.md`, the Tier-1 lists elsewhere;
  `examples/redshift/`.
