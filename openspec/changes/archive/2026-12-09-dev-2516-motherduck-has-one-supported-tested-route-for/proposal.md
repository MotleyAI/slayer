## Why

A host application that holds many tenants has no supported way to reach MotherDuck (DEV-2516, split
out of DEV-2515). The DuckDB dialect recognises `md:` database names, so a MotherDuck database opens in
an in-process DuckDB, but nothing sets MotherDuck's SaaS mode and nothing is tested. Probed live, the
in-process route cannot serve many tenants: DuckDB keeps one instance per database name, so the
same-named databases of two tenants cannot both be open in one process.

## What Changes

- A new datasource type `motherduck` connects to MotherDuck's Postgres endpoint
  (`pg.<region>-aws.motherduck.com`) with psycopg, from the typed fields `region`, `password` (the
  access token), `database`, `schema_name`, `ca_certificate` and `connect_timeout`. No DuckDB runs in
  the SLayer process for it.
- Its SQL, ingestion and result types are the `duckdb` type's.
- TLS always verifies the server; every transaction begins read-only; a wrong token fails with
  SLayer's authentication error.
- The endpoint ignores `statement_timeout`, so the client cancels an over-time statement itself: a
  new, client-side way of applying the statement timeout, used by this type only.
- `md:` names on a `duckdb` datasource are unchanged and documented as the local, single-user route.
- A live smoke test, skipped without a token, and a workflow that runs it nightly on `main` and by
  hand.
- Docs: the route, its fields and why the in-process route is not the server one.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `database/execution`: adds the `motherduck` type's connection, TLS and connect-limit requirements;
  "Statement timeout is applied per dialect" gains the client-side cancel; "Datasource connections are
  read-only where the backend allows" gains the per-transaction read-only start for `motherduck`.

## Impact

- Code: `slayer/sql/dialects/motherduck.py` (new), `slayer/sql/dialects/__init__.py`,
  `slayer/database/client.py` (the client-side timeout and its error), `slayer/database/errors.py`,
  `slayer/sql/dialects/base.py` (the hooks the timeout needs).
- Dependencies: none new; the type uses the existing `postgres` extra.
- CI: `.github/workflows/integration-motherduck.yml`, `.github/workflows/README.md`,
  `tests/test_ci_workflows.py`.
- Docs: `docs/configuration/datasources.md`, `docs/database-support.md`.
- Architecture: no model or arc42 change. The spec group `database` stays owned by `python.database`.
- Not on 1.x.
