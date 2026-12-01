## Why

DEV-2515 made Databricks, Oracle, Athena, Presto and Spark connect from typed fields, with driver extras and safe
driver defaults, on `main` (2.x). Storyline runs SLayer 1.x and has not moved to 2.x (DEV-2467), so the 1.x line
needs the same change. The backport follows `main`; it is not a second design.

## What Changes

- Each of the five types gets a driver extra, a default URL scheme and a place in `all`; a missing driver names the
  extra.
- `DatasourceConfig` gains the flat optional connection fields `main` has, with the same names and values: `catalog`,
  `http_path`, `client_id`, `client_secret`, `service_name`, `sid`, `tls`, `ca_certificate`, `region`,
  `s3_staging_dir`, `workgroup`, `transport`, `auth_mechanism`, `connect_timeout`. A datasource of the five types
  connects from fields alone. No storage version bump.
- Connection fields are checked when a datasource is saved and when it connects. On the five types a missing,
  conflicting or unread field is refused; on the other types an unread field warns.
- **BREAKING** A datasource with no `type` and no `connection_string` is refused with a typed SLayer error, at save
  and at connect, instead of failing at connect with `TypeError`.
- **BREAKING** A structured `presto`, `athena`, `databricks`, `spark` or `oracle` datasource no longer builds the
  generic `<type>://user:pass@host:port/db` URL; it builds its driver's URL or is refused.
- `athena` becomes its own type, apart from `presto`; its SQL is unchanged.
- Safe settings hold for typed and raw-URL datasources alike: a 30 s connect limit (`connect_timeout` overrides);
  Athena never uses the server's AWS identity; TLS always verifies the certificate and the host name, against
  `ca_certificate` when given; a Presto password travels only over TLS.
- **BREAKING** A raw Athena URL without both keys, a raw Spark or Presto URL over HTTPS that does not verify the
  server, a Presto password over HTTP, and a Spark URL that does not name `impala` are refused.
- Databricks signs in with a personal access token or as a Databricks-managed service principal.
- Presto ingestion reads column types from `information_schema`.
- Each dialect that carries logic lives in its own file; `_tier2.py` is removed. sql principle 2 is reworded to match.
- Connection smoke tests for Oracle, Presto and Spark in containers, and credential-gated tests for Databricks and
  Athena; on 1.x all five workflows run by hand.
- Unlike `main`, Oracle connections are not made read-only: 1.x makes no datasource type read-only.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `sql/execution`: typed-field connections, field checks, the connect limit, sign-in and TLS verification for the five
  types; the structured-URL, default-driver and missing-driver requirements gain these types.

## Impact

- Code: `slayer/core/models.py` (`DatasourceConfig`), `slayer/core/errors.py`, `slayer/core/warnings.py`,
  `slayer/sql/dialects/` (six new dialect modules plus `connection.py` and `ca_files.py`, `_tier2.py` removed,
  `base.py` hooks), `slayer/sql/engine_factory.py`, `slayer/sql/client.py`, a new `slayer/sql/errors.py`,
  `slayer/storage/base.py`, `slayer/usage_reporting/payload.py`.
- Dependencies: new optional `databricks-sqlalchemy`, `databricks-sdk`, `oracledb`, `pyathena`, `pyhive`, `impyla`;
  `pyproject.toml` extras and `poetry.lock`.
- Architecture: `architecture/python.sql.arc42.md` principle 2.
- CI: `integration-oracle.yml`, `integration-presto.yml`, `integration-spark.yml`, `integration-databricks.yml`,
  `integration-athena.yml`, all run by hand; `ci.yml` ignores the three container suites.
- Docs: `docs/configuration/datasources.md`, `docs/database-support.md`.
- `main`: the forward merge of `1.x` brings this change's `tests/fixtures/stored_datasource_1x_tier2.yaml` and
  widens its loading test to every new field (design.md, "Forward merge to `main`").
