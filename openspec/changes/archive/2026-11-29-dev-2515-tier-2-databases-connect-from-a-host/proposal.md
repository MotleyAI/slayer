## Why

A host application cannot connect Databricks, Oracle, Athena, Presto or Spark in a supported way: there
is no driver extra, a datasource built from fields fails with `TypeError("drivername must be a string")`,
and options a driver takes only as connect arguments cannot be set. Each driver's own defaults are also
unsafe for a server that holds many tenants (a 900 s connect retry, the server's AWS identity, an
unverified TLS certificate). Motley's onboarding (DEV-2514) needs these engines connected next.

## What Changes

- Each of the five types gets a driver extra, a default URL scheme and a place in `all`; a missing
  driver names the extra.
- `DatasourceConfig` gains flat optional connection fields: `catalog`, `http_path`, `client_id`,
  `client_secret`, `service_name`, `sid`, `tls`, `ca_certificate`, `region`, `s3_staging_dir`,
  `workgroup`, `transport`, `auth_mechanism`, `connect_timeout`. A datasource of the five types connects
  from fields alone.
- Connection fields are checked when a datasource is saved and when it connects. On the five types a
  missing, conflicting or unread field is refused; on the types shipped before, an unread field warns.
- **BREAKING** A datasource with no `type` and no `connection_string` raises a typed SLayer error
  instead of `TypeError`.
- `athena` becomes its own type, apart from `presto`; its SQL is unchanged.
- **BREAKING** A structured `presto`, `athena`, `databricks`, `spark` or `oracle` datasource no longer
  builds the generic `<type>://user:pass@host:port/db` URL; it builds its driver's URL or is refused.
- Safe settings hold for typed and raw-URL datasources alike: a 30 s connect limit (`connect_timeout`
  overrides); Athena never uses the server's AWS identity; TLS always verifies the certificate and the
  host name, against `ca_certificate` when given; a Presto password travels only over TLS.
- **BREAKING** A raw Athena URL without both keys, and a raw Spark or Presto URL over HTTPS that does
  not verify the server, are refused.
- Databricks signs in with a personal access token or as a Databricks-managed service principal.
- **BREAKING** Every Oracle transaction SLayer opens is read-only.
- Presto ingestion reads column types from `information_schema`.
- Each dialect that carries logic lives in its own file; `_tier2.py` is removed. sql principle 2 is
  reworded to match.
- Connection smoke tests for Oracle, Presto and Spark in containers; credential-gated tests for
  Databricks and Athena, whose workflows run only by hand while they are Tier 2.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `database/execution`: typed-field connections, field checks, the connect limit, sign-in, TLS
  verification and Oracle read-only for the five types; the default-driver, missing-driver and
  read-only requirements gain these types.

## Impact

- Code: `slayer/core/models.py` (`DatasourceConfig`), `slayer/sql/dialects/` (six new modules,
  `_tier2.py` removed, `base.py` hooks), `slayer/database/engine_factory.py` (cache identity),
  `slayer/storage/base.py` (save-time check).
- Dependencies: new optional `databricks-sqlalchemy`, `databricks-sdk`, `oracledb`, `pyathena`,
  `pyhive`, `impyla`; `pyproject.toml` extras and `poetry.lock`.
- Architecture: `architecture/python.sql.arc42.md` principle 2.
- CI: `integration-oracle.yml`, `integration-presto.yml`, `integration-spark.yml`,
  `integration-databricks.yml`, `integration-athena.yml`.
- Docs: `docs/configuration/datasources.md`, `docs/database-support.md`.
- Follow-ups outside this change: DEV-2516 (MotherDuck), DEV-2518 and DEV-2519 (function library),
  DEV-2178 (Tier-1 connect limits), a 1.x backport.
