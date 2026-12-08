## Context

See proposal.md for motivation. Checked on `origin/main` at `978205880` (2.1.0).

URL building is split. `DatasourceConfig._unpinned_connection_string` holds type branches for sqlite,
duckdb and SQL Server plus a generic fallback; Snowflake and BigQuery build theirs in the dialect's
`build_connection_url`. A dialect with nothing in either place fails late with an untyped `TypeError`.
That is the structural cause of the reported symptom, and it strains sql principle 2 ("no
`if dialect == …` outside `dialects/`").

Principles that bind this change:

- sql 2 (dialect quirks live only in `dialects/`), reworded below.
- sql 9 and system 11: fail closed, fail at save.
- database 3: `create_engine` only in the factory and the dialects' build hooks; one engine owner.
- database 4: one driver per client; no URL rewritten to another driver.
- database 5 (one request per statement), reworded below for Oracle.
- database 7: read-only wherever the backend is live-tested and allows it.
- system 6: Pydantic only.

Probes run while planning, against live containers on SQLAlchemy 2.0.58:

| Route | Result |
| -- | -- |
| PrestoDB via the `trino` client 0.340 | fails: `HttpError 400: User must be set` |
| PrestoDB via `pyhive[presto]` 0.7.0 | connects; `varchar(n)` columns reflect as `NullType` |
| Spark 3.5.3 Thrift via `pyhive[hive_pure_sasl]` 0.7.0 | connects; `get_table_names` returns the namespace |
| Spark 3.5.3 Thrift via `impyla` 0.24.0, `auth_mechanism=PLAIN` | connects; tables and column types correct |
| Spark 3.5.3 Thrift via `impyla`, `NOSASL` against a default server | fails: `TTransportException` |
| Oracle 23.26 via `oracledb` 26.2 thin | `SET TRANSACTION READ ONLY` → writes fail `ORA-01456`; `ALTER SESSION SET READ_ONLY = TRUE` → writes fail `ORA-28193`; `tcp_connect_timeout=3` on a silent address fails in 3.0 s (`DPY-6005`) |

Driver facts read from the installed packages: `databricks-sql-connector` 4.10 defaults
`_retry_stop_after_attempts_duration` to 900 s and takes `credentials_provider`; `databricks-sqlalchemy`
2.0.10 reads only `http_path`, `catalog`, `schema` from the URL; impyla's `verify_cert` defaults to
`False` and one switch sets both `check_hostname` and `CERT_REQUIRED`, its `ca_cert` is a file path, and
its options are Python-typed (a URL query value is a string); PyHive's `check_hostname` and `ssl_cert`
both default to off.

## Goals / Non-Goals

**Goals:**

- Every dialect owns its connection: URL, the fields it reads, their check, its engine. `core.models`
  holds no type branch.
- One check hook, called at save and at connect, so the two cannot disagree.
- Safe settings decided in one place per dialect, for typed and raw-URL datasources alike.

**Non-Goals:**

- Databricks and Athena are not run against a live server; no environment exists for them. Their driver
  error texts for a wrong secret, a stopped warehouse and an absent key stay unrecorded.
- Kerberos for Spark and Presto; Athena temporary credentials and assumed roles; Databricks service
  principals managed in Microsoft Entra ID.
- A generic `connect_args` field.
- A server that accepts the TCP connection and then never answers the Oracle handshake: `oracledb` thin has no
  setting that bounds it (`tcp_connect_timeout` and `CONNECT_TIMEOUT` both wait indefinitely).
- MotherDuck (DEV-2516); the function library (DEV-2518, DEV-2519); Redshift's connection (DEV-2228);
  connect limits for the Tier-1 types (DEV-2178, which makes them read `connect_timeout`).
- The 1.x backport, which is its own issue.

## Decisions

1. **Scope: the five engines here, MotherDuck split out.** Options: everything in one PR; only the three
   container-testable engines; five without MotherDuck. Taken: the last. The five are one problem and
   the mechanism should be forced through all five shapes; MotherDuck is a routing choice with its own
   unknowns. `(user)`
2. **Flat optional fields with a per-dialect declaration.** Options: flat fields; one nested model per
   engine; a generic options mapping. Taken: flat, the shape Snowflake and BigQuery already have, with
   each dialect declaring what it reads and requires. An unread field is refused on the five types and
   warns on the types shipped before. `(user)`
3. **`main` first, a 1.x backport as its own issue.** Options: `main` only; `main` then backport; 1.x
   first. The fields must store identically on both lines. `(user)`
4. **Presto driver: PyHive.** It is the only SQLAlchemy dialect on PyPI that reaches PrestoDB;
   `presto-python-client` ships none and the `trino` client fails. Its `varchar(n)` reflection is
   sidestepped by the existing `information_schema` column path. `(default)`
5. **Spark driver: impyla, not PyHive.** impyla ingests a Spark schema as shipped and is maintained;
   PyHive would make SLayer carry Spark reflection on a driver with no release since 2023. `(user)`
6. **No generic `connect_args`.** Options: none; a mapping with a denylist; a mapping with an allowlist.
   With none, every option reaching a driver is one SLayer named, typed and can refuse. `(user)`
7. **Safe settings hold for raw URLs too.** Options: enforce on both forms; typed route only; fill gaps
   but never refuse. Taken: enforce. A raw URL that does not verify TLS, or an Athena URL without keys,
   is refused. `(user)`
8. **No switch turns TLS verification off.** Follows from 7. `(default)`
9. **A private CA is PEM text in the datasource.** Options: PEM text; a path on the host; both. A hosted
   form can only supply text, and no tenant value then names a server file. `(user)`
10. **sql principle 2 reworded.** `(user, approved wording)`:

    > **Dialect quirks live only in `dialects/`** — one file per dialect that carries logic, one
    > data-shaped table for those that carry none, and one for the Ossie document dialect; everything
    > not explicitly overridden goes through sqlglot transpilation. No `if dialect == …` outside
    > `dialects/`. [review]

11. **Redshift moves to `redshift.py`; `_tier2.py` is removed.** Redshift carries two emission methods,
    so under 10 it is a dialect with logic. `TIER2_LIBRARY` moves beside the portable library.
    `(default)`, delegated by the user.
12. **The function library is unchanged.** Options: unchanged; widen Spark and Oracle; widen all three.
    A translation nobody ran replaces a refusal with a possibly wrong answer. DEV-2518 and DEV-2519
    filed. `(user)`
13. **Oracle is read-only**, per database principle 7. Options: here; or narrow the principle to Tier 1.
    `(user)`
14. **Oracle's mechanism: session-level where the server has it, per-transaction where it does not.**
    Options: that; per-transaction everywhere; session-level only. Session-level
    (`ALTER SESSION SET READ_ONLY = TRUE`) exists from 23ai and costs nothing per statement; on 12.1
    to 21 each transaction starts `SET TRANSACTION READ ONLY`, one extra request. Database principle 5
    gains a clause. `(user, approved wording)`:

    > … a datasource marked as reached through a transaction-mode pooler keeps its timeout
    > transaction-local instead, and a backend with no session-level read-only mode starts each
    > transaction read-only. [enforced: test:tests/test_law_one_request_per_statement.py]

15. **One 30 s connect limit for both waits; `connect_timeout` overrides.** Options: one limit; 300 s
    for a starting Databricks warehouse. A fast, explained failure is the better default for a server
    and an agent. `(user)`
16. **Databricks and Athena ship with workflows that run only by hand.** Tier 2 has no
    environments; CI triggers come when an engine moves to Tier 1. `(user)`
17. **Kerberos, Athena roles and session tokens, and Entra ID principals stay out.** `(user)`
18. **Every dialect builds its own URL; `core.models` loses its type branches.** The structural fix for
    the reported `TypeError`. The base dialect keeps the generic `<type>://…` form for a type that
    declares no fields, so an unregistered type behaves as today. `(default)`
19. **`schema_name` is the default namespace on all five.** Athena's and Spark's "database" maps to it,
    so the three-level naming is the same everywhere. `(default)`
20. **Presto requires `username`.** PyHive otherwise sends the server's operating-system user.
    `(default)`
21. **Spark's default `auth_mechanism` is `plain`.** A default Spark Thrift server (`NONE`
    authentication) speaks SASL PLAIN; `nosasl` fails against it. `(default)`
22. **The spec attaches to `database/execution`.** No new capability. `(default)`
23. **Tier 2 docs wording:** "code-covered; Oracle, Presto and Spark also have a connection smoke
    test". `(default)`
24. **The CA file lives with its engine object, not until `dispose()`.** `database/execution` already
    says an engine used after its disposal still executes statements. Created atomically, mode `0600`,
    removed when the engine is finalised, when a build fails or loses a cache race; engines with the
    same PEM may share one file. `(codex)`
25. **Two check modes.** With no `connection_string`, the typed-field rules; with one, only the safety
    refusals. `(codex)`
26. **Every build-time value not in the URL joins the engine cache identity.** `(codex)`
27. **The connect limit's meaning is fixed per driver:** establishing a connection and each single HTTP
    exchange, not a statement's run time. Databricks `_socket_timeout` and
    `_retry_stop_after_attempts_duration`; Oracle `tcp_connect_timeout`; impyla `timeout`; PyHive
    `requests_kwargs` timeout; PyAthena botocore connect and read timeouts with retries capped.
    `(codex)`
28. **Oracle implements `begins_read_only`.** Declaring `read_only_transaction_sql` installs nothing.
    `(codex)`
29. **New fields default to `None`; the dialect applies its defaults.** A defaulted `tls: False` would
    read as "set" on every shipped type. `(codex)`
30. **One check hook for save and connect; warnings at save only.** `(codex)`
31. **`ca_certificate` is hidden from repr; errors name fields, never values.** `(codex)`
32. **Packaging is part of the change:** extras, `all`, `poetry.lock`, and a metadata test. `(codex)`
33. **Spark's driver facts:** `impala` is the scheme and the bundled driver, and the only one a
    `connection_string` may name: PyHive's Hive dialect takes no connect limit and no CA file. `(user)`
34. **Athena overrides every connection and driver fact** it would inherit from Presto. `(codex)`
35. **TLS refusal is defined per driver:** omission is refused where the driver defaults to off (PyHive,
    impyla) and accepted where it verifies by default (`oracledb`, Databricks). `(codex)`
36. **The read-only matrix lists all five types.** `(codex)`
37. **Presto's smoke test covers `varchar(n)`, a decimal and an array column.** `(codex)`
38. rejected `(codex)`: move Athena keys out of the URL. Every dialect keeps its password in the URL and
    SQLAlchemy masks it; one engine doing otherwise makes two conventions.
39. rejected `(codex)`: bump the `DatasourceConfig` version. `transaction_pooler` and `time_zone` were
    added with no bump; versions 3 and 4 were both granularity renames.
40. rejected `(codex)`: leave Redshift in the table. See 11.
41. rejected `(codex)`: replace the skipping workflows with mocked contract tests. The unit tests
    already are those, and the issue asks for the workflows.

### Existing tests aligned with this plan `(user)`

- `tests/test_dialect_driver_facts.py`: the driver-facts rows for `presto`, `athena`, `databricks`,
  `spark`, `oracle` take each type's scheme, default driver and extra; the five generic-URL rows leave
  `test_structured_url_unchanged`; `test_structured_url_without_type_still_raises` expects the typed
  error.
- `tests/test_read_only_engine_build.py`: the Athena URL gains both keys; an `impala://` row joins the
  raw `hive://` Spark row; Oracle gains its read-only start and leaves the "no read-only mode" group.
- `tests/test_missing_driver.py`, `tests/dialects/test_default_tier2.py`,
  `tests/dialects/test_registry.py`, `tests/dialects/test_trino.py`, `tests/dialects/test_base.py`,
  `tests/dialects/test_count_distinct_approx.py`, `tests/dialects/test_dev1817_dialect_refactor_lock.py`,
  `tests/dialects/test_dev2000_zone_emission.py`, `tests/dialects/test_bigquery.py`: imports follow the
  classes; `athena` resolves to its own dialect; the five expect their extra in the hint.
- `tests/fixtures/vocabulary_identifier_allowlist.yaml`, `tests/shard_durations.json`: entries naming
  `_tier2` or `test_default_tier2` follow a rename.

## Risks / Trade-offs

- [Databricks and Athena merge unrun] → unit tests pin every argument SLayer passes; their
  workflows get CI triggers when the engine moves to Tier 1.
- [A raw URL that skipped verification stops connecting] → the refusal names `tls` and
  `ca_certificate`; these engines were never listed as supported.
- [impyla's dialect is written for Impala] → the Spark smoke test catches an Impala-only change.
- [PyHive is unmaintained] → Presto only; reflection does not depend on it.
- [Oracle before 23ai pays a request per transaction and reads a snapshot] → both paths run live
  (`gvenzl/oracle-free:23`, `gvenzl/oracle-xe:21`).
- [Classic Databricks warehouses fail the first connect after auto-stop] → the error names
  `connect_timeout`; documented.
- [The new extras narrow the supported Python or SQLAlchemy range] → pin lower bounds found here
  (`databricks-sqlalchemy` 2.0.10, `oracledb` 26.2, `pyathena` 4.3, `pyhive` 0.7, `impyla` 0.24); add a
  Python marker where a driver lacks a wheel, as `sqlalchemy-bigquery` has.

## Migration Plan

Additive in storage: no version bump, no migration. A structured datasource of the five types that
relied on the generic `<type>://` URL must set its type's fields or a `connection_string`. The 1.x
backport follows this change and must store the same field names and values.
