## Context

See proposal.md for motivation. The typed-field mechanism this builds on is DEV-2515's: a dialect
declares `connection_fields`, checks them in `check_connection_fields`, builds its URL in
`build_connection_url` and, where the driver needs arguments a URL cannot carry, its engine in
`build_engine` (`athena.py`, `oracle.py`). A datasource's dialect is chosen by its `type`, never by its
driver, so a type can pair DuckDB SQL with a PostgreSQL driver.

Principles that bind this change:

- sql §3.2: every MotherDuck quirk lives in one file under `dialects/`; no `if dialect == …` elsewhere.
- sql §3.9: fail closed, with typed errors.
- database §3.3: `create_engine` runs only in the factory and the dialects' build hooks.
- database §3.4: one driver per client (psycopg, sync and bridged async alike).
- database §3.5: session state once per connection; a backend with no session-level read-only mode
  starts each transaction read-only.
- database §3.7: read-only datasources.
- system §3.4 (SQL built as AST) and §3.5 (async-first; this type's sync engine is bridged, as Athena's
  and Oracle's are).

No arc42 or model edit is needed.

### Probe results (live, 2026-12-08, MotherDuck `eu-central-1`, free Lite plan)

The endpoint reports `PostgreSQL 18.2 on MotherDuck running DuckDB v2.0.1`. Locally: duckdb 1.5.2,
duckdb_engine 0.17.0, psycopg 3.3.3 (binary, libpq 18), SQLAlchemy 2.0.

Postgres endpoint, psycopg:

| Check | Result |
| -- | -- |
| Connect, DDL, join + aggregate | works |
| `duckdb_columns()`, `duckdb_constraints()`, `duckdb_indexes()`, `duckdb_tables()`, column comments | work; PK and FK returned |
| Primary and foreign keys | enforced (`Constraint Error`) |
| SaaS mode | always on: `read_csv` of a local file, `ATTACH` of a file, `INSTALL`, `CREATE TEMP TABLE` refused; `current_setting('motherduck_saas_mode')` is `pgendpoint` |
| Not a token | `FATAL:  invalid username/password` |
| Well-formed token the server rejects | `FATAL:  could not connect to database: … Your request is not authenticated. Please check your MotherDuck token.` |
| Missing database | `FATAL:  could not connect to database: … no database/share named "…" found` |
| `sslmode=disable` | `FATAL:  SSL is required` |
| `sslmode=verify-full`, `sslrootcert=system` | fails `certificate verify failed` with the binary wheel |
| `sslmode=verify-full`, `sslrootcert=<ssl.get_default_verify_paths().cafile>` | works |
| `sslmode=verify-full`, no `sslrootcert` | fails: `~/.postgresql/root.crt` does not exist |
| Endpoint named by IP with `verify-full` | fails: certificate does not match host name |
| SQLAlchemy `postgresql+psycopg`, default | fails at first connect: `Explicit rollback() forbidden within a Transaction context` |
| SQLAlchemy `postgresql+psycopg`, `use_native_hstore=False` | works, sync and async; `server_version_info` is `(18, 2)` |
| SQLAlchemy `postgresql+psycopg2` | works |
| SQLAlchemy `postgresql+asyncpg` | first statement works, second fails: `unrecognized configuration parameter "jit"` |
| `SET statement_timeout = 2000` | accepted, not enforced |
| `options=-c statement_timeout=2000` | accepted |
| Driver cancel (`Connection.cancel()`) of a running statement | `QueryCanceled`, sqlstate 57014, within 0.5 s; connection usable after |
| `BEGIN TRANSACTION READ ONLY`, `START TRANSACTION READ ONLY` | work; a write fails `Cannot write to database … transaction is launched in read-only mode` |
| `SET TRANSACTION READ ONLY` | parser error |
| `SET default_transaction_read_only`, `SET access_mode`, either as a startup option | refused (`not allowed` / `option is not allowed`) |
| psycopg `read_only = True` with autocommit off | writes refused |
| psycopg `read_only = True` with autocommit on | **a write succeeds**: read-only holds only inside a transaction |
| `USE <db>.<schema>` | works; `current_schema()` follows |
| `options=-c search_path=…` | refused; `options=-c schema=…` hangs until the connect timeout |
| `connect_timeout=5` to an unroutable address | fails after 5.0 s |
| Result type codes | Postgres OIDs (`int8` 20, `numeric` 1700, `timestamp` 1114, `timestamptz` 1184, `int4[]` 1007, `bool` 16, `text` 25); a struct has an OID outside the standard range (17001) |
| `EXPLAIN ANALYZE` | works |
| Other databases of the account (`my_db`, `sample_data`) | visible; three-part names work; `options=--attach_mode=single` narrows to one |
| A literal `%` through raw SQLAlchemy `exec_driver_sql` | read as a placeholder by psycopg; the client's verbatim door must be what sends SQL |

In-process `md:` (the route not taken):

| Check | Result |
| -- | -- |
| `duckdb:///md:db?saas_mode=true` | `duckdb_engine` refuses the option |
| SaaS mode through `config={"motherduck_saas_mode": True}` | works; local files, `ATTACH`, `INSTALL` refused |
| Same database name, another token or another setting, same process | `Can't open a connection to same database file with a different configuration than existing connections` |
| Same database name and token, SaaS setting left out | silently reuses the first instance |
| First connect | downloads `motherduck.duckdb_extension` into `~/.duckdb` and loads it |

## Goals / Non-Goals

**Goals:**

- One supported route, safe in a process that holds many tenants, with the reason the other was not
  taken.
- The route connects from typed fields, ingests one schema and runs a query, live.
- A wrong token fails cleanly.

**Non-Goals:**

- A 1.x backport (decision 5).
- SaaS mode, or any change, for `md:` names on a `duckdb` datasource.
- The full DuckDB function suite against the endpoint. The endpoint runs DuckDB 2.0.1 while SLayer's
  DuckDB emission is tested on 1.x; DEV-2482 covers DuckDB 2.0.
- Tier 1 for MotherDuck (decision 13).
- An `attach_mode` setting (decision 8).
- An async engine for the type (decision 10).
- Read-scaling tokens and service accounts as distinct sign-ins: a token is a token.
- Cancelling a statement at the server when its caller stops waiting (decision 16).

## Approach

- **`MotherDuckDialect(DuckdbDialect)`** in `slayer/sql/dialects/motherduck.py`, registered for the type
  `motherduck`. It inherits every emission and reflection hook and replaces the connection ones:
  - facts: `url_scheme = "postgresql+psycopg"`, `install_extra = "postgres"`,
    `supported_drivers = {"psycopg"}`, `sa_backend_names` empty (the `postgresql` backend stays
    `PostgresDialect`'s; the registry refuses a duplicate), psycopg's `extra_drivers` and
    `refused_loops` entries as `PostgresDialect` declares them;
  - `connection_fields`, `check_connection_fields` (requires `region`, `password`, `database`;
    `ca_certificate` needs no `tls`; the URL rules of the spec), `build_connection_url`,
    `connect_limit`, `credentials_rejected`;
  - `build_engine`: `create_engine(url, use_native_hstore=False, …)` through
    `connection_policy.engine_kwargs`, wrapped in `ca_files.built_with_ca`; connect arguments
    `sslmode=verify-full`, `sslrootcert`, `connect_timeout`;
  - `apply_session_overrides`: `USE <database>.<schema_name>`, built as AST;
  - `describe_cursor_column`: `describe_pg_cursor_column`;
  - read-only: `read_only_engine_args` returns the `postgresql_readonly` execution option, and the
    type's `transaction_mode` is `"driver"`, never `PostgresDialect`'s `"driver_autocommit"` (see the
    probe row in bold); `read_only_transaction_sql` is the `START TRANSACTION READ ONLY` form the probe
    guard needs, since `SET TRANSACTION READ ONLY` does not parse there;
  - DuckDB's local-file hooks are switched off: `local_database` (always elsewhere),
    `missing_database_error` (never), and the file `read_only` connect argument.
  - kept from DuckDB on probe evidence: `enforces_unique_keys`, `explain_prefix`.
- **Client-side timeout** in `slayer/database/client.py`, selected by a dialect fact (no dialect name
  in the client): a per-call timer armed when the statement is sent and disarmed before the
  connection is released; on firing it cancels through the DBAPI connection. The driver's cancel
  error becomes a new non-retryable `SqlClientError` subclass in `slayer/database/errors.py`, kept out
  of the retry loop's retryable set. A cancel unacknowledged within the connect limit invalidates the
  connection. The timer belongs to the worker running the statement, so it outlives a caller that
  stopped waiting.

## Decisions

1. **Route: the Postgres endpoint, as a new type `motherduck`.** Weighed against in-process `md:` with
   SaaS mode always set. In-process fails the issue's bar: same-named databases of two tenants collide
   in one process; a native extension is downloaded and loaded into the multi-tenant process; hybrid
   execution spends the server's CPU and memory; and it breaks when MotherDuck's accepted client window
   passes SLayer's DuckDB pin (DEV-2482). The endpoint has no shared instance, imposes SaaS mode
   server-side, and needs no DuckDB client. `(default)`
2. **`md:` names on a `duckdb` datasource stay unchanged**, documented as the local, single-user
   route. Refusing them or forcing SaaS mode would break local use; a host that lets tenants choose
   type `duckdb` already exposes local files with or without `md:`. `(default)`
3. **Statement timeout by client-side driver cancel.** Options: no timeout, as on `duckdb`; no
   timeout plus a `statement_timeout_skipped` warning on every query; the client cancels. Taken: the
   client cancels, so a runaway statement stops spending a metered account. `(user)`
4. **CI: nightly on `main` and by hand; a PR that touches the route gets a by-hand run on its branch;
   no automatic PR trigger for now.** Options: path-gated on PRs like Snowflake; nightly and by hand;
   by hand only. The secret `SLAYER_MOTHERDUCK_TOKEN` is the user's to add; the job skips without it.
   `(user)`
5. **`main` only, no 1.x backport.** Motley moves to 2.x soon. `(user)`
6. **Probed against a live account.** The token was created through the user's browser and lives in
   `~/.config/motherduck/token` (expires 2027-01-07); the database `slayer_probe` (schema `shop`, tables
   `customers` and `orders`, a primary key each and a foreign key, three rows each, a comment on
   `orders.amount`) was created for the probes and is kept for the smoke test. `(user)`
7. **`region`, `password` and `database` required; the host derived from the region.** A
   `connection_string` covers any other host. `(default)`
8. **No `attach_mode`.** The connection sees what the token sees, as the endpoint does by default;
   narrowing it would remove cross-database references that work. `(default)`
9. **`schema_name` set per connection with `USE`.** The endpoint refuses `search_path` as a startup
   option. `(default)`
10. **A sync engine built in the dialect's hook.** psycopg needs `use_native_hstore=False`, which only
    the build hook can pass; async calls bridge onto it. `(default)`
11. **The trust store is the host's default CA file.** `sslrootcert=system` fails verification with
    the binary psycopg wheel. `(default)`
12. **A smoke-level live test**, as the issue's done-when states. `(default)`
13. **MotherDuck is Tier 2 for now.** Its SQL is the DuckDB dialect's, but that emission is tested on
    DuckDB 1.x while the endpoint runs 2.0.1; `docs/database-support.md` lists it under Tier 2 and says
    that the page's statements about what every Tier-2 database refuses do not describe it. `(user)`
14. **One timer per call, disarmed before the connection is released; the connection is discarded
    when it is unclear that the cancel landed.** `(codex)`
15. **The timeout error is its own non-retryable error; a timed-out statement is sent once.** The
    driver's cancel error is otherwise retryable. `(codex)`
16. **Caller cancellation is left as specified for every type; the timer still bounds an abandoned
    statement.** Codex proposed also cancelling at the server when the caller stops waiting; narrowed
    with the user. A test pins that the abandoned statement is cancelled at its timeout. `(codex)`
17. **`ca_certificate` needs no `tls` on this type, and `tls` is an unread field.** The shared check
    requires `tls: true` with `ca_certificate`. `(codex)`
18. **The type probe's read-only guard is the type's own**, and every statement runs in a transaction
    begun read-only, never in driver autocommit. `(codex)`, with the probe rows above.
19. **The inherited DuckDB hooks are overridden explicitly** (listed under Approach); key enforcement
    and `EXPLAIN ANALYZE` are kept on probe evidence. `(codex)`
20. **The type declares no SQLAlchemy backend name**; tests pin what the callers that choose a dialect
    by backend name answer for it. `(codex)`
21. **`connect_timeout` is rounded up to a whole second, minimum 2**: libpq takes whole seconds and
    floors at 2. `(codex)`
22. **A host with no default CA file is refused, naming `ca_certificate`.** `(codex)`
23. **The type-enumerating test tables that need the new type are named in tasks.md.** `(codex)`
24. **The timeout change is a requirement with its own scenarios**, in the delta spec. `(codex)`

## Risks / Trade-offs

- [The endpoint is early-stage and MotherDuck may change it] → the nightly run notices within a day.
- [SLayer's DuckDB emission meets DuckDB 2.0.1 only through the smoke test] → Tier 2; DEV-2482.
- [Per-transaction read-only adds a transaction start and end to each statement] → the spec allows it
  for this type, as for Oracle before 23ai; "A warm statement costs one request" binds Tier 1 only.
- [The secret token expires or is revoked] → the nightly job fails on a wrong token instead of
  skipping, since the secret is set; a service-account token without expiry avoids it.
- [`ssl.get_default_verify_paths().cafile` is absent in a slim container] → typed refusal naming
  `ca_certificate` (decision 22).
