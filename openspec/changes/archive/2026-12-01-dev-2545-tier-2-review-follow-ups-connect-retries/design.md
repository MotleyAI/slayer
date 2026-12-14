## Context

The PR targets `1.x`; the branch was re-pointed at `origin/1.x` (`c31edf674`, which contains the Tier-2
backport). 2.0 gets the same change through a separate PR.

Structural cause shared by the items: a rule about Tier-2 connections lives in two places that must agree
by hand.

- The statement retry loops (`client.py`: `_retry_with_backoff`, `_execute_with_retry_sync`) catch
  SQLAlchemy's `OperationalError` and read its message. The connect-failure listener
  (`engine_factory._attach_connect_failure_listener`) replaces that error with `DatabaseUnavailable`
  first, so the loops never see it. The listener's own message contains "could not connect", one of the
  loop's transient signals, so matching on text cannot tell a refusal from a timeout.
- `DuckdbDialect.build_connection_url` and `SqliteDialect.build_connection_url` are the same line,
  `f"{type}:///{database}"`, formatting an unset field as `None`.
- `SqlDialect.check_connection_fields` returns before its unread-field check when a `connection_string`
  is set, so the URL form and the field form of one datasource apply different rules.
- `_cache_key` guards secrets leg by leg and leaves the URL leg in clear text.

Principles of `architecture/python.sql.arc42.md` that bind this change: 2 (dialect quirks only in
`dialects/`: the Oracle session statement, the Presto qualifier and the in-memory rule live there), 9
(fail closed: the `ca_certificate` refusal, the missing Oracle schema), 13, 14 and 15 (untouched: one
execution door, one engine owner, one driver per client). No arc42 or model edit is needed.

Probed on 1.x while planning:

- `oracledb` thin against a listener that accepts and never answers (the existing `silent_server`
  fixture) hangs past 15 s with `tcp_connect_timeout=3`. Against a `127.0.0.1` listener with
  `listen(0)` whose queue is pre-filled by four non-blocking connects, it fails in 3.01 s with
  `DPY-6005 … timed out`.
- Oracle Free 23 (`gvenzl/oracle-free:23-slim-faststart`): `ALTER SESSION SET CURRENT_SCHEMA = <name>`
  fails with `ORA-01435: user does not exist` for a missing schema, unquoted or quoted; unquoted
  `system` gives `SYSTEM`; quoted `"system"` fails. After the statement SQLAlchemy's
  `inspector.default_schema_name` still says the user's schema while
  `SYS_CONTEXT('USERENV','CURRENT_SCHEMA')` says the new one.
- A `sqlite` datasource with no `database` creates a file named `None`, as `duckdb` does.

## Goals / Non-Goals

**Goals:**

- Each of the seven items of DEV-2545 fixed or pinned in `sql/execution` on 1.x.
- Each rule stated once: one retry decision, one no-database rule, one field check for both datasource
  forms, one Presto-family type lookup.

**Non-Goals:**

- A DuckDB statement that changes the database being rolled back by the default client: DEV-2550.
- Bounding the Oracle handshake of a server that accepts a connection and never answers. The docs keep
  saying it is not bounded.
- How in-memory DuckDB datasources are isolated from one another: `database: ":memory:"` behaves as it
  does today, and an unset `database` now behaves the same.
- Retrying metadata reads or pings on any type.
- Carrying the change to 2.0.

## Decisions

1. **The PR base is `1.x`; 2.0 follows in a separate PR.** The issue said `main` first. Options: `main`
   first then backport; 1.x first. Taken: 1.x first. `(user)`
2. **The branch was re-pointed at `origin/1.x`.** It was cut from `main`, had no commits of its own and
   was not on the remote. `(default)`
3. **Connect retries: retry inside the connect limit.** Options: (A) retry transient connect failures
   with the connect limit as the deadline for starting a retry, a timed-out attempt never retried; (B)
   one attempt, pinned in the spec. Taken: A, so the five types behave like the others and "fails within
   its connect limit" stays true for a server that does not answer. Accepted worst case: a server that
   refuses and then stops answering takes the retry wait plus one limit. `(user)`
4. **One retry decision, on the typed failure.** The sync and async loops share one function that
   decides retry-or-raise, so the listener and the loops cannot disagree. `(default)`
5. **The typed failure says how the connection failed.** The listener creates `DatabaseUnavailable` with
   a structured reason (failed to connect / did not answer in time) and the connect limit, chained from
   the driver's error; the retry decision reads those, never the message. A `DatabaseUnavailable` raised
   anywhere else carries no reason and is not retried on that ground. `(codex)`
6. **The retry loop's clock and sleep are injectable**, so the deadline cases are tested without
   sleeping: a wait ending exactly at the limit, just after it, a first attempt that used the whole
   limit, cancellation during the wait, and no `db.retry` event when no attempt follows. `(codex)`
7. **Oracle `schema_name`: support it.** Options: (A) read it and set each connection's current schema;
   (B) narrow the spec and docs to four types. Taken: A; a read-only user, the setup the docs
   recommend, normally does not own the tables it reads. `(user)`
8. **Oracle identifier rule and URL form.** A plain identifier is sent unquoted (Oracle upper-cases it),
   anything else as one quoted identifier, built as an identifier and never spliced as text; the schema
   applies with a `connection_string` too, since an Oracle URL cannot carry one. Offered as defaults
   with decision 7 and accepted. `(user)`
9. **Oracle's default schema is read live.** `OracleDialect` overrides `reflect_default_schema` to read
   `SYS_CONTEXT('USERENV','CURRENT_SCHEMA')` on the connection, because SQLAlchemy caches the default
   before the session statement runs (probed). `(codex)`
10. **A missing Oracle schema needs no separate existence check.** Codex claimed Oracle accepts a
    nonexistent schema in `ALTER SESSION SET CURRENT_SCHEMA`. Probed on Oracle Free 23: it fails with
    `ORA-01435`. The statement's own failure is turned into the typed error. `rejected (codex)`
11. **`ca_certificate` on a Databricks or Athena `connection_string` datasource: refuse.** Options: (A)
    refuse, as the field form already does; (B) warn at save; (C) keep ignoring it and fix the docs.
    Taken: A. `(user)`
12. **The refusal is the base check's, not per dialect.** `SqlDialect.check_connection_fields` refuses a
    set `ca_certificate` the type does not read before it returns for a `connection_string`. Codex
    proposed dialect-level checks; one base rule keeps the two forms from drifting. Its test matrix is
    taken: field form and URL form, each at save and at connect, for both types, asserting the same
    `DatasourceFieldError.fields` and that no engine is built. `(codex)`
13. **The silent Oracle test uses a full-accept-queue local listener.** Options: (A) a new local fixture
    whose accept queue is full; (B) bound the Oracle handshake and use `silent_server`; (C) keep
    `10.255.255.1`. The issue's literal fixture hangs (probed). Taken: A, skipped off Linux, both time
    bounds kept. `(user)`
14. **The no-database rule covers SQLite as well as DuckDB.** An extension of the issue: SQLite has the
    same defect from the same line. Options: both in one rule; DuckDB only. Taken: both. `(user)`
15. **The DuckDB rollback defect is filed as DEV-2550 and not fixed here.** Options: file; fix here; do
    nothing. Taken: file. `(user)`
16. **The cache key holds a digest of the whole URL.** Options: the whole URL; the password only (misses
    secrets in query parameters); narrow the spec (gives up a stated guarantee). Taken: the whole URL.
    `(default)`
17. **Cache-key tests cover every leg.** Beyond the approved one-line flip: `repr(key)` and each tuple
    member hold no password from the URL authority, no percent-encoded password, no query-parameter
    token, no `client_secret`, no `ca_certificate`; equal URLs give equal keys and different URLs
    different ones. `(codex)`
18. **The Presto lookup is fixed for the Presto family only.** `PrestoFamilyDialect` qualifies
    `information_schema.columns` with the table's catalog (Presto, Athena, Trino's fallback). Other
    databases keep the base query: a catalog-qualified `information_schema` is not valid there.
    `(default)`
19. **`tests/test_engine_factory.py::test_loggable_key_hides_the_connection_string` is aligned.** Its
    precondition `assert secret in key[0]` becomes the opposite; the rest of the test stays. `(user)`
20. **In-memory DuckDB isolation between datasources is left as it is.** Not in the issue. `(default)`

## Existing tests aligned with this plan

- `tests/test_engine_factory.py::test_loggable_key_hides_the_connection_string`: the precondition line
  only (decision 19).
- `tests/test_tier2_typed_connections.py::test_a_silent_oracle_host_fails_within_the_limit`: the host
  and port come from the new fixture; assertions unchanged (decision 13).

Any other existing test that turns out to pin a shape this plan changes needs the user's approval
before it is touched.

## Risks / Trade-offs

- A hard refusal on the five types (wrong port, server down) reports about 3 s later than today. →
  Accepted with decision 3; it is what every other type does.
- A stored Databricks or Athena datasource with a `connection_string` and a `ca_certificate` stops
  connecting. → The field did nothing; the error names it; the docs say which types read it.
- A SQLite datasource relying on the accidental file `None` gets an empty in-memory database. →
  Unintended use; stated in the docs' DuckDB/SQLite text.
- The Oracle session statement runs on every checkout. → One round trip; it is the existing hook's
  timing, which keeps a changed session from leaking between uses.
- The full-accept-queue fixture depends on Linux dropping connection attempts. → Skipped elsewhere; CI
  is Linux.
- The Oracle and cross-catalog Presto scenarios need live servers. → Unit tests pin the emitted
  statements; the live checks sit in the existing integration files, run locally through Docker and in
  CI by manual dispatch only.
