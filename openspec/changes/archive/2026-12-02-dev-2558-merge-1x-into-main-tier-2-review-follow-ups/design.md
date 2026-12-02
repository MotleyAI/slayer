## Context

See proposal.md. The source is the archived DEV-2545 change on `1.x`
(`openspec/changes/archive/2026-12-01-dev-2545-tier-2-review-follow-ups-connect-retries/`; on `main` once merged), whose
design names the structural cause: each rule lived in two places that had to agree by hand. Here each becomes one
rule: one retry decision for both loops, made on the typed failure; one URL rule for a file database with no
`database`; one field check for both datasource forms; one Presto-family catalog lookup; one in-memory reader.
Earlier merges of this kind: DEV-2379, DEV-2469, DEV-2471, DEV-2549.

Facts measured at planning (`origin/main` `7bf6efa72`, `origin/1.x` `d2dedcf16`):

- `git merge-tree --write-tree --name-only origin/main origin/1.x` conflicts in 13 content paths:
  `docs/configuration/datasources.md`, `docs/reference/opentelemetry.md`, `pyproject.toml`,
  `slayer/sql/{client,engine_factory,errors}.py`, `slayer/sql/dialects/{duckdb,oracle,sqlite,trino}.py`,
  `tests/integration/test_integration_{oracle,presto}.py`, `tests/test_tier2_typed_connections.py`.
- Git's rename detection auto-merges 1.x's `sql/execution` delta into `main`'s
  `openspec/specs/database/execution/spec.md`.
- `main`'s text of the five requirements DEV-2545 modifies equals 1.x's text before DEV-2545.
- On `main`, two in-memory DuckDB datasources share one engine and one database, and a `duckdb` or `sqlite`
  datasource with no `database` builds `…:///None` and is refused as a missing file `'None'` (probe).
- The model has `database -> sql` and no `sql -> database`: no dialect may import `slayer.database`.
- `_attach_read_only_listeners` registers its `connect` listener with `insert=True`, so on Oracle 23ai the session
  turns read-only before `ALTER SESSION SET CURRENT_SCHEMA` runs. Probe on `gvenzl/oracle-free:23-slim-faststart`:
  in either order the current schema is set and DDL is refused (`ORA-28193`); a missing schema under a read-only
  session fails with `ORA-01435`. The order does not matter.
- `main`'s retry loops (`slayer/database/client.py`) take a `writes` flag: a connection lost while a write ran is not
  retried, since the write may have been applied.

Principles that bind this change:

- database 3 (one engine owner): in-memory engines are built by the factory and keyed per datasource, DuckDB now too.
- database 5 (one request per statement): the Oracle current schema is session state, set once per connection.
- database 7 (read-only datasources): Oracle connections stay read-only; the current-schema statement is connection
  setup, not a statement the client sends.
- sql 2 (dialect quirks only in `dialects/`): the in-memory URL rule, the Oracle session statement and the Presto
  catalog qualifier live there.
- sql 9 (fail closed): the `ca_certificate` refusal and the unusable Oracle schema raise typed errors.
- The import law (model-truth): no dialect imports `slayer.database`.

No arc42 or model file is edited.

## Goals / Non-Goals

**Goals:**

- git sees `1.x` at `d2dedcf16` as merged into `main`.
- `main` behaves as DEV-2545 specifies for all seven items, pinned by tests in `main`'s layout and import paths.

**Non-Goals:**

- DEV-2550 (a DuckDB statement that changes the database is rolled back by the default client), including its
  "Related" part: in-memory DuckDB gives each thread its own database (`SingletonThreadPool`). The isolation this
  change specifies is between datasources on one thread.
- DEV-2554 (Presto, Athena and Trino ingestion across catalogs).
- Bounding the Oracle handshake of a server that accepts a connection and never answers.
- Changing the order of `main`'s connect listeners.

## Resolution

1. **Merge.** Commit the pr-tests test edits first, then
   `git merge origin/1.x -m "Merge branch 'origin/1.x' into egor/dev-2558-merge-1x-into-main-tier-2-review-follow-ups"`.
   Never rebase.
2. **Stubs stay stubs.** `slayer/sql/{client,engine_factory,errors}.py` resolve to `main`'s moved-module stubs.
   DEV-2545's changes to them are ported into `slayer/database/`:
   - `errors.py`: `ConnectFailure` (`FAILED_TO_CONNECT`, `NO_ANSWER`); `DatabaseUnavailable(message, *, reason=None,
     connect_limit=None)`.
   - `engine_factory.py`: the cache key's URL leg is `hashlib.sha256(url).hexdigest()`; `loggable_key`'s docstring
     loses the plaintext warning; the connect-failure listener builds `DatabaseUnavailable` with `reason` and
     `connect_limit`, a timeout judged through the failure chain while connecting; `_failure_chain` and `_timed_out`,
     with `_failure_text` walking `_failure_chain`; the in-memory key leg (`mem=<name>`) covers DuckDB, decided by
     `local_database(...).kind == "memory"` (decision 5); `_MEMORY_DB_NAME` is `dialects.connection.MEMORY_DATABASE`.
   - `client.py`: `_RETRYABLE_ERRORS` gains `DatabaseUnavailable`; one `_retries(exc, *, wait_ends, writes)` decides
     for both loops (decision 6); `_log_retry_or_raise` and `_record_retry_or_raise` replace `_log_transient_or_raise`
     and `_record_retry`; both loops take `clock` and `sleep`.
   - `slayer/engine/query_engine.py`: `_ds_fingerprint`'s docstring, as auto-merged.
3. **Dialects** (`main`'s code plus DEV-2545):
   - `connection.py`: `MEMORY_DATABASE`, `CHECKED_WITH_URL`, `file_database_url`.
   - `base.py`: `check_connection_fields` runs the unread-field check for the URL form too, limited to
     `CHECKED_WITH_URL`; the `information_schema_catalog` hook, read by `columns_query`.
   - `duckdb.py`, `sqlite.py`: `build_connection_url` returns `file_database_url(datasource)`.
   - `trino.py`: `PrestoFamilyDialect.information_schema_catalog`.
   - `oracle.py`, on `main`'s `build_engine` (through `connection_policy.engine_kwargs`): `schema_name` in
     `connection_fields`; `_PLAIN_IDENTIFIER`, `_CURRENT_SCHEMA_SQL`; `apply_session_overrides` runs
     `ALTER SESSION SET CURRENT_SCHEMA` (an `exp.Command`) with the name built as an identifier (quoted unless
     plain), ahead of SQLAlchemy's first-connect statements (decision 11), and raises
     `refusal(datasource, "schema_name", reason=…)` from the driver error (decision 1); `reflect_default_schema`
     reads `SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')` live, falling back to the base after `recover`.
4. **Tests** in `main`'s layout, importing `slayer.database.*` and never the stubs: tasks group 1.
5. **Docs and version.** `docs/configuration/datasources.md` takes 1.x's new wording in `main`'s structure;
   `CONTRIBUTING.md` as auto-merged; `pyproject.toml` and `docs/reference/opentelemetry.md` keep `main`'s version.
6. **Specs.** `openspec/specs/**` resolves to `main`'s side in the merge commit; the archived DEV-2545 change comes in
   as history; this change's delta applies at archive. On the committed merge,
   `poetry run python -m scripts.forward_merge_specs --base origin/main --head HEAD --one-x origin/1.x` reports 1.x's
   requirements: the two `main` words differently (decisions 1 and 2) get permanent ledger entries; the others,
   reported only until the delta is archived, get temporary entries that pr-review removes at archive.

## Decisions

1. **An Oracle `schema_name` that cannot be used raises the core `DatasourceFieldError` naming `schema_name`.**
   Options: (A) the dialect raises it through `refusal`; (B) a database-node translation into `SqlClientError`, through
   a new dialect class variable naming the session fields and a wrapper in `engine_factory`'s session-override
   listener. Taken: A. It is the typed error every connection-field refusal raises, connect-time ones included; the
   dialect raises it alone, as sql 2 wants; it is not a DBAPI error, so the connect-failure listener never reads it as
   a failed connection and it is never retried. 1.x raised `SqlClientError`, which a dialect on `main` cannot import.
   The spec says "the typed SLayer error that refuses a connection field" where 1.x says "a SLayer client error";
   ledgered. `(user)`
2. **In-memory DuckDB isolation between datasources is specified.** One sentence and one scenario in the ADDED
   requirement "A file database with no database named is in memory". Options: (A) specify it; (B) test only. Taken:
   A, since `main`'s behaviour changes (1.x `c608cc9ee`). `main`'s SQLite requirement, with its cross-thread clause, is
   not touched; ledgered. `(user)`
3. **The scenario says "on the same thread".** The isolation is between datasources; cross-thread coherence of
   in-memory DuckDB stays with DEV-2550. `(codex)`
4. **The spec is ported as this change's delta; `openspec/specs/**` resolves to `main` in the merge; the delta applies
   at archive.** As DEV-2379 did. `(default)`
5. **In-memory detection uses `main`'s `local_database` reader**, not 1.x's `_is_in_memory`: one reader of where a URL
   keeps its database. `(default)`
6. **The retry decision honours `main`'s `writes` flag, save for a failed connection.** A `DatabaseUnavailable` with
   `FAILED_TO_CONNECT` is retried within the limit when `writes` is set too, since no statement ran; every other error
   keeps `main`'s `_is_transient_db_error(exc, writes=…)`. `(default)`
7. **The retry tests cover `main`'s `writes` boundary in both loops**: a `FAILED_TO_CONNECT` with `writes=True`
   retries within the limit; a connection lost mid-write does not retry; `NO_ANSWER`, refused credentials and a
   `DatabaseUnavailable` with no reason make one attempt; the deadline and cancellation paths emit no `db.retry`.
   `(codex)`
8. **The Oracle listener order is left as it is.** Codex flagged that the read-only listener runs before the schema
   statement, contrary to this plan's first draft. Probed on Oracle 23 Free: either order sets the schema and keeps the
   session read-only. The live schema scenarios run on both of the suite's servers (23ai: read-only session; 21c:
   read-only transactions). A listener-order test or a reorder is rejected: it would pin nothing that matters.
   `(codex)` for the corrected fact; `rejected (codex)` for the reorder.
9. **The local test scope names `main`'s guards explicitly** (tasks 3.4), beside `la-affected-tests`. `(codex)`
10. **A missing Oracle schema makes one attempt**, pinned by a unit test (tasks 1.2): the error is not a DBAPI error.
11. **Oracle's default schema is the one Oracle sets, never a Python guess.** Oracle's session hook runs ahead of
    SQLAlchemy's first-connect `initialize`, which reads `SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')` into the
    engine's default schema; 1.x's `_stored_schema` and `pin_default_schema` go. `str.upper()` folds `ß` and `ﬁ`
    where Oracle does not (probed on 23 Free: `straße_1` → `STRAßE_1`, Python `STRASSE_1`). Options: (A) fold per
    character; (B) refuse such names; (C) read Oracle's value. Taken: C. A dialect class variable puts the hook
    ahead for Oracle only; Snowflake's order is unchanged. Decision 8 still holds: the read-only and schema
    listeners both run ahead of `initialize`, in either order. `(user)`
    `(default)`
11. **Moved-module stubs stay stubs**; no test or production file imports them. `(default)`
12. **Every other point is the issue's plan unchanged.** `(default)`

### Existing tests aligned with this plan

- `tests/test_engine_factory.py::test_loggable_key_hides_the_connection_string`: its precondition
  `assert secret in key[0]` becomes the opposite, as DEV-2545 approved on 1.x. `(user)`
- `tests/test_tier2_typed_connections.py::test_a_silent_oracle_host_fails_within_the_limit`: host and port from the
  full-accept-queue fixture, as DEV-2545 approved on 1.x. `(user)`

Any other existing `main` test found pinning a shape this plan changes needs the user's approval before it is touched.

## Risks / Trade-offs

- [A DuckDB or SQLite datasource with no `database` is in memory, not refused] → it is DEV-2545's rule; the docs say
  so.
- [A hard refusal on the five types reports about 3 s later] → accepted on 1.x with DEV-2545's retry decision.
- [Ledger entries for the two reworded requirements] → each names the reason; a later 1.x merge that rewords them
  again conflicts there.
- [The live Oracle and Presto scenarios need Docker] → unit tests pin the emitted statements; the integration suites
  run locally through testcontainers and in CI nightly or by hand.
- [`1.x` moves before the merge] → re-run the dry run; anything beyond PR 712 and PR 708 is a stop-and-ask.
