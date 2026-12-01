The PR base is `1.x`. Read design.md first: its decisions and probe results bind every task below.

## 1. Tests first

- [x] 1.1 Connect retries (spec: "A transient connect failure is retried within the connect limit"): unit
      tests for all nine scenarios in `tests/test_tier2_typed_connections.py`, driving the retry loops with
      an injected clock and sleep so no test waits (design decision 6), for both the sync and the threaded
      loop; include "two failures with the same message" (decision 5). Verify they fail because one attempt
      is made
- [x] 1.2 Presto family (spec: "Presto ingestion keeps column types"): in
      `tests/dialects/test_tier2_connection_facts.py`, assert the emitted lookup reads
      `<catalog>.information_schema.columns` when a catalog is given and the unqualified relation
      otherwise, for `presto`, `athena` and `trino`; add the live other-catalog case to
      `tests/integration/test_integration_presto.py`. Verify the unit tests fail on the unqualified
      relation
- [x] 1.3 No database named (spec: "A file database with no database named is in memory"): tests for the
      three scenarios, run in a temporary working directory and asserting it stays empty. Read rows with a
      single `SELECT` only: a create-then-read test through the client cannot pass on DuckDB (DEV-2550).
      Verify they fail on the `None` file
- [x] 1.4 Oracle `schema_name` (spec: "An Oracle datasource's schema is each connection's current
      schema"; "…connect from typed fields"): unit tests for the field being read, the statement sent on
      checkout for a plain and a non-plain name, the URL form, the live default-schema read, the typed
      error on a failing statement, and a changed `schema_name` building a new engine; live scenarios in
      `tests/integration/test_integration_oracle.py` (a second user owning `orders`, ingestion with no
      schema given, a missing schema). Verify the unit tests fail because `schema_name` is refused
- [x] 1.5 `ca_certificate` on Databricks and Athena (spec: "Connection fields are checked…"): in
      `tests/test_tier2_connection_checks.py`, the matrix of design decision 12 (field form and URL form,
      at save and at connect, both types). Verify the URL-form cases fail because nothing is refused
- [x] 1.6 Cache key (spec: "A changed connection setting builds a new engine"): flip the precondition in
      `tests/test_engine_factory.py::test_loggable_key_hides_the_connection_string` and add the cases of
      design decision 17. Verify they fail because the key holds the URL
- [x] 1.7 Silent Oracle host: add the full-accept-queue fixture beside `silent_server` in
      `tests/test_tier2_typed_connections.py` (design: probe results; skipped off Linux) and point
      `test_a_silent_oracle_host_fails_within_the_limit` at it, keeping `2.5 <= elapsed < 10`. Verify it
      passes against the current code without network access to `10.255.255.1`

## 2. Implementation

- [x] 2.1 `DatabaseUnavailable` carries how the connection failed and the connect limit; the
      connect-failure listener sets them, chained from the driver's error (decision 5). Verify the
      listener tests in 1.1 that read those fields pass
- [x] 2.2 One retry decision shared by `_retry_with_backoff` and `_execute_with_retry_sync`, with the
      connect-limit deadline and an injectable clock and sleep (decisions 4 and 6). Verify 1.1 passes and
      the existing retry and cancellation tests still pass
- [x] 2.3 `PrestoFamilyDialect` qualifies the declared-type lookup with the table's catalog (decision
      18). Verify 1.2's unit tests pass and `tests/dialects/test_trino.py` still passes
- [x] 2.4 One rule for `duckdb` and `sqlite`: no `database` builds the in-memory URL (decision 14).
      Verify 1.3 passes and SQLite's in-memory tests in `tests/test_engine_factory.py` still pass
- [x] 2.5 `OracleDialect` reads `schema_name`: `connection_fields`, the session statement in
      `apply_session_overrides` with the identifier rule of decision 8, the typed error for a failing
      statement (decision 10), and the live `reflect_default_schema` (decision 9). Verify 1.4's unit tests
      pass, and its live scenarios pass locally through Docker
- [x] 2.6 `SqlDialect.check_connection_fields` refuses a set `ca_certificate` the type does not read,
      also with a `connection_string` (decision 12). Verify 1.5 passes
- [x] 2.7 `_cache_key` holds the URL as a digest; update `loggable_key`'s docstring (decision 16). Verify
      1.6 passes and the engine-cache and client-cache tests still pass

## 3. Docs

- [x] 3.1 `docs/configuration/datasources.md`: `ca_certificate` applies with a `connection_string` on
      Oracle, Presto and Spark and is refused on Databricks and Athena; Oracle reads `schema_name` and
      how the name is read; a statement on the five types retries a refused connection inside the connect
      limit; `duckdb` and `sqlite` with no `database` are in memory. Verify by reading the rendered
      section against the delta spec
- [x] 3.2 `CONTRIBUTING.md` "Backends": add Oracle, Presto and Spark (testcontainers, Docker) and say
      their `integration-*.yml` workflows run only by manual dispatch. Verify against
      `.github/workflows/integration-{oracle,presto,spark}.yml`

## 4. Gates

- [x] 4.1 Run the tests in the flow's local scope (`la-affected-tests --base 1.x` plus the files named
      above) and verify they pass
- [x] 4.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline,
      `poetry run la-arch-check` and `openspec validate dev-2545-tier-2-review-follow-ups-connect-retries
      --strict`, and verify each is clean
