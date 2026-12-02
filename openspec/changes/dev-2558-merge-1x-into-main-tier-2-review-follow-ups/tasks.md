## 1. Tests (pr-tests, before the merge)

Port DEV-2545's tests from `origin/1.x` (`git diff c31edf674 origin/1.x -- tests/`) into `main`'s layout: import
`slayer.database.{client,engine_factory,errors}`, never the `slayer.sql.*` stubs. A new file written here meets 1.x's
copy as an add/add conflict at the merge and keeps this branch's side. Each test must fail on `main` before the port,
except where a task says otherwise.

- [x] 1.1 `tests/test_tier2_typed_connections.py`: 1.x's connect-retry tests (injected clock and sleep: a refusal then
      success, three refusals, no answer not retried, a wait ending after the limit starts no attempt, a wait ending
      exactly at it does, two failures with one message, refused credentials, cancellation during the wait, a
      metadata read and a ping make one attempt), the full-accept-queue silent-host fixture (skipped off Linux), and
      the approved host/port change in `test_a_silent_oracle_host_fails_within_the_limit`. Add for both the sync and
      the async loop (design decision 7): `FAILED_TO_CONNECT` with `writes=True` retries within the limit; a
      connection lost mid-write does not retry; `NO_ANSWER`, refused credentials and a `DatabaseUnavailable` with no
      reason make one attempt; the deadline and cancellation paths emit no `db.retry`. Verify they fail on `main`.
- [x] 1.2 `tests/test_oracle_schema_name.py` (new, from 1.x): every unit scenario of "An Oracle datasource's schema is
      each connection's current schema" (plain name upper-cased, any other quoted as one identifier, applies with a
      `connection_string`, live default-schema read, the session schema set ahead of SQLAlchemy's first-connect
      read (design decision 11), no schema set, `schema_name` read by the
      field check, a changed `schema_name` rebuilds the engine). The failure assertion is `DatasourceFieldError` with
      `fields == ["schema_name"]` (design decision 1). Add: a missing schema during connect makes one attempt and no
      `db.retry` (design decision 10). Verify they fail on `main`.
- [x] 1.3 `tests/test_file_database_in_memory.py` (new, from 1.x): no `database` gives `duckdb:///:memory:` and
      `sqlite:///:memory:`, runs a statement, creates no file, keys like `:memory:`; a named file is unchanged; each
      in-memory datasource has its own database on one thread (design decision 3). Verify they fail on `main`.
- [x] 1.4 `tests/test_tier2_connection_checks.py`: 1.x's matrix for `ca_certificate` on databricks and athena, field and
      URL form, each at save and at connect, the same `DatasourceFieldError.fields`, no engine built; `schema_name`
      accepted on oracle. Verify the URL-form cases fail on `main`.
- [x] 1.5 `tests/dialects/test_tier2_connection_facts.py`: 1.x's Presto-family `information_schema` catalog
      qualifier (Presto, Athena, Trino) and the unqualified base query elsewhere. Verify they fail on `main`.
- [x] 1.6 `tests/test_engine_factory.py`, `tests/test_query_cache.py`, `tests/test_seeded_exec_engine.py`: 1.x's
      cache-key tests (no URL password, percent-encoded password or query-parameter token in `repr(key)` or any
      member; equal URLs equal keys, different URLs different keys) and the approved precondition flip in
      `test_loggable_key_hides_the_connection_string`. Verify they fail on `main`.
- [x] 1.7 `tests/integration/test_integration_oracle.py`: keep `main`'s read-only scenarios; add 1.x's `schema_name`
      scenarios (unqualified names resolve, ingestion with no schema given, a reused connection keeps the schema, a
      missing schema fails with `DatasourceFieldError` and leaves no connection open), run on both servers of the
      suite (design decision 8). `tests/integration/test_integration_presto.py`: 1.x's cross-catalog column-type
      scenario. Verify they collect; run them locally through testcontainers at pr-implement.
- [x] 1.8 Commit the test edits before the merge, so this branch's side of each conflicted test file carries them.

## 2. Merge and port (pr-implement)

- [x] 2.1 `git fetch`, re-run `git merge-tree --write-tree --name-only origin/main origin/1.x`; verify `origin/1.x` is
      still `d2dedcf16` or brings nothing beyond PR 712 and PR 708. Anything else: stop and ask.
- [x] 2.2 `git merge origin/1.x -m "Merge branch 'origin/1.x' into egor/dev-2558-merge-1x-into-main-tier-2-review-follow-ups"`
      (design, Resolution 1). Verify the conflict list is the 13 paths of the dry run plus any add/add from task 1.
- [x] 2.3 Resolve: `slayer/sql/{client,engine_factory,errors}.py` to `main`'s stubs; the test files to this branch's
      side; `pyproject.toml` and `docs/reference/opentelemetry.md` to `main`'s version; `openspec/specs/**` to
      `origin/main` (design, Resolution 6). Verify `git diff origin/main -- openspec/specs slayer/sql/client.py
      slayer/sql/engine_factory.py slayer/sql/errors.py pyproject.toml` is empty and `git diff --check` finds no
      marker.
- [x] 2.4 Port into `slayer/database/{errors,engine_factory,client}.py` (design, Resolution 2). Verify tasks 1.1, 1.3
      and 1.6 pass.
- [x] 2.5 Resolve `slayer/sql/dialects/{duckdb,oracle,sqlite,trino}.py` and check the auto-merged `base.py` and
      `connection.py` against `main`'s code (design, Resolution 3). Verify tasks 1.2, 1.4 and 1.5 pass and no dialect
      imports `slayer.database`.
- [x] 2.6 `docs/configuration/datasources.md`: 1.x's new wording (retries within the connect limit, Oracle
      `schema_name`, no `database` in memory, which types read `ca_certificate`) in `main`'s structure. Verify the page
      names `schema_name` for oracle and no longer says Oracle ignores it.
- [x] 2.7 Verify no file under `slayer/` or `tests/` imports `slayer.sql.client`, `slayer.sql.engine_factory` or
      `slayer.sql.errors`, apart from the moved-module tests.

## 3. Specs and verification (pr-implement)

- [x] 3.1 Commit the merge, then run
      `poetry run python -m scripts.forward_merge_specs --base origin/main --head HEAD --one-x origin/1.x`. Add to
      `openspec/forward-merge-ledger.yaml`: permanent entries for "An Oracle datasource's schema is each connection's
      current schema" and "A file database with no database named is in memory" ("main keeps its own wording: …",
      design decisions 1 and 2); a temporary entry for each other requirement reported only until the delta is
      archived, marked for removal at archive. Commit, re-run; verify the guard exits 0.
- [x] 3.2 Verify `git diff origin/main --stat -- . ":(exclude)openspec"` lists only paths named in proposal.md's
      Impact.
- [x] 3.3 Run `poetry run la-arch-check`, `la-typecheck` (ratchet: no new errors), `poetry run ruff check slayer/ tests/`
      and `openspec validate dev-2558-merge-1x-into-main-tier-2-review-follow-ups --strict`. Verify all pass.
- [x] 3.4 Run the local test scope: `la-affected-tests --base main`, every test of group 1, and `main`'s guards
      `tests/test_law_read_only_datasources.py`, `tests/test_law_resource_ownership.py`,
      `tests/test_law_one_request_per_statement.py`, `tests/test_law_one_thread_per_connection.py`,
      `tests/test_connection_policy.py`, `tests/test_session_policy_engine.py`,
      `tests/test_read_only_local_datasources.py`, `tests/test_sql_client_in_memory.py`,
      `tests/test_sql_client_in_memory_async.py`, `tests/test_engine_factory.py`, `tests/test_sql_client.py`,
      `tests/test_forward_merge_specs.py` (design decision 9). Verify all pass.
- [x] 3.5 Run the Oracle and Presto integration suites locally through testcontainers. Verify task 1.7's scenarios
      pass on Oracle 23 Free and Oracle XE 21, together with `main`'s read-only scenarios.

## 4. At archive (pr-review)

- [ ] 4.1 After `openspec archive`, remove the temporary ledger entries of task 3.1. Verify the guard passes on the
      archived head and `openspec/specs/database/execution/spec.md` holds the three ADDED and five MODIFIED
      requirements.
