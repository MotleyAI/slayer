## 1. Tests first

Live facts every test may rely on are in design.md, "Probe results". The live account's token is in
`~/.config/motherduck/token`; the database is `slayer_probe`, schema `shop`, tables `customers` and
`orders`, in region `eu-central-1`. Never write the token into the repo or a command line.

- [x] 1.1 Read the tests that pin today's rules for the areas this change touches and list every
      assertion the plan contradicts: `tests/test_law_statement_timeout.py`,
      `tests/test_law_read_only_datasources.py`, `tests/test_law_one_request_per_statement.py`,
      `tests/test_law_resource_ownership.py`, `tests/test_one_driver_per_client.py`,
      `tests/test_read_only_engine_build.py`, `tests/dialects/test_registry.py`,
      `tests/test_dialect_driver_facts.py`, `tests/test_missing_driver.py`,
      `tests/test_default_driver_pin.py`, `tests/dialects/test_tier2_connection_facts.py`,
      `tests/test_ci_workflows.py`. Adding the type to a table that enumerates types is mechanical;
      changing what an existing assertion means needs the user's approval, file by file, before it is
      edited. Verify by the list itself, posted to the user where it is not empty
- [x] 1.2 Add `tests/dialects/test_motherduck.py`: the type resolves to a dialect whose SQL for a set
      of representative queries equals the `duckdb` type's; its facts (URL scheme, extra, supported
      driver, no SQLAlchemy backend name); result typing from Postgres type codes for the column kinds
      in the spec scenario; `enforces_unique_keys` and the `EXPLAIN ANALYZE` prefix kept. Verify it
      fails because the type does not exist
- [x] 1.3 Add `tests/test_motherduck_connection.py`: the URL from fields with a token holding reserved
      characters; each missing required field; each unread field (`tls`, `host`, `port`, `username`,
      `warehouse`); the same typed error at save and at connect, without the token in its text; the
      `connection_string` rules (another driver refused for asyncpg, psycopg2 and pg8000; no
      `sslmode` and `sslmode=require` refused naming `tls` and `ca_certificate`; `verify-full`
      accepted; `schema_name`, `ca_certificate`, `connect_timeout` still applied); the engine's connect
      arguments (verification against the default CA file, against `ca_certificate` without `tls`, the
      refusal when the host has no CA file, the connect limit for unset, 5, 2.5, 0.5 and the refusal
      of 0); `use_native_hstore` off; the CA file's lifetime as `tests/test_tier2_connection_tls.py`
      checks it for the other types; the `duckdb` type with `database: md:sales` unchanged. Verify
      each fails for the reason the spec gives
- [x] 1.4 Add the read-only tests: the engine arguments and transaction mode in
      `tests/test_read_only_engine_build.py`'s style; a fake-driver test that a query, a metadata read
      and the type probe each run inside a transaction begun read-only and never in driver
      autocommit; the probe guard's statement. Extend the read-only law's matrix with the type. Verify
      they fail
- [x] 1.5 Add `tests/test_motherduck_statement_timeout.py` on a fake DBAPI connection: no timeout
      statement sent and no warning; the cancel fires at the timeout and the call raises the new
      timeout error naming datasource and timeout; exactly one attempt; a statement that returns
      before its timeout is not cancelled and its timer cancels nothing later on the same pooled
      connection; an unacknowledged cancel fails the call within the connect limit and invalidates the
      connection; an abandoned call is still cancelled at its timeout; no timer thread outlives its
      call; the type probe's 60-second bound. Keep every case fast: timeouts of tens of milliseconds.
      Verify they fail
- [x] 1.6 Add the wrong-token unit test: the two server texts in design.md map to SLayer's
      authentication error; a missing-database text does not. Verify it fails
- [x] 1.7 Add the type to the enumerating tables found in 1.1, and tests that the callers choosing a
      dialect by SQLAlchemy backend name (`engine_factory.local_database`, the catalog-qualified
      schema tokens, the transaction-pooler check) answer correctly for a `motherduck` datasource; add
      the missing-driver hint test (`postgres` extra). Verify they fail
- [x] 1.8 Add `tests/integration/test_integration_motherduck.py`, marked `integration`, skipped
      without `SLAYER_MOTHERDUCK_TOKEN` (and `SLAYER_MOTHERDUCK_REGION`, `SLAYER_MOTHERDUCK_DATABASE`,
      defaulting to nothing), with `SLAYER_MOTHERDUCK_REQUIRED=1` turning the skip into a failure, as
      `test_integration_athena.py` does. Scenarios: end to end through
      `tests/integration/_tier2_smoke.py` on `shop` (column types, the foreign key, one aggregate); a
      `CREATE TABLE` refused and nothing created; a 1-second timeout stops a long statement
      (`SELECT count(*) FROM range(4000000000) t WHERE hash(t.range) > 5` ran for over 20 seconds in the
      probe) and the next query returns; a non-token and a malformed token each fail cleanly
      (`assert_fails_cleanly`); the endpoint named by IP fails certificate verification. Verify it is
      collected, skips without the variables, and fails with them set from the token file
- [x] 1.9 Extend `tests/test_ci_workflows.py` for `integration-motherduck.yml`: nightly and
      `workflow_dispatch` only, the secret gate, the `-E postgres` install. Verify it fails

## 2. The dialect

- [x] 2.1 Add `slayer/sql/dialects/motherduck.py` with `MotherDuckDialect(DuckdbDialect)` as design.md
      "Approach" lists it, and register the type in `slayer/sql/dialects/__init__.py`; verify 1.2, 1.3,
      1.6 and 1.7 pass
- [x] 2.2 Make every statement of the type run in a transaction begun read-only and give the type
      probe its guard; verify 1.4 passes
- [x] 2.3 Run `poetry run la-arch-check`; the new module must need no new arrow. If it does, stop and
      ask before touching `architecture/model.c4`

## 3. The client-side timeout

- [x] 3.1 Add the timeout error to `slayer/database/errors.py` and keep it out of the retry loop's
      retryable set; verify the one-attempt test passes
- [x] 3.2 Add the dialect fact that selects the client-side timeout and the per-call timer in
      `slayer/database/client.py`, on the statement path and the type-probe path, with no dialect name
      in the client; verify 1.5 passes and `tests/test_sql_client_cancellation.py`,
      `tests/test_dev1908_default_cancellation.py` and the `test_statement_timeout_*` files still pass

## 4. Live check

- [x] 4.1 Run `tests/integration/test_integration_motherduck.py` locally with the variables set from
      `~/.config/motherduck/token`, region `eu-central-1`, database `slayer_probe`; verify every
      scenario passes, and record any server text that differs from design.md's table in the test's
      assertions

## 5. CI and docs

- [x] 5.1 Add `.github/workflows/integration-motherduck.yml` after `integration-athena.yml`'s shape:
      `schedule` and `workflow_dispatch`, the path-gated `pull_request` and `push` triggers commented
      out, the secret gate on `SLAYER_MOTHERDUCK_TOKEN`, `vars.SLAYER_MOTHERDUCK_REGION` and
      `vars.SLAYER_MOTHERDUCK_DATABASE`, install `-E postgres`. Its header says that a PR touching the
      MotherDuck dialect, the shared connection code or the test gets a by-hand run on its branch.
      Verify 1.9 passes
- [x] 5.2 Add the workflow's row to `.github/workflows/README.md`; verify the README's own tests pass
- [x] 5.3 Document the type in `docs/configuration/datasources.md`: the driver table row, its fields
      under "Tier-2 connections", the field reference, the chosen route with the reason the
      in-process one is not the server route, and `md:` on `duckdb` as the local route. Verify every
      link resolves and no new page needs a `zensical.toml` entry
- [x] 5.4 Update `docs/database-support.md`: MotherDuck under Tier 2 with its SQL being the DuckDB
      dialect's, the read-only row (per transaction) and the timeout behaviour; add the ignore of
      `tests/integration/test_integration_motherduck.py` wherever the CI integration invocation lists
      its ignores if the suite must not run there (`CLAUDE.md`, `.github/workflows/full-tier.yml`),
      asking the user before editing `CLAUDE.md`. Verify by reading the rendered tables

## 6. Gates

- [x] 6.1 `poetry run ruff check slayer/ tests/` and `poetry run basedpyright` report nothing new
- [x] 6.2 The local test scope passes (`la-affected-tests --base main`, plus the files named above)
- [x] 6.3 `poetry run la-arch-check` and the LikeC4 validation pass
- [x] 6.4 After the PR exists and the user has added the secret `SLAYER_MOTHERDUCK_TOKEN` and the two
      variables, start the workflow by hand on the PR's branch
      (`gh workflow run integration-motherduck.yml --ref <branch>`) and verify it is green; if the
      secret is not there yet, say so in the PR description instead of skipping silently
