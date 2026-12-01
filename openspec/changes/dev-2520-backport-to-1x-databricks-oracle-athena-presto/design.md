## Context

See proposal.md for motivation. The source of this change is `main`'s merge `cde78a846` (PR 688) and its archived
change `openspec/changes/archive/2026-11-29-dev-2515-tier-2-databases-connect-from-a-host/` on `main` (design,
tasks, `database/execution` delta). Everything not listed under "Where 1.x differs from `main`" is ported as `main`
has it, keeping its file, test, symbol and fixture names. `git diff cde78a846^1 cde78a846` is the reference diff.

What 1.x (`d3bb972e9`, 1.9.2) has and lacks against that diff:

- It has `DriverFacts`, `install_extra`, `build_connection_url`, `build_engine`, `MissingDriverError`,
  `import_driver`, `needs_sync_connections`, the per-loop async engines, and `reflect_columns` with an
  `information_schema` fallback only when the Inspector raises.
- It has no `slayer/database` package: the engine factory and the client are `slayer/sql/engine_factory.py` and
  `slayer/sql/client.py`, and the client's typed failures (`SqlClientError`, `DatabaseUnavailable`,
  `AuthenticationRefused`, …) are defined in `client.py`, which imports `engine_factory`.
- It has no `connection_policy` module, no read-only mechanism for any datasource type (only the type probe runs
  inside `SET TRANSACTION READ ONLY`, for postgres, redshift and oracle), no `expensive-job-gate.yml`, and
  `DatasourceConfig` is at version 2 (4 on `main`).
- Its execution spec is `openspec/specs/sql/execution/spec.md`; there is no `database/execution`.

Principles that bind this change: sql 2 (reworded, decision 3), sql 9 (fail closed), sql 14 (one engine owner:
`create_engine` only in the factory and the dialects' build hooks), sql 15 (one driver per client), system 11
(versioned persistence), system 12 (Pydantic only), system 17 (one database door), system 18 (fail at save).

The structural cause of the reported `TypeError` is the same as on `main`: `DatasourceConfig._unpinned_connection_string`
branches on the type. Every dialect builds its own URL and `core.models` stops branching.

## Goals / Non-Goals

**Goals:**

- The same observable behaviour as `main` for the five types, minus read-only Oracle.
- A datasource 1.x stores is the document `main` loads, checked by tests on both lines.

**Non-Goals:**

- Read-only Oracle connections, or a read-only mechanism for any type (decision 1).
- Scheduled or per-PR CI runs of the five suites on 1.x (decision 2).
- A deprecation path for the refused forms (decision 4).
- The 1.x version bump and release; it stays a release step outside this change.
- Everything `main`'s design lists as a non-goal: live Databricks and Athena runs, Kerberos, Athena roles and session
  tokens, Entra ID principals, a generic `connect_args` field, Oracle's unanswered handshake, MotherDuck, the
  function library, Redshift's connection, Tier-1 connect limits.

## Where 1.x differs from `main`

1. **No read-only Oracle.** `OracleDialect` gets no `make_connection_read_only`, `begins_read_only` or
   `begin_read_only`, and no `read_only_transaction_sql`; 1.x's type probe keeps `SET TRANSACTION READ ONLY` for
   Oracle through its existing `_READ_ONLY_TXN_DIALECTS`. Not ported: `tests/test_law_read_only_datasources.py`,
   `tests/test_law_one_request_per_statement.py`, `tests/test_read_only_engine_build.py` and their changes;
   `main`'s database principle 5 edit; the read-only rows in the docs; the read-only scenarios of
   `test_integration_oracle.py`.
2. **No `connection_policy`.** Where `main` calls `sa.create_engine(url, **connection_policy.engine_kwargs(…,
   connect_args=…))`, 1.x calls `sa.create_engine(url, pool_pre_ping=True, connect_args=…)`, as its engine factory
   does today.
3. **Paths.** `main`'s `slayer/database/engine_factory.py` and `slayer/database/client.py` changes land in
   `slayer/sql/engine_factory.py` and `slayer/sql/client.py`. The client's typed failures move to a new
   `slayer/sql/errors.py` (as `main`'s `slayer/database/errors.py`), re-exported from `slayer/sql/client.py`, so the
   engine factory can return them from its `handle_error` listener without importing the client.
4. **Engine cache identity.** 1.x has `_runtime_fingerprint` where `main` has `_dialect_fingerprint`; the dialect's
   `engine_fingerprint` joins 1.x's function the way it joins `main`'s.
5. **CI by hand only.** The five `integration-*.yml` workflows trigger on `workflow_dispatch` only (a `schedule`
   fires only from the default branch); Databricks and Athena drop the `expensive-job-gate.yml` job. The Oracle,
   Presto and Spark workflows are dispatched on this change's branch. `ci.yml`, `CLAUDE.md` and `CONTRIBUTING.md`
   add the three container suites to the integration job's `--ignore`s.
6. **Storage version 2.** `test_tier2_datasource_storage.py` pins version 2. A new test saves a datasource setting
   every new field through YAML and SQLite storage and asserts the stored document equals
   `tests/fixtures/stored_datasource_1x_tier2.yaml`, which is regenerated from what 1.x writes and loads back every
   field in `NEW_FIELDS`.
7. **`main` gets the fixture through the forward merge.** When `1.x` is next merged into `main` (see "Forward merge
   to `main`"), `main`'s `tests/fixtures/stored_datasource_1x_tier2.yaml` becomes this change's file, and
   `test_a_datasource_stored_by_1x_loads_unchanged` compares every field in `NEW_FIELDS` of the loaded datasource to
   the document, keeping its loop over `type`, `host` and `schema_name`.
8. **Spec capability.** The delta attaches to `sql/execution`; its MODIFIED requirements carry 1.x's names and text
   (1.x keeps its bundled non-default drivers until 2.0).
9. **Arc42.** Only sql principle 2 changes; 1.x has no Ossie document dialect, so the wording drops that clause.

## Decisions

1. **Oracle stays writable on 1.x.** Options: writable; read-only through a 1.x-only subset of `main`'s mechanism.
   Taken: writable. 1.x makes no type read-only, and the issue rules out a second design. `(user)`
2. **The Oracle, Presto and Spark workflows run by hand on 1.x.** Options: by hand; path-gated on PRs to `1.x`;
   nightly from `main`. Taken: by hand, matching 1.x's other container suites; dispatched on this branch as the
   evidence. `(user)`
3. **sql principle 2 reworded.** `(user, approved wording)`:

   > **Dialect quirks live only in `dialects/`** — one file per dialect that carries logic, one
   > data-shaped table for those that carry none; everything not explicitly overridden goes through
   > sqlglot transpilation. No `if dialect == …` outside `dialects/`. [review]

4. **`main`'s refusals ship unchanged in a 1.x minor.** Options: as on `main`; keep 1.9.2's forms with a
   deprecation warning. Taken: as on `main`, with a Breaking section in the release notes. `(user)`
5. **The cross-line storage check is a fixture on both lines.** Options: 1.x pins its stored document and `main`'s
   fixture becomes it through a second PR; a one-off probe. Taken: the fixture. `(user)`
   `main` takes it in the forward merge of `1.x`, not in a PR of its own. `(user)`
6. **The `main`-side test compares every new field.** Its current assertions check 8 fields' values; the stored
   document's equality proves only that loading did not rewrite it. `(codex)`
7. **The delta attaches to `sql/execution`**, 1.x's capability for this. `(default)`
8. **The client's typed failures move to `slayer/sql/errors.py`**, re-exported from the client, as on `main`; the
   engine factory must return them without importing the client. `(default)`
9. **The build hooks call `sa.create_engine` with `pool_pre_ping=True`**, 1.x's engine arguments, since it has no
   `connection_policy`. `(default)`
10. **Databricks and Athena workflows drop the expensive-job gate**, absent on 1.x; they run by hand only.
    `(default)`
11. **"Structured-config connection URLs are stable" is left as it is.** It already says a type's structured URL
    names its default driver; the five types' URLs are specified by the ADDED typed-fields requirement, and `main`
    did not modify it either. `(default)`
12. **The version bump is not part of this change.** `(default)`
13. **`main`'s design decisions carry over** except those that make Oracle read-only (`main`'s 13, 14, 28 and 36),
    which decision 1 drops. `(default)`
14. **The pre-ping fix reaches `main` through the forward merge**, not a PR of its own: the connect-failure listener
    leaves pool pre-ping errors to SQLAlchemy, so a pooled connection the server dropped is replaced instead of
    failing as `DatabaseUnavailable` (DEV-2544, found in review). `(user)`

### Existing tests aligned with this plan `(user)`

As on `main`, with the same edits: `tests/test_dialect_driver_facts.py`, `tests/test_missing_driver.py`,
`tests/test_default_driver_pin.py`, `tests/test_yaml_storage_cache.py`, `tests/_engine_helpers.py`,
`tests/_dev1879_helpers.py`, `tests/test_dev1966_query_backed_inline.py`,
`tests/test_dev2169_dialect_library_support.py`, `tests/dialects/test_base.py`, `tests/dialects/test_bigquery.py`,
`tests/dialects/test_count_distinct_approx.py`, `tests/dialects/test_default_tier2.py`,
`tests/dialects/test_dev1817_dialect_refactor_lock.py`, `tests/dialects/test_registry.py`,
`tests/dialects/test_trino.py`, `tests/fixtures/vocabulary_identifier_allowlist.yaml`.
On `main`, in the forward merge: `tests/test_tier2_datasource_storage.py` and
`tests/fixtures/stored_datasource_1x_tier2.yaml` (decision 6).

## Forward merge to `main`

After this change merges into `1.x`, `origin/1.x` is merged into `main` on its own branch, as in DEV-2406, DEV-2469
and DEV-2471; that merge carries the cross-line storage check (decision 5) and the pre-ping fix (decision 14) to
`main`. `main` already holds `1.x` up to
`d3bb972e9`, so it brings only this change and whatever lands on `1.x` meanwhile. A dry run against this change's
head (`git merge-tree origin/main HEAD`) conflicts in 51 paths; `main` already has DEV-2515, so nearly every one keeps
`main`'s side.

1. **Merge.** Off `origin/main`, `git merge origin/1.x` with the message `Merge branch 'origin/1.x' into <branch>`;
   never rebase.
2. **Keep `main`'s side** for every file `main` holds DEV-2515's version of:
   - code: `slayer/core/models.py`, `slayer/core/warnings.py`, `slayer/storage/base.py`,
     `slayer/usage_reporting/recorder.py`, `slayer/sql/client.py` and `slayer/sql/engine_factory.py` (moved-module
     stubs on `main`), and every conflicted file under `slayer/sql/dialects/`;
   - `slayer/sql/dialects/reflection.py`, which merges without a conflict but defines `is_untyped_sa_type` twice;
   - tests: every conflicted test file and helper but those in step 3, the integration suites and
     `_tier2_smoke.py` included (`main`'s Oracle suite keeps its read-only scenarios);
   - `.github/workflows/`, `CLAUDE.md`, `CONTRIBUTING.md`, the docs, `architecture/python.sql.arc42.md` (`main`'s
     principle 2 keeps its Ossie clause), `living-architecture.yaml`, `pyproject.toml`, `poetry.lock`;
   - `.basedpyright/baseline.json`, then realigned by `trmv-typecheck`.
3. **Take 1.x's storage check and pre-ping fix:**
   - `tests/fixtures/stored_datasource_1x_tier2.yaml`: `1.x`'s file, the document 1.x stores;
   - `tests/test_tier2_datasource_storage.py`: `main`'s file (version 4, its `_store_raw`), with
     `test_a_datasource_stored_by_1x_loads_unchanged` comparing `("type", "host", "schema_name", *NEW_FIELDS)` and
     `1.x`'s `test_the_1x_document_sets_every_new_field` added; `1.x`'s `test_the_stored_document_is_the_one_main_loads`
     stays out, as it saves on the running line and `main` stores version 4.
   - `slayer/database/engine_factory.py`: `main`'s file with 1.x's pre-ping guard added to
     `_attach_connect_failure_listener` (`main`'s `slayer/sql/engine_factory.py` stays a moved-module stub);
   - `tests/test_tier2_typed_connections.py`: `main`'s file with 1.x's pre-ping test added.
4. **Files new on `1.x`:**
   - `slayer/sql/errors.py` becomes a moved-module stub,
     `raise_moved("slayer.sql.errors", "slayer.database.errors", removal="3.0")`;
   - `tests/_event_loop_hygiene.py`, `tests/test_event_loop_hygiene.py` and their `pytest_plugins` entry stay only
     while `test_the_scenario_leaks_without_the_plugin` passes on `main`'s pytest-asyncio; otherwise all three go.
5. **Specs.** The archived change comes in as history. `openspec/specs/sql/execution/spec.md` is absent on `main`
   (its requirements live in `database/execution`): resolve it as deleted. Run
   `python -m scripts.forward_merge_specs --base origin/main --head HEAD`; for each 1.x requirement it reports, add the
   entry it prints to `openspec/forward-merge-ledger.yaml` with a reason (`main` keeps its own wording in
   `database/execution`, read-only Oracle included); never copy 1.x wording into `main`'s specs.
6. **Verify.** Outside `openspec/`, the ledger and steps 3 and 4, the merged tree's diff against `origin/main` is
   empty. Then the spec guard, `la-arch-check`, `trmv-typecheck`, ruff, and the unit tests under steps 3 and 4.

## Risks / Trade-offs

- [The new drivers do not resolve against 1.x's pins (`sqlglot<30.18`, `snowflake-sqlalchemy<2.0`, SQLAlchemy
  `<2.1`)] → `poetry lock` runs first; a conflict is a stop-and-ask, not a pin change made alone.
- [A 1.x change breaks one of the five engines unnoticed] → the suites run by hand before a 1.x release; the unit
  tests pin every argument SLayer passes to each driver.
- [A 1.9.2 setup of these types is refused after a minor upgrade] → the release notes' Breaking section; the
  refusal names the fields to set.
- [Oracle is writable on 1.x and read-only on 2.x] → documented on 1.x's Oracle section; it changes when Storyline
  moves to 2.x.
- `main`'s risks for Databricks and Athena merging unrun, PyHive, impyla and classic warehouses hold unchanged.

## Migration Plan

Additive in storage: version 2 stays, no migration. A structured datasource of the five types that relied on the
generic `<type>://` URL must set its type's fields or a `connection_string`.
