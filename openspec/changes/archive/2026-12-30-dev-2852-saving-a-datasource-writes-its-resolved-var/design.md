## Context

See proposal.md, Why. Today `YAMLStorage.get_datasource` and `SQLiteStorage.get_datasource` return
`DatasourceConfig.resolve_env_vars()`, which substitutes every top-level string from the environment and raises on an
unset variable. That one handout is what ~85 readers get. Almost all of them read only `type`, `name`, `granularities`
or `description`. The rest split three ways:
- **Connection**: `DatabaseClient`, `engine_factory`, the dialects' URL and connect-argument builders.
- **Schema and catalog identity**: the query engine's `_own_catalog` and `_column_present`; in `live_schema`, the
  ingestion scope, schema description, drift and type refinement.
- **Connection-identity cache keys**: `client_cache_key` / `_sql_client_cache_key`, `_ds_fingerprint`, the drift
  snapshot key.

Two paths write a handout back: MCP `edit_datasource`, and the ingestion description fill
(`live_schema/ingestion.py`). A save runs `check_connection()` on the raw object.

The principles this change obeys:
- `system.arc42.md` §3.11: fail at save time wherever affordable. A referenced value's form can't be checked at save
  affordably, because the variable may be unset there.
- `python.core` §3.5: errors are typed.
- `python.core` §3.9: every write is checked. The `name` and `type` refusals also apply on assignment.
- `python.storage` §3.2: access is a view. `AccessFilteredStorage` and `EngineStorage` pass handouts through unchanged.
- `python.storage` §3.3.1: a load never writes.
- `python.database` §3.1: one database door.
- `python.engine` §3.8: models persist verbatim. Datasources now do too.

No arc42 or `.c4` edit is needed. The new spec, `storage/datasource-references`, sits in the `storage` spec group,
which is already attached to `python.storage`.

## Goals / Non-Goals

**Goals:**
- One representation: the stored datasource. Resolution yields a derived copy, made only where a connection is made.
- The class "a resolved copy reaches storage" fails loudly instead of leaking.

**Non-Goals:**
- DEV-2890's other done-when items: the literal-password warning and `--password-env`, a broken file failing alone
  with its file and line named, and the `validate-datasets` exit code.
- References inside nested values (granularities).
- An escape for a literal `${`.
- Catching a resolved datasource rebuilt from dumped values (`model_dump` → `model_validate`). That is a new datasource
  built from literal values, and nothing can tell it from a typed one, so it saves as given.

## Decisions

The decisions log for this change. Each entry gives the decision, the options weighed and who took it.

1. **Handouts keep references; resolve only to connect (B), over restoring stored spellings at save (A).** (user)
   - A matches each value against the resolved form of its stored spelling, as PR #849's `_with_stored_env_spellings`
     does. It leaves resolved secrets circulating and becomes near-dead code once handouts keep references.
   - B removes the cause.
   - DEV-2890's first done-when item moves here, recorded on DEV-2890.
   - An earlier recommendation of A was withdrawn as a skewed framing: B's "many call sites" con was effort, and A's
     end-state cost had gone unstated.
2. **Save-time checks defer a referenced value's form to connect, in scope.** (user) Without it, B regresses every
   edit round trip of a `${URL}` connection string on six types: the save would now see the raw reference. It also
   fixes the create path on those types, which already fails today with a raw `ArgumentError`.
   - Alternatives: fix only the round trip (rejected: it keeps a known failure the same fix removes), or a separate
     issue (rejected: it ships the regression).
3. **`name` and `type` refuse `${…}`, over resolving them on read.** (user)
   - Resolving them keeps `get_datasource` failing on unset variables, loses the `type` reference on save, and lets
     the dialect vary under datasets checked against one dialect.
   - Refusing them breaks any stored document using them. No such use is known.
4. **Secret display is in scope, declared once, with references shown as written.** (user)
   - It replaces the two hand-synced lists in `api/server.py` and `cli.py`, and now masks `client_secret`,
     `oauth_credentials_json` and `ca_certificate`.
   - Alternatives: a separate issue (rejected: the same lines change here and the leak stays open), or keep masking
     references (rejected: it hides harmless, useful information).
5. **Saving a resolved copy is refused, over restoring its references or adding no guard.** (user)
   - The resolved copy records the references it substituted in a private attribute.
   - `model_copy` and `AtomicAssignment` carry private attributes along, so every copy and edit of it stays
     refused, and a handout never gains the record.
   - Restoring would keep an equality-based rewrite and quietly paper over a custom backend that still resolves.
     Refusing tells that backend to stop.
6. **Approval to align three tests that pin the old behaviour.** (user)
   - `tests/test_storage.py:387`: the read keeps the reference, and connecting raises.
   - `tests/test_yaml_storage_cache.py:658`: the same change.
   - `tests/test_yaml_storage_cache.py:645`: still "invalid config", but caused by the `name` refusal. Its `setenv`
     goes, and it also asserts the error names `name`.
7. **Listing and search isolate any datasource that fails to load, not only one with an unset variable.** (user,
   widened after Codex finding 8) This matches DEV-2890's wording, and covers the documents decision 3 makes invalid.
   REST `GET /datasources` reuses the `{"name": …, "error": "invalid config"}` entry that MCP and inspect already use.
8. **`description` is never resolved.** (default) It follows from "resolve only to connect".
9. **The resolution points.** (default) Resolution happens in `SlayerQueryEngine.client_for`, before the client key
   and before the factory call, so factories keep receiving resolved datasources. It also happens in a directly built
   `DatabaseClient`, and in `engine_factory.get_engine` / `invalidate_engine` (Codex finding 3). All of them call one
   resolver, and resolving an already-resolved or reference-free datasource changes nothing.
10. **Every engine connection-identity calculation takes the resolved datasource.** (codex, findings 1–2)
    - This covers `_client_identity`, `_client_key`, `_ds_fingerprint` and the drift snapshot key.
    - The engine's schema and catalog readers read the client's datasource.
    - `live_schema` reads schema and catalog settings from the `client.datasource` it is handed.
    - It gives one boundary, not a resolve call per reader.
11. **A secret is "shown as written" only when its whole value is one reference.** (default) A mixed value such as
    `postgresql://u:${PW}@h` can carry a literal secret.
12. **Each surface keeps its mask text,** `***` over REST and `********` from the CLI. (default)
13. **Spec home.** (default) A new `storage/datasource-references`, plus the MODIFIED `database/execution` connection
    check.
14. **`compile --connect` resolves where it reads its `--datasource` file,** so the unset-variable error keeps naming
    the file. The offline path strips connection fields and needs no resolution. (default)
15. **A law test pins the resolution call sites,** so a new reader can't resolve on its own. (default)
16. **The issue's "CLI and REST edit paths" means the ingestion description fill.** (default) No CLI or REST edit
    command exists; `datasources create` and `POST /datasources` replace.
17. **The resolved-copy guard covers copies, not rebuilt datasources.** (codex finding 4, partly rejected) A datasource
    rebuilt from dumped values is a new datasource with literal values, which the plan stores as given. Tests cover
    `model_copy` and assignment.
18. **An edited resolved copy stays refused, and an edited handout never gains the record.** (codex finding 5) Tests
    only; this was already the intended behaviour.
19. **Every dialect save-time check of a value's form is enumerated in tasks.md.** (codex finding 6) Each gets a test
    that a reference is accepted at save, a malformed literal is still refused, and a malformed resolved value is
    refused at connect with the same error.
20. **Masking tests cover every secret field, and mixed values.** (codex finding 7)
21. **The MODIFIED execution requirement states the order.** (codex finding 9) Resolve first and report unset
    variables, then apply the one rule set to the resolved values.

## Risks / Trade-offs

- [A Python caller reads a resolved value from `get_datasource`] → The proposal marks this BREAKING. Docs say to read
  it from the client's datasource.
- [A custom backend keeps resolving in `get_datasource`] → Its edits are refused with a message saying to hand out
  the stored datasource. `storage-in-python.md` states the contract.
- [A reader of a schema or catalog setting is missed and sees `${X}` literally] → One boundary (decision 10), plus
  scenario tests with `schema_name: ${SCHEMA}` and `database: ${DB}`, plus the law test.
- [A malformed URL behind a variable is caught only at connect] → Unavoidable: the variable may be unset where the
  save runs. The connect-time error is the same typed error.
