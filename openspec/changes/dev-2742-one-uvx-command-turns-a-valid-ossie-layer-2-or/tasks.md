## 1. Tests (pr-tests stage; all fail before implementation)

- [x] 1.1 Tier-1 marker test: the datasource types marked Tier-1 equal `tests/_ossie_gate.py`'s `TIER1` (MotherDuck counted apart from DuckDB; the gate's `tsql` engine is datasource type `mssql`), failing in both directions (compatibility/ossie-compliance); verify it fails today for want of the marker
- [x] 1.2 Corpus equality test (cli/compile › compile prints the SQL slayer query's dry run prints): every wide-table case via `--json` with its binding, every query case via `--sql` (inline models included), on every Tier-1 type, under both conformances: outcome is the declared one (`tests/_ossie_gate_suite.py` declarations: `CASE_STATES`, `QUERY_CASE_STATES`, `SLAYER_READINGS`) and stdout SQL equals `slayer query --dry-run` through a store with the same documents, a datasource of that type, and an injected client factory refusing every call (design decision 20). In-process through the CLI entry point; one scratch store per model and dialect for speed
- [x] 1.3 No-connection test (cli/compile › An offline compile opens nothing): across the corpus offline, `DatasourceConfig.get_connection_string` patched to raise and sockets blocked; nothing raises from them, and the configured storage (an explicit `--storage` env/path) is untouched
- [x] 1.4 Base-install subprocess test: an import hook refusing every top-level module of `pyproject.toml`'s optional dependencies (derived from the file, not hand-listed); `slayer compile` on an L2 and an L3 case on every Tier-1 type prints SQL, including Snowflake's `join_without_measures.7` (an untyped inline model — the case a store dry-run fails on, DEV-2746); `--datasource` of type snowflake with `--connect` exits 1 naming the extra
- [x] 1.5 Argument tests (cli/compile › takes models, a target and one query): no model; both/neither target; both/neither query; two stdin readers; `--result-binding` with `--sql`; `--parameters` with `--json`; `--connect` without `--datasource`; a non-Tier-1 `--dialect` and `--datasource` type; every alias of every Tier-1 type; multi-document `--model -`; a document `import_osi` refuses; a document name clash. Pin exact stderr prefixes and exit statuses (1 for refusals, 2 for argparse)
- [x] 1.6 Behaviour tests: the untyped-field warning (one stderr line naming the fields; none when all typed); ClickHouse time of day refused offline (`Error: ServerVersionError:` / `OssieQueryError: E_UNSUPPORTED_QUERY`); `--datasource` `time_zone` and `granularities` changing SQL as on a stored datasource; a type-only `--datasource` for Presto and MotherDuck; no offline placeholder value in any compiled SQL on any Tier-1 type; `--connect` against a DuckDB file datasource typing an untyped field live, no warning, SQL equal to `query --dry-run` on that store; strict refusal `OssieQueryError: E_NAME_NOT_FOUND` exit 1; default conformance compiles a native query that `ossie` refuses with `E_INVALID_QUERY`; `e29` under `sql` vs default binding; `--parameters` and `--variables`
- [x] 1.7 Offline engine unit tests (design decision 14): each database reach in the table gets its stated offline outcome, and executing on an offline engine raises
- [x] 1.8 `slayer query --json` tests (cli/commands): same result as the positional, from text, `@file` and `-`; with `--dry-run --conformance ossie`; two forms or none refused naming all three; `--refine` with `--json` refused
- [x] 1.9 Compile page runner test (demo/doc-examples › The compile page's examples print the SQL they show): runs every `slayer compile` command on `docs/interfaces/compile.md` on the page's model documents and compares the following `sql` block / error line; fails today because the page does not exist
- [x] 1.10 Release gate unit tests for the base-install leg (`tests/test_release_gate.py`; the workflow wiring in `tests/test_ci_workflows.py`): the leg's failure names the check and dialect; the `[all]` legs are unchanged
- [x] 1.11 Codex-review the tests against this change's specs and fix what it finds

## 2. Dialects and the offline engine

- [ ] 2.1 Tier-1 marker per datasource type in `slayer/sql/dialects/` with the accepted vocabulary (names + `ds_type_aliases`) derived from it; verify 1.1 passes
- [ ] 2.2 Dialect-built offline datasource (type + SQL settings + the placeholders its own save check requires); verify the placeholder test in 1.6
- [ ] 2.3 Offline client in `slayer/database/` raising a typed offline error on every call
- [ ] 2.4 Engine offline mode: `client_for` returns the offline client, and every connection-identity use in the engine goes through one method returning a constant offline identity; verify 1.3 and 1.7
- [ ] 2.5 Typed untyped-field warning (`slayer/core/warnings.py`) on the response when an offline resolve leaves read fields untyped; verify 1.6's warning cases

## 3. CLI

- [ ] 3.1 `slayer query --json` and the three-form check; verify 1.8
- [ ] 3.2 The query and statement runners accept the engine they run on (the only new hook); `slayer query` behaviour unchanged — verify the existing query CLI tests
- [ ] 3.3 `slayer compile`: parser, model reading (files, `-` multi-document), `import_osi` into the scratch datasource of a temp-dir store, `--dialect` / `--datasource` / `--connect`, then the shared runners with `dry_run` on; verify 1.2, 1.4, 1.5, 1.6

## 4. Release gate

- [ ] 4.1 Base-install leg in `scripts/release_gate.py` and `.github/actions/wheel-gate/action.yml`: a second fresh `uv tool` install of the same wheel without extras, provenance-checked, compiling an L2 and an L3 vendored case on every Tier-1 dialect offline; verify 1.10, and run the gate locally on a built wheel

## 5. Docs

- [ ] 5.1 `docs/interfaces/compile.md` per design decision 24, added to the `zensical.toml` nav under Interfaces; verify 1.9
- [ ] 5.2 `docs/reference/cli.md` (`compile` flags entry linking to the page; `query --json`), `docs/interfaces/ossie-layer-3.md` and `slayer-sql.md` (the CLI row/one-liner), `docs/interfaces/ossie-compliance.md`, `README.md` quick start; verify `tests/test_doc_examples.py` passes

## 6. Finish

- [ ] 6.1 Lint (`ruff`), `basedpyright` baseline, `la-arch-check`, `openspec validate --strict`, and the tests in the local test scope
