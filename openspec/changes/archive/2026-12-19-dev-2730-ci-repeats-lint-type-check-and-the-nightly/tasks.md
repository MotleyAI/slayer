## 1. Tests first (pr-tests)

- [x] 1.1 `tests/test_expensive_ci_gate.py`: the whole-tree `ci-lint` key (changes with `openspec/`, with HEAD's or the PR base's merge base with `origin/1.x`; empty when a merge base cannot be computed; a push key carries no history), the `ci-type-check` key (ignores `openspec/`), and the new `tiers` outputs `key-lint`, `lint-recorded`, `key-type-check`, `type-check-recorded` (a failed lookup gives `'false'`); verify they fail before 2.x
- [x] 1.2 `tests/test_ci_workflows.py`: `lint` / `type-check` guards on their own `-recorded` output (PR and push alike), `record-lint` / `record-type-check` needs and conditions (job success, non-empty key, same-repository guard), the BigQuery and Snowflake PR key gates beside the billed gate; verify they fail before 2.x
- [x] 1.3 `tests/test_ci_workflows.py`: each nightly group's gate (tier `nightly-<group>`) and record job; PR condition = path hit and unrecorded; schedule / by-hand = unrecorded for the four deterministic groups, always for `sqlglot-latest`; gated jobs check gate `result == 'success'` and `outputs.run == 'true'`; verify they fail before 2.x
- [x] 1.4 `tests/test_ci_workflows.py`: `examples.yml`, `graphql-core.yml`, `latest-deps.yml` gate/record pairs (tier = file name; PR-only skip; schedule / by-hand / push always run; matrix records depend on the aggregate job result); verify they fail before 2.x
- [x] 1.5 `tests/test_ci_workflows.py`: the structural law — every job of every `pull_request`-triggered workflow is a deciding job or guarded by a tree-key record lookup (billed jobs also by `expensive-job-gate.yml`); verify it fails on today's workflows
- [x] 1.6 Stored-upgrade tests, one per scenario of `specs/models/stored-upgrade` › Pre-2.0 stored forms load with a 3.0 deprecation (datasets, memories, datasources; 2.x forms unchanged; released stores on each side of the boundary via `tests/_release_stores.py`; semantic models and ontologies unmarked; flat-layout move once; v1 embeddings once per open across `get` / `get_many` / `list_for_model`; CLI one line per document; `slayer storage upgrade` through the real CLI quiet); verify they fail before 2.x
- [x] 1.7 Tripwire: `tests/test_law_removal_tripwire.py` `HELPERS` gains the new helper, `PINNED` gains every new site, a test that storage code never references `FutureWarning` directly; the scenario "The pre-2.0 stored upgrade paths are marked sites"; `tests/_dev2220_deprecation_catalogue.py` gains the stored pre-2.0 cases; verify they fail before 2.x
- [x] 1.8 Ask the user's approval, per file, to align existing tests asserting no `FutureWarning` or an exact warning list on pre-2.0 stores (`tests/_upgrade_corpus.py` `OnlineChecks`, `tests/test_cube_cli.py`, `tests/test_released_store_upgrade.py`, any other the new warning trips); align after approval

## 2. CI implementation

- [x] 2.1 `scripts/expensive_ci_gate.py`: `tree_key` option to include `openspec/` and extra key parts; `tiers` computes the `ci-lint` key (fetching `origin/1.x`, merge bases on a PR) and the `ci-type-check` key, looks both up, writes the four outputs; verify 1.1 passes
- [x] 2.2 `.github/workflows/ci.yml`: new guards, `record-lint`, `record-type-check`, BigQuery key gate (tier `bigquery-example`) beside `bigquery-gate` on a PR, its record after `bigquery-example` passes; verify 1.2 passes
- [x] 2.3 `.github/workflows/integration-snowflake.yml`: PR key gate and record; push and nightly runs unchanged; verify 1.2 passes
- [x] 2.4 `.github/workflows/nightly.yml`: per-group gate and record jobs and conditions; verify 1.3 passes
- [x] 2.5 `.github/workflows/examples.yml`, `graphql-core.yml`, `latest-deps.yml`: gate and record pairs; verify 1.4 and 1.5 pass
- [x] 2.6 `.github/workflows/README.md`: extended invariant (a PR push of a recorded tree runs only deciding jobs), the per-job keys (`ci-full`, `ci-type-check`, `ci-lint` with `openspec/` and the 1.x history) replacing the push-guard section, the required-check trap rewritten (a required check may skip only on a tree whose record proves its pass), the outside-input rule with its scope, the table rows; verify `tests/test_contributing_guide.py` and the README-reading CI tests pass

## 3. Stored-upgrade implementation

- [x] 3.1 `slayer/storage/migrations.py`: the first-2.x version table (SlayerModel 30, DatasourceConfig 3, Memory 14, Embedding 2) beside `CURRENT_VERSIONS`; verify the boundary tests of 1.6 pass
- [x] 3.2 `slayer/core/warnings.py` (`removal` field and pre-2.0 wording), the new carrier and helper in `slayer/core/deprecation.py`, carrier selection in `slayer/storage/base.py` `_warn_upgrade_needed` with the stored version passed from each dataset / memory / datasource warning site; verify the document scenarios of 1.6 and 1.7 pass
- [x] 3.3 Date each SQLite rebuild in `slayer/storage/sqlite_storage.py` against the v2.0.0 tag and record the pre-2.0 list here; mark those, the YAML flat-layout move, the `memories.yaml` split and the `.legacy` renames in `slayer/storage/yaml_storage.py` / `v4_migration.py`; verify the opening-move scenarios pass
  - Pre-2.0 (both in v1.10.0, before v2.0.0): the pre-v4 `models` rebuild (`migrate_sqlite_schema`) and the integer-id memories rebuild (`_migrate_memories_to_text_pk`). After v2.0.0, unmarked: the revision columns, counter and triggers (`_with_revisions`).
- [x] 3.4 `slayer/storage/sidecar_embedding_store.py`: detect v1 rows and emit once per store open across `get`, `get_many`, `list_for_model`; verify the embedding scenario passes
- [x] 3.5 `slayer storage upgrade` (`slayer/cli.py`) and `upgrade_datasets` suppress the new warnings, the CLI around store opening too; verify the quiet-upgrade scenario passes
- [x] 3.6 Docs: entry in `docs/upgrading/2.0.md` › Part 2; correct the indefinite / silent sentences in `docs/upgrading/2.0.md` (≈377–383, 1053) and `docs/upgrading/stored-format.md` (≈15–19, 77–78, 95–96, 129–135); verify the docs tests pass

## 4. Gates

- [x] 4.1 Run the local test scope (`la-affected-tests --base main` plus 1.x above), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`, and `openspec validate dev-2730-ci-repeats-lint-type-check-and-the-nightly --strict`; all green
