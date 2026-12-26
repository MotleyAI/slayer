## 1. Tests (pr-tests stage; all fail before implementation)

- [x] 1.1 `tests/test_expensive_ci_gate.py`: the change classifier. Light: only `docs/` paths; only
  `zensical.toml`; only `openspec/`; `pyproject.toml` with only the version changed; any mix of these. Not light: a
  `slayer/` or `tests/` path beside them; `pyproject.toml` with a dependency changed; `README.md`; an unreadable
  diff. Verify: the cases run against a temporary git repository, as the file's fast-set tests do.
- [x] 1.2 `tests/test_expensive_ci_gate.py`: the rule order in `decide_tiers`. A light change gives `light` on
  `opened`, `synchronize` and after a failed earlier run; a recorded tree gives `none`; another label gives `none`;
  the `full-ci` label gives `full`; a failed record lookup gives `full`; a non-`pull_request` event gives `full`.
  Verify: one parametrized test per rule.
- [x] 1.3 `tests/test_expensive_ci_gate.py`: the light set. Docs change: `DOCS_READERS` plus
  `tests/test_contributing_guide.py`. Version change: `VERSION_READERS` plus it. Both: the union. `openspec/` only:
  the contributing-guide test alone. `DB_SPECIFIC` and pytest-ignored modules are left out; the integration subset
  holds the listed modules under `tests/integration/`. No 3.14 run; no escalation. Verify: assertions on `Tiers`.
- [x] 1.4 `tests/test_expensive_ci_gate.py`: `record-light` is `true` only when the first parent's `ci-full`/3.11
  key has a live record, and `false` on no record and on a failed lookup. The `tiers` command writes `light`,
  `record-light`, and the light set in `fast-unit` / `fast-integration`. Verify: the command-level tests.
- [x] 1.5 `tests/test_expensive_ci_gate.py`: every `DOCS_READERS` and `VERSION_READERS` entry is an existing file;
  `tests/integration/test_notebooks.py`, `tests/test_docs_guards.py`, `tests/test_cube_import_example.py`,
  `tests/test_doc_examples.py` and `tests/test_slayer_sql_round_trip.py` are docs readers.
- [x] 1.6 The version readers' scan (in `tests/test_expensive_ci_gate.py`): no unlisted test module names the
  package version or a helper that does. Verify: the scan also flags a synthetic module mentioning `__version__`,
  one reading `pyproject.toml`, and one importing a helper that does.
- [x] 1.7 `tests/test_docs_readers_plugin.py` (new, `pytester`): an unlisted module fails when a test reads a
  tracked docs file, lists a docs directory, reads `zensical.toml`, reads at import time, or uses a fixture
  (function- and session-scoped, the second test of two included) whose setup reads docs. A listed module passes
  on each. An unlisted module passes when it reads a git-ignored path under `docs/` or a path outside `docs/`.
- [x] 1.8 `tests/test_ci_workflows.py`: `fast-tier` runs on `fast` or `light`; `tree-tested` passes on a light pass
  and fails on a failed or skipped one; `record-tested-tree` needs `fast-tier` and records after a light pass only
  with `record-light`; the `tiers` job exports `light` and `record-light`.
- [x] 1.9 `tests/integration/test_notebooks.py`: the lightning-talk store directory is absent when its notebook
  starts. Verify: a test of the fixture with a pre-populated directory.

## 2. The light tier

- [x] 2.1 `scripts/expensive_ci_gate.py`: the light-change classifier, the `light` tier in `decide_tiers`, the
  light set, the base-record lookup, the new outputs, the module docstring. Verify: tasks 1.1 to 1.4 pass.
- [x] 2.2 `tests/_docs_readers.py` and its entry in `tests/conftest.py`'s `pytest_plugins`. Verify: task 1.7
  passes.
- [x] 2.3 Fill `DOCS_READERS`: run the unit suite's docs-touching modules and the in-process integration suite
  with the plugin on, and list every module it reports. Verify: task 1.5 passes and the plugin reports nothing.
- [x] 2.4 Fill `VERSION_READERS` from the scan. Verify: tasks 1.5 and 1.6 pass.
- [x] 2.5 `.github/workflows/ci.yml`: the `tiers` outputs, the `fast-tier` condition, `tree-tested`,
  `record-tested-tree`. Verify: task 1.8 passes.
- [x] 2.6 `.github/workflows/README.md`: Invariants, the `ci.yml` row, Tier rules, Merge gate, the key section,
  and the guard's limit (a read made only inside a child process is not seen). Verify: it matches `ci.yml` and the
  gate.

## 3. Example stores

- [x] 3.1 `git rm` the ten YAMLs and the `.gitignore` under `docs/examples/09_lightning_talk/slayer_datasets/`;
  ignore the directory in the root `.gitignore`; fix `setup_talk.py`'s docstring. Verify: `git ls-files` lists
  nothing under that directory and `git status` stays clean after running the notebook.
- [x] 3.2 `tests/integration/test_notebooks.py` removes that whole directory before the lightning-talk notebook.
  Verify: task 1.9 passes.
- [x] 3.3 Run `slayer storage upgrade --storage examples/bigquery/slayer_data` (with `--datasource-type
  thelook=bigquery` if the command asks for it) and commit the result; read the diff for lost hand-written
  content. Verify: loading the store emits no `SlayerStoredUpgradeNeededWarning`.

## 4. Notebooks

- [x] 4.1 Re-execute all 24 notebooks by the procedure in design.md ("Re-executing the notebooks", steps 1 to 6).
  Verify: no output holds `SlayerStoredUpgradeNeededWarning` or "in an older format", and
  `tests/integration/test_notebooks.py` passes.
- [x] 4.2 Repeat steps 3 to 6 of the procedure after the last merge of `main` before the pull request merges.
  Verify: as 4.1.
- [x] 4.3 Notebooks 02, 03 and 09 read the dataset's `primary_key`, not the deprecated field attribute; re-run them.
  Verify: no output holds `DeprecatedInputFutureWarning`.
- [x] 4.4 The deprecation messages for a field's `primary_key` and `unique` name `SlayerDataset.primary_key` /
  `SlayerDataset.unique_keys`. Verify: a test pins both messages.
- [x] 4.5 A fresh Cube import whose view holds a cross-dataset field reloads without `DeprecatedInputFutureWarning`.
  Verify: a test imports such a project and loads it with warnings as errors, and a fresh Ossie document whose
  SLAYER entry uses `sql` still warns.

## 5. Gates

- [x] 5.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`. Verify:
  all clean.
- [x] 5.2 Tell the DEV-2714 session if `recorded` or any existing `tiers` output changed meaning (the plan changes
  none). Verify: a message sent, or nothing to send.
