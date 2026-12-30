## 1. Tests (pr-tests)

- [ ] 1.1 New `tests/test_distribution.py`: run `poetry build -n -o <tmp_path>` (fail, not skip, without `poetry`);
      assert the wheel contains an empty `slayer/py.typed`, the sdist contains an empty
      `motley_slayer-<version>/slayer/py.typed`, and the wheel's `*.dist-info/METADATA` has
      `Classifier: Typing :: Typed` — verify all three fail before the implementation
- [ ] 1.2 `tests/test_release_gate.py`: `_wheel` stand-in also writes `slayer/py.typed` (mechanical alignment);
      verify the existing passing-gate tests still pass
- [ ] 1.3 `tests/test_release_gate.py`: through `_gate`, a stand-in wheel without `slayer/py.typed` fails with
      `release gate: typed:` on stderr — verify it fails before the implementation
- [ ] 1.4 `tests/test_release_gate.py`: through `_gate`, an install whose `slayer` package directory has no
      `py.typed` (the `_pythonpath_interpreter` wrapper pointed at a fake `slayer` package outside the checkout)
      fails naming `typed` — verify it fails before the implementation

## 2. Implementation (pr-implement)

- [ ] 2.1 Add an empty `slayer/py.typed` (git add it) — verify 1.1's marker assertions pass
- [ ] 2.2 Add `"Typing :: Typed"` to `[tool.poetry] classifiers` in `pyproject.toml` — verify 1.1's classifier
      assertion passes
- [ ] 2.3 `scripts/release_gate.py`: a `typed` check — the wheel's namelist contains `slayer/py.typed`, and on the
      `[all]` install the directory of the probed `slayer.__file__` has `py.typed` as a regular file; its failure is
      collected alongside the other legs' failures, not short-circuiting them — verify 1.2–1.4 pass
- [ ] 2.4 `docs/getting-started/python.md`: after "Skip the second command…" add "SLayer ships its type hints, so
      mypy and pyright check your calls to it." — verify `tests/test_docs_guards.py` passes
- [ ] 2.5 Run the enforcement bundle (`poetry run la-arch-check`, LikeC4 validation, `poetry run basedpyright`
      against the baseline) and `poetry run ruff check slayer/ tests/ scripts/` — verify all green
