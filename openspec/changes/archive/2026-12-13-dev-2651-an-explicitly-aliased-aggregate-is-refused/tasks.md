## 1. Tests (pr-tests)

- [x] 1.1 Write one SQLite + DuckDB execution test per scenario of `queries/measure-naming` › "A field never blocks an aggregate named after it", in a new test module. The `orders` / `customers` fixtures carry the same-named fields (`amount_sum`, `_count`, `credit_sum`) as expressions over other columns. Every value is compared with the same query over the datasets without those fields. Verify: each fails on main with `CanonicalAliasShadowsFieldError`, except the unaliased, field-read and unknown-name scenarios, which already pass and pin current behaviour.
- [x] 1.2 Test the scenario "The retired shadowing error resolves with one deprecation" (`compatibility/removal-tripwire`): canonical import, 1.x import, module-attribute access, `isinstance`, `except` under either name, and exactly one `FutureWarning` per lookup. Verify: it fails on main, where the canonical name doesn't warn.
- [x] 1.3 Align the existing tests the plan contradicts, with approval per file:
  - `tests/test_value_registry.py::test_canonical_alias_shadowing_raises`: remove it; the registry takes no `canonical_alias`.
  - `tests/test_dev1894_query_type_errors.py`: drop the `canonical-alias-shadows` case.
  - `tests/test_dev2461_importer_fidelity.py::test_an_exact_saved_metric_beats_a_field_in_another_spelling`: assert the saved metric's value instead of the refusal.
  - `tests/_dev1871_raise_ledger.py`: remove the `check_canonical_alias_shadows_field` row.
  - `tests/test_dev1894_error_family.py`, `tests/test_errors_hierarchy.py`, `tests/test_error_messages.py`: drop the class from the raised families, or reach it under the deprecation.
  - `tests/test_law_removal_tripwire.py`: add the new marked site in `slayer/core/errors.py` to the pinned set.
  - `tests/test_ossie_vocabulary_python_names.py`, `tests/_dev2220_deprecation_catalogue.py`, `tests/fixtures/vocabulary_identifier_allowlist.yaml`: the 1.x name now resolves through the retirement, not the rename map.
  - `tests/test_time_dimensions_planner.py:452`: drop the `host_dataset_name=` argument (mechanical).

## 2. Remove the formula name and the check

- [x] 2.1 Remove `DeclaredMetric.canonical_alias` (`slayer/ir/bound.py`), `_MetricNaming.canonical` and `_saved_aggregate_alias` (`slayer/engine/bind_inputs.py`), and the `canonical_alias` argument at the `DeclaredMetric` build site. Verify: no reference to `canonical_alias` as a `DeclaredMetric` attribute remains (LSP references); the 1.1 tests pass.
- [x] 2.2 In `slayer/engine/compile/projection.py`, remove `ValueRegistry.intern(canonical_alias=)`, `_validate_alias_collisions`, the `source_field_names` / `host_dataset_name` parameters of `ValueRegistry` and `ProjectionPlanner.plan`, and `m.canonical_alias` from `reserve_public_names`. Verify: the 1.1 hidden, transform, cross-dataset and later-stage scenarios pass.
- [x] 2.3 Remove `check_canonical_alias_shadows_field` (`slayer/engine/elaborate_env.py`), `_source_field_names` and its call in `slayer/engine/compile/stages.py`, and `host_dataset_name` (`slayer/core/scope.py`) once LSP shows no other references (it has one, filter reachability, so it stays). Verify: `poetry run la-arch-check` passes; ruff is clean.

## 3. Retire the error class

- [x] 3.1 In `slayer/core/errors.py`:
  - Move `CanonicalAliasShadowsFieldError` to a private backing class, still a `NameCollisionError` subclass.
  - Resolve both `CanonicalAliasShadowsFieldError` and `CanonicalAliasShadowsColumnError` through the module `__getattr__` to it, with exactly one `FutureWarning` per lookup via `slayer.core.deprecation.warn_deprecated(..., removal="3.0")`.
  - Remove the 1.x name from `_RENAMED_CLASSES`.
  - Keep both names in the `TYPE_CHECKING` block as `@deprecated`, and drop them from `__all__` if listed.
  
  Verify: the 1.2 test and the tripwire test pass.

## 4. Docs

- [x] 4.1 In `docs/concepts/filters.md:109`, drop the two stale "enrichment-time validations". In `docs/upgrading/2.0.md` (around line 1271), say that `CanonicalAliasShadowsColumnError` / `CanonicalAliasShadowsFieldError` are retired and never raised. Grep `docs/` for any other mention. Verify: the docs build has no orphan page; grep finds no claim that the refusal exists.

## 5. Gates

- [x] 5.1 Run the local test scope (`la-affected-tests --base main` plus the 1.x files), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`, and `openspec validate dev-2651-an-explicitly-aliased-aggregate-is-refused --strict`. Verify: all green.
