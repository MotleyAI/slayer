## 1. Tests

- [ ] 1.1 `tests/test_moved_module_paths.py`: `MOVED_MODULES["slayer.engine.filter_reachability"]` becomes
  `"slayer.engine.reference_closure"`; verify `test_every_moved_module_path_is_covered` fails for that path only.
- [ ] 1.2 New test file pinning the removal: `PlannedQuery.model_fields` has no `filter_reachability`,
  `slayer.ir.planned` has no `FilterReachability` (attribute and `__all__`), and importing
  `slayer.engine.population.filter_reachability` raises `ModuleNotFoundError`; verify all three fail.
- [ ] 1.3 `tests/test_dev1745_reachability.py`: two new `TestProducerInheritanceRouting` tests on host-declared
  fields, target `("customers",)` — (a) expression crossing into `customers`, `filter` reading a host field;
  (b) no expression, `filter` crossing into `customers`. Each asserts nothing inherits inline and exactly one
  semi-join whose hops are `orders`, `customers`. `_split` builds its datasets from the module fixtures, so the
  extra host field needs a host passed in. Verify both pass already (coverage relocation, design decision 3).
- [ ] 1.4 `tests/test_dev1745_reachability.py`: import `UnhandledValueKindError` from
  `slayer.engine.reference_closure`; delete
  `TestCoordinateSystemInvariant::test_nested_plan_recomputes_rather_than_inherits` and the
  `filter_reachability_for` / `recompute_filter_reachability` imports; trim the stored-summary wording from the
  module docstring (its last paragraph) and the class docstring. Verify the file collects and passes.
- [ ] 1.5 `tests/test_dev1832_column_filter.py`: delete `TestHostLocalFilterReachability` and each import only it
  used; verify the file collects and passes and `ruff check` reports no unused import.

## 2. Implementation

- [ ] 2.1 `slayer/engine/compile/stages.py`, `_emit_planned`: delete the summary loop with
  `reachability_anchor_dataset`, `reachability_cache`, `mask_keys`, the `filter_reachability=` argument and the
  imports of `key_has_host_local_ref` and `FilterReachability`; drop "reachability" from the function's NOSONAR
  note. Keep `source_relation = host_dataset_name(scope)`. Verify `ruff check` is clean.
- [ ] 2.2 `slayer/ir/planned.py`: delete `FilterReachability`, its `__all__` entry and
  `PlannedQuery.filter_reachability`; verify 1.2's first two pins pass.
- [ ] 2.3 Delete `slayer/engine/population/filter_reachability.py`; verify 1.2's import pin passes.
- [ ] 2.4 `slayer/engine/reference_closure.py`: delete `_expand_derived_refs_any_dialect`; drop "moved from
  `filter_reachability`" from `_child_keys`' docstring; verify no name it alone used is left imported.
- [ ] 2.5 `slayer/engine/filter_reachability.py`: `raise_moved` and the docstring name
  `slayer.engine.reference_closure`, removal `"3.0"` unchanged; verify 1.1 and
  `tests/test_law_removal_tripwire.py` pass.
- [ ] 2.6 `docs/upgrading/2.0.md`: the `slayer.engine.filter_reachability` row's new path becomes
  `slayer.engine.reference_closure`; verify no other doc names the deleted module.

## 3. Gates

- [ ] 3.1 Local test scope passes, golden-SQL suites included, with no golden re-blessed (a golden diff is a stop:
  design, Risks).
- [ ] 3.2 `poetry run ruff check slayer/ tests/` and the type-check ratchet report nothing new.
- [ ] 3.3 `poetry run la-arch-check` passes with no model or arc42 edit.
