## 1. Tests first (pr-tests)

- [ ] 1.1 Unit tests of the namer: one case per name-tree node kind and rule of specs/queries/measure-naming › One namer derives every name, plus a fail-closed case for an unknown kind; verify they fail before implementation
- [ ] 1.2 Executed SQLite/DuckDB scenarios for every new and modified scenario in the five spec deltas; verify each fails before implementation
- [ ] 1.3 Parity law: extend `tests/test_law_stage_output_names.py` so static names equal compiled names over every node kind and position, routed / short-form / alias-hop references, saved metrics (direct, joined, nested, parameter) and `{variable}` templates
- [ ] 1.4 Folding tests: fold at >48 only, one hash, hash over the full name, emitted-name collision fails closed
- [ ] 1.5 Deprecated old names: fresh downstream stage / filter / order / `partition_by=` / `main_time_dimension` resolve with one warning pair; current name wins; save rewrites; stored documents migrate silently (each new version step)
- [ ] 1.6 Repository test: no retired naming helper has a caller; `core` holds no naming
- [ ] 1.7 Align existing pins, with per-file approval: `tests/golden/*`, `tests/test_dev1871_alias_stability.py`, `tests/test_dev2522_partition_key_names.py`, DEV-2070's tests, functional-form FILTER key tests, expression-aggregation key tests, stage-output-name law cases, and every test pinning a renamed key

## 2. The namer (`slayer/sql/naming.py`)

- [ ] 2.1 Name tree + `name()` with explicit dispatch and fail-closed tail; sanitise and fold-once helpers; verify 1.1 and 1.4 pass
- [ ] 2.2 `key → tree` front end over the written view; extend `spelled_aggregate_key` / the binder to record saved-metric inlining sites (naming only); written parameters only; verify unit cases pass
- [ ] 2.3 `parsed → tree` front end, dataset-aware via `anchored_spelling` when datasets are given; builtin positional parameters mapped from the registry; placeholders named by variable; verify parity law 1.3 passes
- [ ] 2.4 `canonical_aggregate_alias` profiles become thin wrappers over `name()`; `partition_by_suffix` and `expression_text_alias` retire; verify golden SQL aliases carry no internal spelling

## 3. One path for every unaliased entry

- [ ] 3.1 `slayer/engine/bind_inputs.py`: `_expression_key`, `_canonical_alias_for_expression`, `_metric_key`, `_template_key`, `_declared_computed_dimension`, `_time_dimension_key` name through the namer with no filtered / saved-metric fork; collisions checked on composed and emitted names; verify 1.2 passes
- [ ] 3.2 `slayer/core/query.py`: remove `computed_dimension_name` and every naming call; `is_computed` name-free; `name` / `effective_name` alias-or-leaf; construction check keeps name-free parts; binding refuses derived-name clashes; verify the time-dimensions scenarios pass and `la-arch-check` is green
- [ ] 3.3 `slayer/core/refs.py`: retire `partition_key_fragment`, `_agg_key_canonical_str`, `_transform_key_canonical_str`, naming use of `_key_fragment` and `auto_name_from_expression`; `agg_kwarg_canonical_str` keeps SQL parameter rendering only; verify 1.6
- [ ] 3.4 Static callers: `stage_output_names` and `_expression_field_name` (no `_over_leaf`) take datasets; pass them from `slayer/engine/slayer_sql.py`, `slayer/engine/legacy_references.py`, `slayer/storage/qualified_references.py`, `slayer/storage/extension_fields.py` and the engine's extension paths; `slayer/facade/translator.py` names through `naming`; verify parity law 1.3

## 4. Old names

- [ ] 4.1 Freeze the old derivation in `slayer/engine/legacy_references.py`, used only to compute old names; verify it is unreachable from naming (1.6)
- [ ] 4.2 Binding-time fallback for unresolved references, current names winning, legacy-spelling warnings, save rewrite, 3.0 tripwire entry (`compatibility/removal-tripwire`); verify 1.5
- [ ] 4.3 Stored-only migration `SlayerQuery` 20→21, `SlayerModel` 32→33, `Memory` 15→16 rewriting old-name references within a document; verify 1.5 stored cases

## 5. Docs and finish

- [ ] 5.1 Update `docs/concepts/expressions.md`, `docs/examples/07_aggregations/aggregations.md`, help memories and every `docs/` page showing a renamed key or "hash-fold"; verify a grep for old names in `docs/` and `slayer/memories/` finds none
- [ ] 5.2 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors), `poetry run la-arch-check`, `npx likec4 validate`; all green
