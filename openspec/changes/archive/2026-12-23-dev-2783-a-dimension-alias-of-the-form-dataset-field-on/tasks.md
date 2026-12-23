## 1. Tests (written first; they fail until section 2 is done)

Spec: `queries/computed-dimensions` › A named computed dimension keys by its name. SQLite and DuckDB (unit, not
`integration`). Reuse `tests/_dev1739_fixtures.py` (orders/customers/regions; amount by `customers.region_id` 1/2 =
160/50) as `tests/test_joined_path_dimension_names.py` does.

- [x] 1.1 `tests/test_dev2783_dimension_alias.py`: grouped and raw-row `{"field": "orders.id", "alias": "orders_id"}`
  and `orders.amount`/`orders_amount` return those columns; root-relative `{"field": "id", "alias": "id"}` returns
  `id`. Verify: fail on `fdb5a940e` (columns `orders.id`, `orders.amount`, `orders.id`).
- [x] 1.2 Same file: stage `s` with the `orders_id` alias read as `s.orders_id` executes; read as `s.id` fails with
  `UnknownReferenceError` listing `orders_id`. Verify: both fail today (reversed outcome).
- [x] 1.3 Same file: `customers_region_id` on `customers.region_id` with `revenue`, single query and across stage `cr`
  — rows `(1, 160)`, `(2, 50)`. Verify: fails today.
- [x] 1.4 Same file: static vs compiled names — a query-backed dataset whose query declares the `orders_id` alias
  lists column `orders_id` without compiling (the static stage-output-names reader), and a query over it reads that
  column. Verify: fails today.
- [x] 1.5 Same file: parity — with `customers_region_id` / root-relative `customer_id`-on-`customer_id` versus alias
  `x`: same inferred population, same rows, same errors under every `to_many_handling` mode; plus the unrelated-dataset
  check and schema-drift attribution reading the entry's references alike. Verify: fails today on the population or
  row comparison where the old path differed.
- [x] 1.6 Same file: refinement parity — a saved query with `{orders.id, alias: orders_id}` refined with the same
  entry, with alias `oid`, and with unaliased `orders.id`, each merging/executing as the `pk`-aliased saved query does
  with `pk` in place of `orders_id`. Verify: fails today.
- [x] 1.7 Same file: deprecated `{"expression": "orders.id", "name": "orders_id"}` keyed `orders.id`,
  `{"expression": "orders.id", "name": "oid"}` keyed `oid`, each with a `deprecated_input` warning naming
  `expression`. Verify: passes today (pins kept behaviour).
- [x] 1.8 Same file: SLayer SQL `SELECT orders.id AS orders_id FROM orders GROUP BY 1` returns `orders_id`. Verify:
  passes today (pins kept behaviour).
- [x] 1.9 `tests/test_dev2783_stored_alias_migration.py`: raw stored dicts, each at its stored version, with stage
  `s` declaring `{"field": "orders.id", "alias": "orders_id"}` and a later stage reading `s.id` — a saved query
  (`SlayerQuery` v25), a query-backed dataset at v36 and one at a version before the derived-names step (v32), a
  memory's query (`Memory` v19), and an Ossie document whose SLAYER payload holds the source queries — load with no
  warnings, run keyed as before, and dump without the alias; a fresh (versionless) dict keeps the alias. Verify: the
  dump assertions fail today (alias kept); after 2.1 alone the stored runs fail (until 2.3–2.5).
- [x] 1.10 `tests/test_migrations.py`: `CURRENT_VERSIONS` is `SlayerQuery` 26, `SlayerModel` 37, `Memory` 20, and
  the new steps are registered stored-only. Verify: fails today.
- [x] 1.11 Align existing tests that pin the old no-op alias, if any surface — approval request to the user per file
  (none known: the `<parts>_` aliases in `test_dev2501_carried_measures.py`, `test_ossie_shapes_query_entries.py`,
  `test_dev2217_ossie_precedence.py` already expect the alias honoured). Verify: `la-affected-tests` scope green.
- [x] 1.12 `tests/test_dev2783_stored_alias_migration.py`: a v32 dataset whose second stage over `s1` declares
  `{"field": "s1.sum_amount_1_2", "alias": "s1_sum_amount_1_2"}` loads silently and dumps that dimension as
  `s1.amount_1_sum_2`. Verify: fails before 2.8 (dumps the alias).

## 2. Implementation

- [x] 2.1 `slayer/core/query.py`: `QueryDimension.is_computed` is `ref is None or alias is not None`. Verify: 1.1–1.6
  pass.
- [x] 2.2 `slayer/engine/bind_inputs.py`: drop the joined-population `aliased` flag in `_declared_dimension`;
  `slayer/engine/legacy_references.py`: drop `_noop_alias` and its uses in `_live_aliases` and
  `_Converter._dimension`. Verify: 1.1–1.6 and the joined-population tests named in 1.11 pass.
- [x] 2.3 `slayer/core/vocabulary.py` `dimension_entry`: the `{expression: E, name: N}` spelling drops `name` when `E`
  is a reference and `N` equals its parts joined by `_`. Verify: 1.7 passes after 2.1.
- [x] 2.4 New `slayer/storage/noop_alias_migration.py` (stored-only): `SlayerQuery` v25→v26 drops each such alias in
  every stage, nested source query and inline dataset; `SlayerModel` v36→v37 marks `source_queries` stored;
  `Memory` v19→v20 marks the bundled query stored (`quoted_names_migration.py` pattern); register it in
  `slayer/storage/migrations.py` and bump `CURRENT_VERSIONS`. Verify: 1.9 (saved query, v36 dataset, memory,
  Ossie payload) and 1.10 pass.
- [x] 2.5 `slayer/storage/derived_names_migration.py` `_as_query`: read a nested stage at the version after its own
  step, so later steps (2.4 included) still apply, instead of the current version. Verify: 1.9's v32 dataset passes;
  `tests/test_dev2102_stored_upgrade.py` and the derived-names tests stay green.
- [x] 2.6 Docstring of `is_computed` and any comment naming the old rule updated (terse). Verify: `ruff`, `basedpyright`
  baseline, `la-arch-check` green.
- [x] 2.7 Docs: grep `docs/` for a description of the old no-op alias (none known); `docs/concepts/` alias wording
  stays "the result key". Verify: grep shows no stale description.
- [x] 2.8 `slayer/storage/rank_direction_migration.py` `_rewrite_dimension`: a rewrite that changes a dimension's field
  drops an alias that was a no-op for the old field. Verify: 1.12 passes; the stored-upgrade tests stay green.

## 4. Review fixes

- [x] 4.1 `slayer/storage/noop_alias_migration.py`: keep every dimension alias of a query whose population is a joined
  relation, and leave a joined-relation population unstamped. Verify: a stored v25 query over a joined population
  loads (it failed with "Unknown key 'version'"), keyed `o_id` for `{o.id, alias: o_id}` and `o.id` for `o.id`.
- [x] 4.2 `slayer/engine/bind_inputs.py`: an aliased reference keeps the opaque-grouping refusal. Verify: grouping by
  `{t.p, alias: t_p}` and `{t.p, alias: pk}` on an `Opaque` field raises `DimensionTypeError`, as `t.p` does.
