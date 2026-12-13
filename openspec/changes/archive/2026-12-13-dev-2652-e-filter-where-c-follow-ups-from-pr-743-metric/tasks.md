Acceptance cases for every task are in design.md › Items. Item 5 fixture: customers 1→3 orders, 2→1, 3→none;
credits 10/20/40 (`tests/_engine_helpers.seed_tables` / `seeded_exec_engine`, DuckDB and SQLite). Items 3/4 use the
orders fixture of `tests/_dev2420_fixtures.py`.

## 1. Tests (pr-tests stage; each must fail on the current code, except the "unchanged" guards)

- [x] 1.1 Item 1: `metric_dependency_problems` cases (filtered cycle, `AGG(a)` filtered cycle, unknown filtered metric,
  condition non-field with `fields`, window function input) — verify they fail before the fix
- [x] 1.2 Item 2: `filtered_spans`, stored `AGG(…) FILTER (…) BETWEEN 1 AND 2` save + value, `respell_references`,
  usage-feature count, OSI exporter `_with_agg`, `literal_comparisons`, `walk_parsed_refs(conditions=False)` over a
  shared `BETWEEN` node
- [x] 1.3 Items 3/4: `weighted_avg` / `corr` with aggregate-valued parameters, `orders.tot FILTER`, inline window
  `FILTER`, row-level window refusal, aggregate-valued aggregation / window / transform keys, nested
  `(E FILTER d) FILTER c`, joined-dataset conditions — each equal to its written-out form
- [x] 1.4 Item 5: `error` and `associate` cases for `orders.one`, `orders.kst`, a related-only derived field, and
  `partition_by=orders.one` with and without the dimension; unchanged guards (host constant, grain-member derived
  field, cyclic derived field)
- [x] 1.5 Item 5b: constant `partition_by=customers.cone` with no dimensions (both modes, dry-run SQL), beside
  `customers.customer_key`, and as the dimension
- [x] 1.6 Item 7: `metric_text_at_path` cases at `customers` (filtered, parenthesised, transform, window, method-call
  twin); `tests/test_canonical_text_quoting.py` stays green

## 2. Parse-tree walkers (item 2)

- [x] 2.1 `walk_parsed` and `walk_parsed_refs` visit each node object once, by identity; retire the `BETWEEN` guard in
  `respell_references` — verify 1.2 passes
- [x] 2.2 Audit every `walk_parsed` / `walk_parsed_refs` caller (LSP find-references) for reliance on repeated
  occurrences; record any found and stop for a ruling — verify the audit lists no caller needing repeats

## 3. Saved-metric checks (item 1)

- [x] 3.1 `_metric_refs`: explicit `Filtered` (operand as metric context; condition via the aggregation-`FILTER` input
  rule) and `WindowCall` (function) cases — verify 1.1 passes

## 4. FILTER distribution (items 3, 4)

- [x] 4.1 `_FilterDistribution.visit`: descend into every semantic child (aggregation: source, args, kwargs, partition
  keys, ranking key — never its own `FILTER`; other keys: `map_children`); condition and count only aggregations that
  read rows; `AttachedKey` opaque — verify 1.3 passes

## 5. Grain determination (items 5, 5b)

- [x] 5.1 `undetermined_witness`: a derived field failing its own determination whose definition reads no column of
  its own dataset takes a `*` at its own path as an operand; a field on the anchor dataset passes — verify 1.4 passes
- [x] 5.2 Partition-key binding: drop every key the empty grain determines (`[k]` → `[]`) before naming and planning —
  verify 1.5 passes

## 6. Re-rooter (item 7)

- [x] 6.1 One total `onto_path` (every reference and `*`, any depth, quoting kept); `metric_text_at_path` and the
  method-call twin use it; retire `_onto_path` / `_onto_path_node` — verify 1.6 passes

## 7. Help text (item 6)

- [x] 7.1 Reword `slayer/memories/help_content/04_transforms.md` line ~35 to the design.md wording — verify by reading

## 8. Gates

- [x] 8.1 Local test scope per `/la:pr` (`la-affected-tests --base main` + goldens/snapshots this touches) passes
- [x] 8.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline),
  `poetry run la-arch-check` pass
