## Context

See proposal.md for why. Measured on `main` @ 8a8eed653 with the rentman store (the `slayer/` folder of the DEV-2948
worktree of `rentman-mock-data`: its YAML documents copied into `<base>/semantic_models/rentman/`, a `YAMLStorage` on
`<base>`, one DuckDB datasource `rentman` on `:memory:`), through
`SlayerQueryEngine.execute_sync(query=..., dry_run=True, variables={"as_of": "2025-06-30"})`, the query being the
dataset as `population` with every field as a dimension. Second-call times:

| Dataset | Fields | `main` | With the three probe fixes |
| -- | -- | -- | -- |
| `mart__monthly_customer_data` | 73 | 5.5 s | 2.2 s |
| `mart__kpis_and_targets` | 115 | 12.6 s | 6.4 s |
| `mart__workspaces` | 72 | not measured | 10.9 s |
| `int__monthly_customer_data` (SQL source) | 79 | not measured | 4.4 s |
| `truth__events` (table) | 18 | 1.2 s (first call 2.3 s) | 0.5 s |

The probe fixes (reverted) were: one store load per bundle build, one `select`/`group_by` call per clause, and a
cached `datasets_by_name`. The SQL length was unchanged.

cProfile of `mart__monthly_customer_data` on `main` (11.3 s under the profiler), by cause:

1. **Store copies.** `bundle_builder._collect_referenced_datasets` → `_load_datasource_peers` calls
   `storage.load_datasets` 16 times through `_DatasetReadCache`, which caches per dataset but calls the store each
   time; `storage/base.py::_loaded_datasets` deep-copies every document dataset (`_handed_out`): 480 copies, 2.1 s.
2. **Builders per column.** `generator.py` loops `x = x.group_by(k)` (146 calls, 2.5 s), `x = x.select(c)` (0.4 s),
   `x = x.order_by(t)` (77 calls, 2.2 s on `int__monthly_customer_data`); each call deep-copies the SELECT so far.
3. **Derived facts per lookup.** `ResolvedSourceBundle.datasets_by_name` is a property running `with_list_children`
   on each of 4,275 reads (1.05 s); `relationship_walker._terminal` runs it per call (11k calls, 5.7 s on
   `mart__workspaces`) and `list_child_name` scans every dataset; `models.declared_columns` (called per
   `naming.windowed_column`), `zoned_reads.field_for_column` and `effective_default_time_dimension` (157k calls on
   `mart__workspaces`) rescan every field; `source_names.looks_like_query` rescans an 8 KB source text per call
   (0.6 s). These drive 200k calls each of `is_base` / `definition_sql` and 1.6M pydantic private-attribute reads.
4. **Repeated binding.** `plan.bind_read_datasets` runs up to 11 times per statement and rebinds every dataset each
   time (`bind_dataset` → `ir/variables.substitute_dataset_sql_surfaces` → `sql/mode_a_variables.bind_mode_a`, 233–332
   calls, 2.3 s on `mart__workspaces`); `reference_closure._fragment_paths` re-expands the same derived reference
   (`field_expansion.expand_derived_refs_sync`, 84–100 calls, 1.0 s).

Applicable principles: engine P3 (storage is consulted once; the binder is a deterministic function of parsed, scope
and bundle — the statement memo is an output-only cache, as DEV-2580 D2 settled), system §3.4 / sql P1 (SQL stays
sqlglot AST), system §3.6 (pydantic models, never dataclasses), system §3.14 (carriers hold, never re-check), engine
P9 (no new arrow among the engine's children).

## Goals / Non-Goals

**Goals:**

- Compile output (SQL text, warnings, errors, read notices, recorded traversals, minted-name records) byte-identical
  before and after.
- The four cause classes removed, each at its cause, each pinned by a count-based test that fails on `main`.
- Before and after timings measured and reported; what follows is decided from them.

**Non-Goals:**

- Reuse across queries (a statement cache, or reuse of a query-backed dataset's planned stages): considered, not
  taken now; decided after the numbers.
- A no-copy hand-out from the store: DEV-2236.
- Plan fingerprints and plan key walks: DEV-2582.
- Result caching (DEV-1587, DEV-2823), the Rust port (DEV-2100), CLI start and search time (DEV-2899).
- A time target, and wall-clock budgets in tests.
- Caching `is_base`, `definition_sql` or `physical_name` on the field.

## Decisions

**D1 — No reuse across queries in this change; one compile is made cheap.** Weighed: an engine-level cache of the
compiled statement (only identical repeats hit; the key needs a "store unchanged" signal that `graph_fingerprint()`
does not give by default, and cannot see live column types); reuse of each query-backed dataset's planned stages (the
spliced plan depends on its statement: minted names, per-statement producer interning). **(user)**

**D2 — One store load per statement; the store's hand-out copies stay.** The statement scope remembers the store's
`(loaded, failures)` pair per `(data_source, exclude)`; every bundle build's `_DatasetReadCache` and `naming_datasets`
read through it. `_handed_out` and `_peers` are unchanged. Weighed: the engine reading the store's datasets shared and uncopied — zero copies, but an in-place edit
during planning would corrupt the store's index; that question belongs to DEV-2236. Statement scope over bundle-build
scope: on `main` the naming reads and each splice's own bundle build load the store again. **(user; the failures pair
per (codex))**

**D3 — One builder call per clause, default copying; `copy=False` only at sites still hot afterwards.** Each loop
`x = x.<builder>(item)` in `slayer/sql` becomes one variadic call. sqlglot appends variadic items in order with no
de-duplication, as repeated calls do. After the re-profile, a site still above 5% of compile time may take
`copy=False`, only where its arguments are built fresh at that site and the instance is owned there: `copy=False`
also stops copying the arguments, so a node passed to two clauses would be shared with one `parent`. The sites are
listed in tasks.md §3. Weighed: default copying only; `copy=False` everywhere the tree is owned. **(user; the site
list per (codex))**

**D4 — Done when the four classes are removed and the speed-up is measured.** Next steps are decided from the
numbers. Weighed: a time target; a 5% cause rule with a check-in. **(user)**

**D5 — Derived facts live in the existing statement-scoped memo.** `relationship_walker.relationship_graph_memo`
(opened in `QueryEngine._plan_and_render_statement`) and `graph_memoised` also serve the facts of cause 3, keyed by
object identity, each entry holding strong references to its key objects; outside a scope nothing is memoised.
Follows DEV-2580 D2, which rejected caches on the dataset instance as going stale after in-place edits. **(default)**

- `datasets_by_name`: keyed on the identity of the population and of each referenced dataset, in order. The memo
  holds the map; every read returns a fresh dict. **(fresh dict per (codex))**
- `with_list_children` and `list_child_name`: one build per universe.
- `declared_columns`, the column-to-field map behind `field_for_column`, the table of windowed names behind
  `windowed_column`, `effective_default_time_dimension`: one build per dataset object. A lookup that records a side
  effect records it on every call: `windowed_column` still calls `record_minted` on a hit. **(mint replay per
  (codex))**
- `outside_quotes` / `looks_like_query` are pure functions of their arguments: a bounded LRU of 16 entries keyed on
  the text, the dialect and `strings`. **(key and bound per (codex))**

**D6 — Binding and expansion are memoised on every input, replaying their records.** **(codex)**

- `bind_dataset`: keyed on the dataset's identity, the layers' contents, `strict_mode_b`, and the bundle's
  `datasource_type` and `dialect` (all it reads of the bundle). **(user)**
- `expand_derived_refs_sync` under `_fragment_paths`: keyed on every semantic input — the dataset's identity, the
  fragment (a definition or a filter), `owner_path`, `anchor_relation`, the dialect, `sibling_first` and the universe.
  The pure result is cached; the crossed and read paths it reports are replayed into the caller's sinks on every hit.
- A site whose result depends on something that cannot be keyed, or whose side effects cannot be replayed, is left
  unmemoised and listed in the report.

**D7 — Tests assert counts at small width, never wall-clock.** The issue's "benchmark test" is met by linear-growth
count tests on a synthetic wide query-backed dataset at widths N and 2N, sized to the smallest N where `main`
overruns the bound. Follows DEV-2580 D8. **(default)**

**D8 — Unchanged output is tested memo-on against memo-off.** Each memoised function is compared inside a scope
against outside one: equal result, traversal record and minted record. One statement-level test compiles
representative queries (wide, list field, derived field, multi-stage) with the statement memo on and off and compares
SQL, warnings and read notices. The builder changes and the single store load are not behind the memo: existing
goldens and the base-against-HEAD SQL comparison of the measurement step guard them. Codex asked for a baseline
comparison inside the suite; the repository cannot hold the old code as a baseline. **(codex, narrowed (user))**

**D9 — `skip_specs: true`**: no requirement changes. **(default)**

**D10 — No arc42 or model edit.** The change makes code comply with engine P3; no principle forbids anything needed.
**(default)**

**D11 — The rentman store is used for measurement only, never as a test fixture.** It lives in another repository.
**(default)**

## Risks / Trade-offs

- [A dataset edited in place during one statement's planning would serve a stale index] → the same risk DEV-2580 D2
  accepted; planning derives datasets by `model_copy`; a test shows a `model_copy`'d dataset misses.
- [A memo hit skips a recorded side effect] → D5/D6 replay records on every hit; D8's tests compare the records.
- [A variadic builder call or `copy=False` changes the emitted SQL] → existing goldens; a test renders an expression
  used in both SELECT and GROUP BY; the measurement step compares base and HEAD SQL on seven wide queries.
- [The four classes do not bring the wide marts near the time DEV-2948 needs] → D4: the numbers are reported and the
  next step is decided from them.
- [An incomplete memo key] → D6 keys on every input; tests cover strict against non-strict binding, two dialects,
  two datasource types sharing a dialect, one field at two paths, and a filter against a definition.
