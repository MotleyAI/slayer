## Context

See proposal.md for motivation. All code changes are in `slayer/sql/generator.py`, where a field-typed filter over attached constituents that restricts by association is lowered to a correlated `EXISTS` (`_build_semi_join_exists`), and where a plan's row attachments are rendered and joined (`_prepare_regroup_attaches`).

Reproduction on `main` at `62f46c66e` (fixtures: `tests/_dev2212_fixtures.py` seed; `tests/_dev2137_fixtures.py` `list_engine`; `tests/_dev1739_fixtures.py`):

| # | Shape | Today |
|---|---|---|
| 1 | dims `[orders.region]`, dimension `CASE WHEN orders.amount > avg(orders.amount) THEN 1 ELSE 0 END` | `ComputedDimensionError`; the filter and the `partition_by=orders.region` dimension both give North, 2 |
| 2 | population `customers`, dims `[customers.region]`, `count(customers.*)`, filter keyed by a band over `sum(orders.amount, partition_by=orders.status)` | outer `LEFT JOIN orders` + `LEFT JOIN _cm_…sum…`; EAST 2 instead of 1 |
| 3 | any render | `_gen_attached_ctes` keeps its entries; no SQL difference found |
| 4 | `count(contractors.skills.*, partition_by=contractors.skills.value) > 1` on `contractors` / on `assignments` | `AssertionError: a semi-join reading an attached value has a hop to join it beside` / `Referenced table "contractors__skills" not found` |
| 5 | `cell(rows, k=None)` on rows without `k` | matches |
| A | no population, dims `[customers.region]`, `returns.total_returns` only, filter `orders.amount > avg(orders.amount, partition_by=customers.region)` | DuckDB: `Non-inner join on correlated columns not supported`; SQLite: EAST 25 |
| B | filter keyed inline by a band over `sum(orders.amount, partition_by=customers.region)` | DuckDB: `Referenced table "_cm_…sum…" not found`; SQLite (both measures): `ON clause references tables to its right` |

Structural cause of 2, 4, A and B: one fact about an attachment is decided in two places that disagree.

- Which attachments join the plan's rows: `_joins_plan_rows` excludes semi-join-only ones, but the "read outside" set that defines semi-join-only counts the join keys of the excluded ones.
- Join order: `_grain_dependency_order` inside the `EXISTS`, plan order outside it.
- Which hops the subquery reads: `_leaf_list_predicates` looks at the conjuncts, not at the attachment joins beside them.
- How the outer row is read from a non-inner join: hops go through the spine, attachment joins read the outer alias directly.

Principles: sql P9 (fail closed), P10 and P12 (one composition primitive; attach is cardinality-neutral), P4 (join discovery is a side effect of entering a scope); semantics Axioms 4, 9 and 14. No arc42 or model edit; no capability added.

## Goals / Non-Goals

**Goals:**
- Each of the four facts above has one implementation, read by every site.
- Every scenario of the `queries/positions` delta executes with its stated values on SQLite and DuckDB.

**Non-Goals:**
- One CTE per producer across a plan and a producer inside it: DEV-2539.
- Accepting an ungrained aggregate in a computed dimension (Axiom 9 typed residue).
- Changing `_joined_in_semi_join`: with D6 the classification stays as it is.
- User docs: nothing user-facing changes except failing queries working.

## Decisions

- **D1 (user)** The correlated-join failure (A) is in scope. Weighed: in scope / separate issue / narrow the tests. Same code as finding 2, and finding 2's natural test shape cannot run on DuckDB without it.
- **D2 (user)** The join-order failure (B) is in scope. Same options. Finding 2's result-changing repro uses the inline-key shape.
- **D3 (user)** Duplicate identical producer CTEs: new issue DEV-2539 with its own worktree, out of this change.
- **D4 (default)** Finding 1 is a spec edit only. Axiom 9 makes the ungrained computed dimension a type error by design.
- **D5 (user, approved wording)** The requirement's first sentence: "A filter conjunct typed as a field over attached constituents SHALL return exactly the rows and values of the same query that instead declares the computed dimension `CASE WHEN <conjunct> THEN 1 ELSE 0 END` — each aggregate in the conjunct that declares no grain written with the query's dimensions as its `partition_by=` — and filters on it equal to 1, for every measure in the query, without projecting anything extra."
- **D6 (codex)** Fix A by de-correlation, not reclassification. Each outer-row operand of an attachment join inside the `EXISTS` is projected as a spine column and the `ON` reads that column; the spine shape is used whenever any attachment join has such an operand (today the shape is chosen from null-extended hops only, and `_spine_projection` carries hop correlation columns only). Weighed: joining the attachment in the outer body — rejected, because the `EXISTS` is also emitted inside a joined dataset's derived relation, where the outer body's joins are not visible.
- **D7 (codex)** Finding 2's set is a least fixed point: start from the attached values the plan's live row slots, aggregate slots and combined slots read; repeatedly add those read by a join key of an attachment already known to join the plan's rows; stop when stable. Semi-join-only = read across a semi-join's hops and not in that set. Weighed: dropping only the excluded attachments' keys in one pass — rejected, wrong for chains.
- **D8 (codex)** Fix B at the source: the plan's row attachments are put in grain-dependency order once, before rendering, with `_grain_dependency_order`'s rule; join specs and `_driving_relation` (which zips attachments with join specs by position) both read that order. This also covers the combined path, whose join list is `[*row specs, *shift specs]`.
- **D9 (default)** Finding 3: `_gen_attached_ctes` is saved, emptied and restored around each plan render in `_generate_from_planned_impl`, like `_gen_field_types`. Each plan already carries a row edge for every attached value its semi-joins read (`_semi_join_attach_edges`), and a probe of this scoping passed the 293 tests of `test_dev1997_*`, `test_dev2367_list_elements_across_joins` and `test_dev2426_determined_partition_keys`. Weighed: clearing the map in the two generation-cleanup sites — rejected, it leaves one map shared by nested plans.
- **D10 (default)** Finding 3's test asserts generator state (empty after a successful render with nested producers and after a failed one); no query was found whose SQL changes.
- **D11 (codex)** Finding 4: the rendered attachment `ON` conditions go through the same alias-read analysis as the conjuncts; a list hop one of them reads is not a leaf-predicate hop and stays in the subquery's `FROM`. Covers computed element keys.
- **D12 (default)** Finding 5: `cell` matches only rows that have every named column; its docstring says `__` stands for `.`.
- **D13 (codex)** A dry-run shape test on every Tier-1 dialect: no attachment join inside the `EXISTS` has an `ON` that reads an outer alias.
- **D14 rejected (codex)** A cycle guard in `_grain_dependency_order`: dependencies are the nesting of immutable key trees, so a key cannot contain itself.
- **D15 rejected (codex)** A test starting from a deliberately stale map: every write happens inside a plan render, so the top-level map is empty by construction.
- **D16 rejected (codex)** An extra spec sentence that the ungrained computed dimension stays a type error: the new scenario's THEN states it, and D5 is approved wording.

## Risks / Trade-offs

- [The spine shape replaces the flat shape for more queries, changing emitted SQL for shapes that work today] → only when an attachment join reads the outer row; the DEV-1997 suites and goldens in the local test scope show any change, and each golden difference is listed for approval before it is re-blessed.
- [Reordering row attachments changes CTE or join order in emitted SQL for plans whose order was already valid] → the ordering is stable (plan order is the tiebreak), so a plan with no inter-attachment dependency renders byte-identically.
- [A dialect other than DuckDB refuses the spine-carried form] → D13's shape test parses the emitted SQL on every Tier-1 dialect; execution on servers is CI's.
