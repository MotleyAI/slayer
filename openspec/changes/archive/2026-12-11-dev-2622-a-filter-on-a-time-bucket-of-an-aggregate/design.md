## Context

See proposal.md › Why. An attached value (`AttachedKey`, since DEV-2375 its own key kind, readable by every plan of a statement) is typed in two places today:

- **Planner**: `SlotTyping` reads the statement's `AttachTable.typings` — each value typed lazily (`AttachedTyping`) by the `SlotTyping` of the plan that minted it.
- **Renderer**: `_generate_from_planned_impl` rebuilds, per nested generation, a table from the CURRENT plan's `regroup_attach_plans` (temporal / list / boolean only, typed against the current plan's population), pushed on `_gen_placeholder_types` / `_gen_field_types` and copied into `ScopeFrame.placeholder_types` / `placeholder_elements` by `_scope_frame` and `_throwaway_frame`.

The renderer's copy predates DEV-2375 (DEV-1737, when attached values were plan-local placeholders) and is right only while a value is rendered inside its minting plan. A population filter is disposed into each producer that must honour it; a child dataset's producer then reads an attached value it did not mint. Probed: forcing the attached key's type at render makes every scenario return the hand-computed values; `_conjunct_disposition` receives the substituted bucket over the `AttachedKey`, never the aggregate's interior.

## Goals / Non-Goals

**Goals:**
- One typing for attached values (system §3.10): typed once by the minting plan, read by planner and renderer alike.
- Fail closed when a rendered plan reads an attached value its statement's table lacks.

**Non-Goals:**
- The spurious `associated` warning on the dimension spelling of a bucketed aggregate (DEV-2521's time-dimensions delta).
- Bucket granularity / time-zone checks of attached values: they run at bind time on the original keys (`bind_inputs`), never at render, and are unchanged.
- The remaining parallel type derivations of DEV-2180; system §3.10 keeps its `[target: DEV-2180]` tag.
- No arc42 / LikeC4 edits.

## Decisions

1. **Structural fix over instance fix** — retire the renderer's per-plan attached-type derivation rather than patch `bucket_operand` / `_operand_type`. (default — design bias; user: "go for the structural solution")
2. **Where the type lives: one resolved statement table (B), not on the key (A).** A (the key carries value / element / native) makes the bug class impossible but breaches python.core P1 ("a `ValueKey` identifies a value … and carries nothing else"); B obeys it and types an attached value as a field leaf is typed — by its statement context. B's remaining risk (a renderer path building field types without the table) is pinned by the parity test. (user)
3. **Acceptance extended to the class** — `year()` of the cohort in a filter, the issue's filter under populations `lineitem` and none, and a planner/renderer parity test. (user)
4. **Resolved attached type (IR).** `slayer/ir/planned.py` gains a frozen Pydantic `AttachedType`: `value: Optional[DataType]`, `element: Optional[DataType]`, `native: bool` — pure data (python.ir P1). `PlannedQuery` gains `attached_types: Dict[str, AttachedType]`, keyed by `AttachedKey.attach`. (default)
5. **Stamped once, complete, on every stage.** The planner keeps `AttachedTyping` (lazy, the minting plan's `SlotTyping`) as the one derivation; `AttachedType` is its resolved value. `plan_stages` stamps the final statement table onto every planned stage after all stages compile, so every stage carries the same complete table; a standalone `compile_stage` stamps its own registry's table. No ordering assumption: resolution happens after every value is minted. (default; codex — stamp after all stages compile, not per stage)
6. **The renderer reads one table.** The generator takes the statement's table from the planned stages it renders and asserts they carry the same one (`generate_from_planned`: its plan's). One helper composes a base field-type (and field-element) function with the table; every renderer field-type construction uses it: `_scope_frame`, `_throwaway_frame` (both building `ScopeFrame`, replacing `placeholder_types` / `placeholder_elements` with the table) and the `_gen_field_types` entry of `_generate_from_planned_impl` (feeding `_current_field_types`). Deleted: the placeholder re-derivation, `_gen_placeholder_types`, `_placeholder_types()` / `_placeholder_elements()`, `ScopeFrame.placeholder_types` / `placeholder_elements`. (default; codex — enumerate every construction path)
7. **Fail closed, by attach id.** A renderer typing read of an `AttachedKey` whose `attach` is absent from the table raises (python.sql P9); a present entry with `value=None` (NULL-only / native) returns `None`, as today. (default; codex — distinguish absent from present-None)
8. **Every attached type reaches the renderer.** Numeric and string attached values become typed at render (today only temporal / list / boolean), per python.sql P14. Changed rendered SQL is checked by executed values, never re-blessed; a pushed-filter matrix (boolean as number, DATE vs timestamp literal, integer, decimal, NULL-only) pins the coercions that depend on the type. (default; codex — partial: executed matrix folded, logical result-type assertions rejected: the filtered value is not projected, so its type is unobservable there, and P14's own tests pin emitted types)
9. **Filter disposition unchanged.** DEV-2521's pointer (`_conjunct_disposition` judges a `TimeTruncKey` as a leaf): probed, disposition receives the bucket over the substituted `AttachedKey`, so Axiom 2.3 holds; no change. (default — probe)
10. **The `associated` warning on the dimension spelling stays DEV-2521's** — its time-dimensions delta covers it. (default)
11. **Fixture** — the issue's `customer ← orders ← lineitem`, DATE order dates, executed on SQLite and DuckDB as the requirement's other scenarios. (default)
12. **Parity is by attach id.** For every `AttachedKey` read anywhere in a planned statement (root and nested producer plans), `attached_types[key.attach]` exists and equals the planner's typing of that value's original; covers several consumers with different `on` mappings, nested producers, and row and combined attach phases. (codex)
13. **Acceptance mandatory on both dialects, all three populations**, filter rows equal to the dimension route sliced. (codex)
14. **No new-attach-ordering test** — Codex suggested one where an earlier stage reads a value minted by a later stage; it cannot arise (an attached value is read only within its minting stage and that stage's producers), and decision 5's complete stamp plus the renderer's same-table assertion cover it. rejected (codex)
15. **No `AttachedType` granularity / zone fields** — Codex: the IR type cannot carry a bucket's granularity and zone. Those checks run at bind time on the original keys, never at render, and the existing re-bucketing / zone tests of `tests/test_dev2423_aggregate_time_buckets.py` keep pinning them. rejected (codex)

## Risks / Trade-offs

- [A future renderer path builds a field-type function without the table] → the one helper is the only constructor; the parity test and the fail-closed lookup surface it.
- [Rendered SQL changes where an attached numeric / string value was untyped] → affected goldens are checked by executed values; any value change is a bug to fix, not to re-bless.
- [`AttachedKey` constructed in a test without a planned statement] → such unit tests pass their own table; a missing one fails closed rather than typing `None`.
