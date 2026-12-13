## Context

See proposal.md (Why). The canonical path spells each hop by its edge name in both directions (semantics §4
Principle 1), so from `customers` the reverse hop of `orders.customer` is spelled `customer` and the allocator aliases
that `orders` occurrence `customer`. The expansion door (`_resolve_qualifiers` in `slayer/sql/field_expansion.py`)
drops a leading qualifier equal to the owner's alias (`owner_alias`) as a self-reference, so `customer.credit` in an
`orders` definition expanded at that occurrence reads `orders.credit`. Every caller of the door expands stored text —
the Mode-A door (field definitions and filters, windowed fields, dataset filters), the save-time checks, the planner's
reference closure (`slayer/engine/reference_closure.py`, which passes `owner_relation = "__".join(path)`) and the Ossie
exporter; no query text reaches it (semantics §4 Principle 2.3).

The Mode-A door (`ScopeFrame._enter`, `slayer/sql/scope.py`) also pre-scans the raw text with the lenient scanner
(`collect_root_scope_joined_paths` → `_lenient_path`), which drops a leading owner alias the same way. The expansion
already records every crossed path prefix through its crossed-path sink before it inlines a target field.

Probe (temporary edit of decisions 1 and 2, reverted): the issue query answers `(10, 10)`, `(20, 20)`, `(NULL, 40)` on
DuckDB and SQLite with a second `customers` join aliased `customer__customer`; `error` mode still raises
`AssociationError`; 1778 tests across the expansion / reference / scope modules, `tests/test_dev1745_mode_a_door.py`,
`tests/test_dev1752_subquery_scope.py` and all 2895 golden SQL tests pass byte-identical.

Principles that apply: semantics Axiom 1 (frame-local revisits: a definition is judged from its declaring dataset
alone), §4 Principle 1 (canonical paths; join aliases are internal), §4 Principle 3 (in a row definition a path from
the dataset names a field), §4 Principle 2.3 (a query carries no Mode A); sql Principle 1 (AST end to end), 4 (one
Mode-A door: join discovery is a side effect of entering, never a separate pass), 9 (fail closed). No arc42 or `.c4`
edit.

## Goals / Non-Goals

**Goals:**
- One namespace for a stored definition's qualifiers: its declaring dataset's own spelling (one leading hop at most)
  and its relationship paths. The bug class — any query alias colliding with a definition's relationship name — is
  impossible in SQL emission and the planner's closure alike.
- One relationship-path discovery in the Mode-A door: the expansion's sink.

**Non-Goals:**
- The lenient scanner over EMITTED SQL at a scope root (`ScopeFrame.materialize_for`, the generator's
  `_joined_paths_in_sql`) is unchanged: there the root relation alias is a real qualifier of emitted text.
- No docs change: `docs/concepts/datasets.md` already says a derived field is resolved from its own dataset.
- No arc42 enforcement tag is added; Axiom 1 is already enforced by `tests/test_dev2074_frame_local_revisit.py`.

## Decisions

1. **Fix the qualifier namespace at the expansion door and remove the Mode-A pre-scan**, rather than patching the
   alias comparison (e.g. preferring a relationship over the alias). The structural cause is a query-frame artifact in
   a stored definition's namespace (Axiom 1, §4 P3); the pre-scan is a second discovery pass sql P4 forbids and repeats
   the same misreading. `_resolve_qualifiers` loses `owner_alias`; `_register_relationship_paths` loses its owner
   parameters. (default)
2. **Leave the lenient scanner over emitted root SQL as is** — it reads emitted text whose root alias is real. (default)
3. **Attach to the existing requirement "Revisits are frame-local" (MODIFIED)** in `models/column-definitions`; no new
   capability. (default)
4. **Tests in a new descriptive module** (`tests/test_definition_reads_from_its_dataset.py`), executed on SQLite and
   DuckDB; no arc42 tag change. (default)
5. **No docs change** — the documented behaviour is already right. (default)
6. **The DEV-2652 strict xfail** (`test_a_field_reading_back_into_the_population`, open PR #759): if #759 merges first,
   this branch drops the marker when it merges main; if this PR merges first, the DEV-2652 session is messaged to drop
   it — its worktree is never edited from here. (default)
7. **Codex: "removing the raw pre-scan breaks the dual-scan contract" — rejected (codex).** The expansion records each
   crossed prefix before inlining, so a reference inlining to a constant keeps its path; the probe passes
   `test_dual_scan_keeps_paths_that_expansion_removes` and all of `tests/test_dev1745_mode_a_door.py`. Folded instead:
   that test is renamed and its docstring rewritten (the pre-scan no longer carries it), assertions unchanged. (user)
8. **Codex: "add a definition-vs-query resolution mode, since query expressions reach the door with a root alias" —
   rejected (codex).** Every caller expands stored text and a query carries no Mode A (§4 P2.3); a query mode would be a
   second reader with no caller. (user)
9. **Codex: test gaps — partly folded (codex).** Folded: a derived field read back (nested expansion at the composed
   owner path, `orders.cutier ≔ customer.utier`, `customers.utier ≔ upper(tier)`); a `fragment_closure` unit test that
   the closure of `orders.ccred` reached over the reverse hop includes `('customer', 'customer')` (the planner's
   closure has the same collision, fixed by the same door). Not folded: the constant-inlining case (pinned by the
   renamed dual-scan test), opaque subquery / CTE references (pinned by `tests/test_dev1752_subquery_scope.py`), a
   relation alias unlike its spelling (no query text reaches the door). (user)

## Risks / Trade-offs

- [A caller relies on the owner-alias self-qualifier for stored text it pre-qualified itself] → every caller was
  audited (Context) and passes raw stored text; the probe kept the expansion, reference, scope and golden suites green;
  CI runs the full suite.
- [JOIN order changes once the pre-scan no longer registers paths first] → the goldens were byte-identical under the
  probe; any re-bless must be ordering-only and is reviewed.
