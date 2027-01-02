## Context

See proposal.md for the symptom. `project_untrusted_hops` walks only the selects that exist when it starts. A
projection's `_inner` builds a new body holding the subtree's joins; a marked join absorbed into that body stays marked
and is projected by a later call (`_finish_statement`), which re-infers the body's grouping from its `WHERE`,
`GROUP BY` and `DISTINCT` list. The body's grouping is its rank window's `PARTITION BY`, so the later pass classes the
to-many dataset's filtered and grouped columns as other reads and takes them from one representative row.
`_hops_projected` therefore also hands relation sharing bodies that still hold an unprojected hop.

Principles: semantics Axiom 4 (the projection's licence is one row per duplicated to-one target), Axiom 14, Law 3,
Law 6; sql P1, P6 (declared, never rediscovered), P9; system P4, P16. No arc42 or model edit.

## Goals / Non-Goals

**Goals:**
- A nested projection's grouping includes its enclosing projection's, at any depth and for sibling nested hops.
- One call of `project_untrusted_hops` leaves no marked join in the statement.

**Non-Goals:**
- Building projections bottom-up over the join tree from the plan's hop kinds and read roles (the issue's fuller form).
- Any change to name minting, null-extension or filter placement of a projection.

## Decisions

1. **Nested projections finish in the same call, grouping handed down as an argument.** `_inner` projects every marked
   join of the body it builds before wrapping it, passing the body's grouping: the rank window's `PARTITION BY`
   expressions, or the select list of a `DISTINCT` body. `_project_select` and `_Projection` take it and
   `_grouping_parts` adds it. Alternative weighed: mark the rank window in sqlglot `meta` and let the later pass read
   its `PARTITION BY` — keeps a second pass that must recognise a mark, and sharing still compares non-final bodies.
   (user)
2. **The grouping is handed down as the live tree nodes, not copies.** A sibling nested projection renames columns in
   place; copies would name columns that no longer exist. (default)
3. **The fuller bottom-up rebuild stays out of scope**, as the issue states. (default)
4. **The behaviour is pinned as scenarios on the existing requirement**, not a new one: it already says clean data
   gives the same result trusted or not, and the bug violates it. (default)
5. **No arc42 edit**: existing principles already forbid the behaviour. (default)
6. **Execution tests run on SQLite and DuckDB**, the engines the requirement's scenarios name. (default)
7. **Null-extension and filter coverage under nesting**: execution tests with an unmatched row at each level, a filter
   that does not reject NULLs and a dimension alone, in both stored orders, each compared with the trusted run. (codex)
8. **A unit test on the rank path**: a hand-built statement whose enclosing body has grouped and other reads; the
   nested projection groups the to-many dataset's columns and the rank window's `PARTITION BY` and `ORDER BY` read the
   renamed columns. (codex)
9. **rejected (codex): the rank window's `ORDER BY` copies keep stale aliases.** The window is a select expression of
   the body, so the nested projection renames the columns of both lists; decision 8's test pins it.
10. **rejected (codex): a shared name allocator across nested projections.** Each projection reuses minted names in a
    scope of its own by design, every projected name is read back qualified by its projection's alias, and the emitted
    names do not change.

## Risks / Trade-offs

- [A nested projection mints names against the identifiers of the statement its call received, a CTE entry rather than
  the whole statement] → names are scoped to the projection; the golden-SQL suites guard emitted names.
- [A test of decision 7 exposes a different wrong result] → stop and ask the user; never fix, xfail or narrow it
  unasked.
