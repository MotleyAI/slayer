## Context

DEV-2913: `SELECT e AS tag, SUM(orders.amount) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` fails with
`no column 'orders.amount'`. Probes on `4fa211016` found three layers under it:

1. **Name resolution** in a joined `FROM` (an unqualified dotted name is not read as a path). Done in DEV-2914's PR.
2. **Which dataset declares the relationship decides whether a path resolves.** Two places copy "the relationships
   declared on this dataset" by hand:
   - `_alias_dataset` (`slayer/engine/joined.py`) gives a joined alias's rows only `operand.relationships`. With the
     relationship declared on `orders`, `c.orders.amount` over `customers c` fails ("hop 'orders' does not resolve
     from dataset 'c'"); declared on `customers`, `o.customers.name` over `orders o` fails the same way. The same
     builder makes the rows of an alias a raw-row stage carries.
   - `catalog_dataset` (`slayer/engine/slayer_sql.py`) builds `CatalogDataset.paths` and `.relationships` from
     `dataset.relationships`. `SELECT orders.customers.name FROM orders` and `UNNEST(c.orders)` are refused by the SQL
     layer while their native queries run.
   A plain population follows a relationship from either end (`neighbors`, `slayer/core/relationship_walker.py`), and
   a stage inherits edges in both directions (`inherited_edges`, `slayer/engine/stage_edges.py`).
3. **A naked aggregate over a to-many path** in a joined `FROM` is restated over the join's raw rows
   (`slayer/lang/staged_joins.py`), its argument a raw-row column, which a fanning path cannot be:
   `DistinctDimensionValuesError`, with a fix that does not name the spelling that works.

Principles that apply: semantics Axiom 16 and Principle 1 (anchored references, ambiguity refused, canonical paths);
engine Principles 3, 5 and 9; system Principles 16 and 17. No arc42 file changes.

Fixture for every figure: `tests/_list_fix_fixtures.py` plus order `(3, customer 1, 5.0)`. "Declared on orders" is
the fixture as is; "declared on customers" removes it and declares `customers → orders` one-to-many on
`id = customer_id`.

## Goals / Non-Goals

**Goals:**

- A path beyond a joined alias, natively and in SQL, follows a relationship from either end.
- DEV-2913's statement returns `(a, 15.0)`, `(b, 35.0)` written with `AGG(SUM(…))`.
- An unqualified reference several aliases reach is refused in every position.
- The naked-aggregate refusal names the working spellings.

**Non-Goals:**

- The name-resolution rule for an unqualified path in a joined `FROM` (DEV-2914). This change does not edit
  `slayer/lang/bind.py`, and edits `slayer/lang/scope.py` only in the `UNNEST` path walk DEV-2914's PR left there
  (tasks 3.2).
- Any new reading of a naked aggregate over a path; the to-one figures; the dependence of a non-duplicate-sensitive
  aggregate on its sibling select items; the single-`FROM` versus join mismatch (all DEV-2841, comment posted there).
- The join restriction of an ungrouped measure past an alias (DEV-2834).
- Listing inverse relationships in `DESCRIBE` or discovery.

## Decisions

1. **Scope split with DEV-2914.** Its PR carries the name-resolution rule; this branch builds on it after it merges.
   Options: fold all of DEV-2913 into that PR; split; do all here. Taken: split. `(user, relayed by the DEV-2914
   session)`
2. **Naked `SUM` is SQL's operator, `AGG(SUM(…))` the SLayer meaning.** Options weighed: A, only a to-many path
   aggregate is read as the measure; B, every path aggregate is (a review subagent's recommendation from Axioms 2.1
   and 4 and Law 3); C, no new reading, the to-many case refused with the `AGG` fix. Taken: C, the rest to DEV-2841.
   `(user)`
3. **Inverse relationships are fixed on both sides**, engine and SQL catalog; listings unchanged. Alternative: engine
   only. `(user)`
4. **DEV-2834 is not fixed here**; its ungrouped case is a strict xfail in this suite. Alternatives: leave it
   untested; fix it here. `(user)`
5. **The ambiguous unqualified aggregation source is fixed here**, refused as the dimension is. Alternative: file a
   new issue. Reason: this change moves models with the relationship declared on the far side from an
   `unrelated_dataset` warning into that silent case. `(user)`
6. **The unaliased-operand `TypeError` is fixed here.** The issue's own statement has no alias on `customers`.
   `(default)`
7. **One inheritance rule.** Alias rows get their edges from the rule stages use (`inherited_edges`), not from a
   second copy. A prototype by monkeypatch (StageFields passing every readable operand field through, root the
   operand, the bundle's datasets as the universe) returned every native figure of the delta specs under both
   declarations and with a named relationship. `(default)`
8. **The refusal's fix names both `AGG(…)` and the `UNNEST` operand**: the second is right even where DEV-2834
   bites. `(default)`
9. **Refusals touched here name no minted relation** (system Principle 17). `(default)`
10. **The alias's grain is its row identity**, not `primary_key`: a keyless operand, a grouped stage (grain in
    `unique_keys`) and a raw-row stage each have another identity. `(codex)`
11. **No relationship an alias follows today is lost.** `inherited_edges` drops an edge whose condition it cannot
    restate for a stage (`_stage_condition` returns `None`, `as_of` included). For an alias the rule must carry such
    an edge as the current copy does. `(codex)`
12. **The catalog gets traversal edges beside its listed relationships.** `_PathHead.reached` walks
    `CatalogDataset.relationships`, which `DESCRIBE` also lists; the either-end edges live in a separate field, with
    inverted pairs and cardinality and the target's model. `(codex)`
13. **Route regressions are pinned**: a self-join, a join whose path target is also an alias, parallel relationships
    between two datasets, the time-spine axis edge, a stage operand, an extension relationship. `(codex)`
14. **Name retention is pinned** by the named-relationship scenario. `(codex)`
15. **The `TypeError`'s cause is diagnosed before any fix is written**; a remaining unsupported shape raises a typed
    error. `(codex)`
16. **The remedy carries the path and the aggregate as written**; the refusal is asserted run, dry-run and
    described. `(codex)`
17. **One scenario with repeated list elements and a NULL relationship key.** `(codex)`
18. **Six existing test files are regression targets** (tasks 1.9). `(codex)`
19. **Asserting the refusal through every SQL door: rejected** `(codex)`. Every door converts through one function,
    pinned by `tests/test_law_one_sql_front_end.py`.

## Risks / Trade-offs

- **More edges on alias rows can add routes** → a query that resolved by "its only route" may turn ambiguous. The
  regressions of decision 13 pin the shapes; a route change in an existing test is a stop-and-ask, never a silent
  re-bless.
- **A dataset read as unrelated today becomes related** when the relationship reaching it is declared on it →
  figures change from a product (with its warning) to the associated figure. Intended; called out in the proposal's
  Impact and in the docs.
- **`AGG(SUM(<path>))` without `GROUP BY` or `WHERE` is still wrong** until DEV-2834 → the fix names the `UNNEST`
  operand too, and the xfail pins it.
- **Both this change and DEV-2914's edit `slayer/lang/lower.py`** → this branch merges `origin/main` with that PR
  before any code is written (tasks 0.1).
