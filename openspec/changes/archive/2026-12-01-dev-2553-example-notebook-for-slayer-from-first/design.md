## Context

The post draft is `external-brain-prototype/SLayer blog series/2 Expressions - fields, aggregates and grain.md`
(notes vault). The part-1 notebook (`docs/examples/18_first_principles/first_principles_nb.ipynb`, DEV-2534) is the
template: same setup cell, `run()` helper, warnings-as-errors and assert-in-notebook style.

A probe on `main` (487c2de4f) against the 3-year notebook demo ran every query of the draft:

- all run; the three refusals raise `ComputedDimensionError`, `UnsafeRelationshipInputError` and
  `PositionTypingError` (all in `slayer.core.errors`);
- inline re-aggregation, the two-query list and the hand-written SQL return identical values for the 5 stores with
  orders;
- `count(customers.*)` by `stores.name` under the 5,000 filter raises `AssociatedGrainWarning` (customers shop at
  several stores, so cells overlap); `count_distinct(orders.customer_id)` returns the same values with no warning;
- `partition_by=[stores.name, customers.id]` raises no `AssociatedGrainWarning`;
- only Los Angeles has no orders (the draft's 2-year tables show two such stores);
- items-with-tax vs order total: worst store San Francisco at 0.046%;
- the hand-written DuckDB SQL (read-only `with` connection on `setup_jaffle.DB_PATH`) runs fine after engine queries
  in the same process.

No `slayer/` code changes, so no architecture element or arc42 principle applies.

## Goals / Non-Goals

**Goals:**
- One folder for the series, notebooks named `<part>_<topic>_nb.ipynb`.
- Every query of the part-2 post runs in the notebook, in the post's order, with saved outputs.
- Every claim the issue lists is a plain `assert` (or an expected-exception check), and no check can pass on an empty
  result.

**Non-Goals:**
- No `.md` companion page and no docs nav entry.
- No separate pytest for the claims.
- No change to the post itself (DEV-2552; the required changes are posted there).
- No count assertion on the 5,000-filter query.

## Decisions

1. **One folder for the series, notebooks named by part number** (user): `1_semantic_layer_nb.ipynb` (renamed from
   `first_principles_nb.ipynb`, content unchanged), `2_expressions_nb.ipynb`. Alternative: keep the issue's
   `expressions_nb.ipynb` next to `first_principles_nb.ipynb`. Numbered names list the folder in series order and map
   each file to its post; nothing links to part 1's old path.
2. **Folder stays `18_first_principles`** (default): it already names the series.
3. **One `NAV_EXEMPT` entry per notebook**, not a folder-prefix exemption (default): the guard's logic is unchanged.
4. **The 5,000-filter query uses `count_distinct(orders.customer_id)` instead of `count(customers.*)`** (user).
   Alternative: keep `count(customers.*)` and expect `AssociatedGrainWarning` locally in that cell. The warning is a
   correct part-6 topic (association) that part 2 cannot explain; the switch gives the same values with no warning
   and keeps the global warnings-as-errors.
5. **No count assertion on the 5,000-filter query** (user): its claim is that filtering by an aggregate is legal,
   which running it shows; a comparison with SQL would assert something the post does not claim.
6. **Post changes go in a comment on DEV-2552 and a message to its session** (user): done during planning.
7. **Tax tolerance is 0.1%, as in the issue** (default), not the draft's "0.05%" wording; the prose is DEV-2552's.
8. **The share query keeps the draft's `stores.regions.name = 'Northeast'` filter** (default): the post is the source;
   the issue omits it.
9. **`partition_by=[stores.name, customers.id]` stays as drafted** (default): no `AssociatedGrainWarning` in the probe.
10. **The hand-written SQL runs in the post's order** (default), not first as in part 1: the probe shows no DuckDB
    connection clash after engine queries.
11. **The stores-without-orders section asserts every store in `stores` is listed and at least one has no orders**
    (default), so the claim cannot hold vacuously.
12. **The draft's "two of six" is not asserted** (default): the notebook demo has one store without orders; the prose
    is DEV-2552's.
13. **Every per-store check first asserts the result covers exactly the stores with orders** (codex): the opening
    bounds, the three-way re-aggregation comparison and the tax check otherwise pass on an empty result. The expected
    set is `SELECT DISTINCT s.name FROM orders o JOIN stores s ON o.store_id = s.id` from the read-only DuckDB
    connection, asserted non-empty.
14. **The tax check asserts both metrics non-null and `order_total > 0` per store** before the relative difference
    `abs(items_with_tax - order_total) / order_total <= 0.001` (codex).
15. **Rejected (codex): run the draft's exact `count(customers.*)` filter query.** Decision 4 is the user's; the post
    changes to match (DEV-2552), so the notebook still runs the post's code.
16. **Rejected (codex): the refusal sections must keep the draft's full queries.** Already planned: section 8 keeps
    `count(orders.*)` with the computed dimension, section 9 keeps `stores.name`.

## Risks / Trade-offs

- [Demo data drift changes the numbers] → claims are asserted relationally (bounds, equality, constancy, sums to 1,
  relative tolerance), never against literal values.
- [The post still shows `count(customers.*)` or "two of six"] → recorded on DEV-2552, whose tables are regenerated
  from this notebook's outputs.
