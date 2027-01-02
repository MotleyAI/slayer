## Why

An aggregate homed on one alias of a written join (`AGG(SUM(o.amount))`, `AGG(o.revenue)`) is computed through that
alias's own rows: a `SELECT DISTINCT` of them out of the joined relation, a re-join to the relation, a `GROUP BY` per
home row and a join back. When the join provably repeats none of those rows, on keys the database enforces or that
are unique by construction, the same numbers come from aggregating the joined relation's rows directly. Measured on
DuckDB at 10M orders: 1.088 s today against 0.343 s.

Planning found a defect in the proof the lowering reads: a pin is accepted through an alias that an outer join pads
while keeping the pinned alias's row, so `orders o CROSS JOIN customers c LEFT JOIN orders o2 ON o2.id = o.id AND
c.id = o2.customer_id` counts every order in every region with no `associated` warning, is accepted under
`to_many_handling: "error"`, and its plain `SUM` carries no `repeated_rows` warning (reproduced on `bc6d8155e`).

## What Changes

- An aggregation whose aliases' trusted pins reach every alias of the joined relation is computed over the joined
  relation's rows on which its aliases are present. Rows, warnings and mode outcomes are unchanged. Every aggregation
  kind but a source measure lowers.
- A pin is **trusted** when every key it rests on is unique by construction or enforced by the database.
- A pin through an alias that an outer join pads while keeping the pinned alias's row no longer holds, unless that
  join pads every alias the aggregation reads. Such a query now carries its `associated` or `repeated_rows` warning
  and is refused under `"error"`.
- A statement emits a relation only when its result reaches it, and computes an alias's row identity only when
  something it reads needs it.
- `architecture/semantics.arc42.md`: Axiom 16 and Law 6 each gain one clause (design decisions 4 and 5).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/joined-relations`: the pin proof fails closed under an outer join that pads a pinning alias and gains
  trust; a new requirement states the lowering over the joined rows and which relations a statement reads.

## Impact

- `slayer/core/models.py` (`RowRepetition`), `slayer/engine/cardinality/`, `slayer/engine/repeated_rows.py`,
  `slayer/engine/joined.py`, `slayer/engine/compile/`, `slayer/ir/planned.py`, `slayer/sql/` (the joined relation's
  renderer and CTE assembly).
- Emitted SQL changes for joined queries; goldens pinning it are re-blessed. No API or stored-format change.
- `docs/`: the joined-relations section says when an aggregate through an alias runs over the joined rows and how to
  record an enforced key.
