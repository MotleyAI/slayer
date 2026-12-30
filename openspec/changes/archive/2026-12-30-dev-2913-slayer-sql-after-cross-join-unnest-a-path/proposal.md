## Why

A path through a relationship resolves or not depending on which of its two datasets declares the relationship, as
soon as the path starts at an alias of a joined population or is read by SLayer SQL's own resolution. DEV-2913's
statement, `SELECT e AS tag, SUM(orders.amount) … FROM customers CROSS JOIN UNNEST(tags) AS e`, fails under every
spelling: with the relationship declared on `orders`, even `customers.orders.amount` is refused ("hop 'orders' does not
resolve from dataset 'customers'"), natively and in SQL. A plain population follows the same relationship from either
end.

## What Changes

- A joined alias's rows, and the rows of an alias a raw-row stage carries, follow their operand's relationships from
  either end, by the rule a stage inherits edges by. Today they follow only those declared on the operand.
- An aggregation homed past an alias named as its dataset (an operand with no alias), grouped by another alias's
  field, returns its figure. Today it fails with a raw `TypeError`.
- An unqualified dataset reference that several aliases reach is refused as ambiguous in an aggregation's source as
  it is in a dimension; the refusal spells each candidate as the query would write it and names no minted relation.
  Today the aggregation returns NULL silently.
- SLayer SQL follows a relationship from either end where it resolves a path itself: a qualified path in a
  single-relation `FROM` and the path of `UNNEST`. What `DESCRIBE` and discovery list is unchanged.
- A naked aggregate over a to-many path in a joined `FROM` stays refused; its fix names `AGG(<aggregate>)` and the
  `CROSS JOIN UNNEST(<path>)` operand, and names no minted name.

Out of scope, by ruling: the name-resolution rule for an unqualified path in a joined `FROM` (DEV-2914); what a naked
aggregate over a path means (DEV-2841); the join restriction of an ungrouped measure past an alias (DEV-2834).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/joined-relations`: References into a joined relation follow relationships from either end, an unaliased
  operand included, and refuse an unqualified reference several aliases reach in every position.
- `lang/relations`: a new requirement, a statement follows a relationship from either end.
- `lang/entry-point`: a new requirement, the refusal of a naked aggregate over a to-many path in a joined `FROM`.

## Impact

- `slayer/engine/joined.py` (alias rows' edges), `slayer/engine/stage_edges.py` (the shared inheritance rule),
  `slayer/engine/population/` (anchor routing for an aggregation's source, refusal text).
- `slayer/engine/slayer_sql.py` and `slayer/lang/catalog.py` (traversal edges beside the listed relationships),
  `slayer/lang/lower.py` (`UNNEST` path walk), `slayer/lang/remedies.py` and `slayer/core/errors.py` (the remedy).
- `docs/interfaces/slayer-sql.md` and `docs/concepts/queries.md`.
- Native queries over a joined population that today read a dataset as unrelated, because the relationship reaching it
  is declared on that dataset, now reach it.
