## Why

`FROM orders CROSS JOIN UNNEST(customers.tags) AS e` reads a list of a dataset `orders` reaches. It is refused, and
the error guesses `customer_id` (DEV-2914). The engine already runs it when the path is spelled from the alias
(`UNNEST(orders.customers.tags)`); only the name resolution fails. The same gap refuses `SELECT customers.name` beside
any join (half of DEV-2913).

The cause is two resolvers that must agree by hand. `UNNEST`'s path has its own, which knows aliases and own columns
only; the expression binder resolves a path headed by a reached dataset only when `FROM` is one relation. They disagree
on the head, on how a hop is spelled, on the guess, and in a subquery's `FROM`.

## What Changes

- One resolution order for a dotted path, read by expressions and by `UNNEST`'s path, in `FROM` and in a subquery's
  `FROM`.
- In a joined `FROM` and in every `UNNEST` path, a path headed by a dataset that exactly one relation in scope has a
  declared relationship with (in either direction) is read from that relation: `customers.tags` as
  `orders.customers.tags`.
- Refused, with a typed error and no guess of a `FROM` relation's column from the dotted name: a head several
  relations or several relationships reach (ambiguous, each qualified path listed); a head that is a relationship name
  (fix: the path from its relation's alias); a head naming a dataset no relation in scope has a relationship with.
- A hop of an `UNNEST` path is spelled by its relationship's name or its target dataset's name, as in an expression.
- `UNNEST(customers)` from `orders` reads the related rows.
- A relation name hidden by an alias of the query's own `FROM` resolves to the enclosing query's relation of that
  name. This makes the subquery `FROM UNNEST(tags)` over an un-aliased enclosing relation run.
- A single-relation `FROM` without `UNNEST` is unchanged.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/relations`: how a dotted name resolves in a joined `FROM` and in an `UNNEST` path; how a hidden relation name
  resolves in a subquery; which dotted names carry no guess.

## Impact

- Code: `slayer/lang/scope.py`, `slayer/lang/bind.py`, `slayer/lang/lower.py`. No engine change, no new import edge.
- Docs: `docs/interfaces/slayer-sql.md`.
- DEV-2913 stays open for the two causes this change does not touch: a relationship followed against its declared
  direction beyond an alias, and a naked aggregate over a fanning path beyond a relation. It builds on this change.
- DEV-2926 (MCP converts a refused statement that has one reading) takes the relationship-name head as its first case.
