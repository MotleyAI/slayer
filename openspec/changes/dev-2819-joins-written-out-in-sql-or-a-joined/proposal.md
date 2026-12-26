## Why

A plain aggregate over a joined population counts a row once per match, with no warning (DEV-2819): on the Jaffle Shop
demo `sum(orders.order_total)` over `orders JOIN items` returns 8.08M where 3.03M is right. The joined relation copies
each alias's fields into itself, so a read of `alias.field` never crosses the alias's to-one hop: an aggregate is homed
on the join's rows, a dimension of a metric's own alias is judged unattributable, and a measure a subquery defines is
inflated through a join. The SQL flavour of the MCP server (DEV-2771) steers agents towards the spelling that hits it.

## What Changes

- **One counting rule in a query object.** Over a joined population every read of `alias.field` is that alias's field
  read over its to-one hop. An aggregation reading one alias counts that alias's rows the join reaches, once each; one
  reading several aliases counts their joint rows (the distinct combinations the join reaches); one reading none
  (`count(*)`) counts the join's rows. **BREAKING**: a stored query object with a plain aggregate over a joined
  population returns the counted-once figure where it returned the joined-row figure (v2.3.0 to v2.6.0).
- **A field of a metric's own alias is attributable.** `m.sum_sal` by `m.job` carries no `associated` warning and runs
  under `to_many_handling: "error"`.
- **`AGG(<aggregate expression>)` in SLayer SQL**, under `slayer` only: the count-once spelling of an aggregate over a
  written join. The printer writes a query object's aggregation over a joined population inside `AGG(...)`.
- **A naked aggregate over a written join keeps SQL's meaning** under both conformances, as today, lowered to a raw-row
  stage of the join and an aggregate over it.
- **A repeated-rows warning.** Each duplicate-sensitive aggregate over rows a join may have repeated — in the same
  `SELECT`, or through any number of raw-row stages, subqueries and CTEs — carries its own warning naming the aggregate,
  its place, the join and the fix. Under `to_many_handling: "error"` it is a typed refusal with the same text.
- **A measure a subquery defines counts its defining rows through a join**, and is readable when the subquery also
  selects the field it aggregates.
- Semantics Axiom 16 is reworded (design.md, decision 10).

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/joined-relations`: the plain-aggregate requirement is replaced by the one counting rule; adds own-alias
  attributability and the repeated-rows warning.
- `queries/attribution-modes`: the error mode refuses an aggregate over rows a join may have repeated.
- `lang/measures`: `AGG` over an aggregate expression; a subquery-defined measure through a join; the warning on a
  statement.
- `lang/printer`: an aggregation over a joined population prints inside `AGG(...)`.

## Impact

- Code: `slayer/engine/joined.py`, `slayer/engine/binding.py` (alias reads), `slayer/engine/plan.py` and
  `slayer/core/scope.py` (stage-column provenance), `slayer/core/warnings.py` and `slayer/core/errors.py` (the warning
  and its refusal), `slayer/lang/lower.py` and `slayer/lang/bind.py` (`AGG` over an aggregate, the naked-aggregate
  lowering, `_Joining.staged`), `slayer/lang/printer.py`.
- Architecture: `architecture/semantics.arc42.md` Axiom 16.
- Golden SQL of every joined-population query is re-blessed.
- Docs: `docs/interfaces/slayer-sql.md`, `docs/concepts/queries.md`, `docs/reference/mcp.md`,
  `docs/reference/rest-api.md`, help topics `07_queries` and `08_sql`, and the upgrade guide.
- Related: DEV-2771 (its `query` text names `AGG(SUM(col))`), DEV-2064 (trap task), DEV-2834 (a measure homed past an
  alias, out of scope).
