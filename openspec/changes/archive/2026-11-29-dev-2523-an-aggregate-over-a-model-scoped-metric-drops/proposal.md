## Why

`main` CI has been red since DEV-2420 and DEV-2511 merged: in a query with no population, by `customers.region`, `max(revenue_per_customer)` returns EAST 175 and WEST 300, while its formula written out, `max(sum(orders.amount) / count(distinct customers.customer_id))`, also returns NORTH with NULL. The same holds for a dataset metric referenced as `d.m` or `AGG(d.m)` inside an aggregation source beside another dataset's aggregate, on the plain and the spine path, and `row_sources` differ too. A reference must return what its formula returns in every position (`queries/saved-measures` › Position parity; semantics Law 4).

The cause is in `slayer/engine/population/row_supply.py`. Two of its walkers expand a saved-metric reference into its formula before classifying it; the walker that reads an aggregation's source (`_leaf_paths`) does not, and takes `d.m` / `AGG(d.m)` there for a row-level leaf. The aggregation is then classified first-order and homed on the reference's dataset alone, where its formula is a second-order aggregation supplied by every constituent at the operand's union grain (semantics Axioms 2.3, 2.4, 2.7, 9). DEV-2511 made the gap visible; before it, both forms happened to drop NORTH.

## What Changes

- Row supply resolves every reference that names a saved metric (`d.m`, `AGG(d.m)`, `path.m`, a bare name inside a stored formula) to its formula, read on its declaring dataset, before classifying it, in every walker, through one resolving walk. A nested aggregation keeps the dataset it is read on and its own reference chain.
- **Changed rows**: an inferred query whose aggregation source references a saved metric beside another dataset's aggregate now returns the rows and `row_sources` of its formula written out. No row of the formula form changes.
- A cyclic reference still terminates in row supply and fails in the binder with the cycle error.
- The position-parity requirement gains two scenarios; its normative text is unchanged.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/saved-measures`: "Position parity and resolution order" gains scenarios for a saved measure inside an aggregation source beside another model's aggregate in a root-less query, on the plain and the spine path.

## Impact

- `slayer/engine/population/row_supply.py`: the walkers `_top_aggregates` and `_leaf_paths` share one resolving walk; `_home`, `_homes`, `_constituent_grain` and `_operands` read each constituent on its own dataset with its own reference chain. Callers (`plan_rows`, `plan_spine_rows`, `stored_rows`, `refuse_product_split`) are unchanged.
- `slayer/engine/binding.py`: a saved metric reached by a path back to the host binds on the host.
- Tests: `tests/test_dev2420_metric_name_parity.py` and `tests/_dev2420_fixtures.py` (new root-less cases), `tests/test_dev2218_spine_rows.py` (spine case). The failing `test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source` passes unchanged.
- No docs, no arc42 edit, no golden SQL change expected (probed).
- Out of scope: deriving row supply from bound values instead of re-reading the query's text (DEV-2524); operands with no full-grain constituent and windowed or shifted operands on the spine (DEV-2517).
