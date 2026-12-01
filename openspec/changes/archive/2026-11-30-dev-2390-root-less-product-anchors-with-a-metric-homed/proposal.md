## Why

A query omitting `population` whose dimensions fall into groups no join path connects has a product dimension
anchor (`customers × tickets`). A metric homed in the anchor's first group — `customers.customer_count` or
`sum(orders.amount)` by `customers.region × tickets.priority` — is refused, although the row-supply rule already
defines its answer: its cells lie on the dimensions its home reaches and extend to the anchor's agreeing cells. The
refusal masks a planner defect: the typing pass binds such a query under a scope that has lost its anchoring, so one
reference becomes two keys. Lifting it also exposes producers homed in the host's group that drop their spine bucket
and cannot apply another group's filter, product-anchor queries with a metric that fail under `broadcast` and
`error`, and `unrelated_dataset` warnings that depend on the order of the dimension groups.

## What Changes

- A query's binding scope is derived from its bundle in one place; the planner never threads a scope beside a
  bundle, so a reference binds to the same key in every planning pass.
- The product-split refusal is removed: a metric homed in one group of a product anchor computes at the dimensions
  its home reaches (the spine bucket through its axis included) and is broadcast across the other groups'
  dimensions; another group's field filter restricts it only as an uncorrelated existence test.
- Product-anchor queries with a metric resolve the other groups' dimensions per `to_many_handling` like any
  unattributable aggregate: the broadcast value with a `broadcast` warning, or the unattributable-dimension error,
  instead of a population-inference error.
- In a product anchor, `unrelated_dataset` warnings are one per metric home, naming the home, the product population
  and its metrics, whatever the order of the dimension groups.
- A query naming `population` keeps refusing a dimension of an unrelated dataset; `conformance: ossie-l3` keeps
  `E_PARTIAL_DIMENSION_REACHABILITY`.
- The semantics algebra gains Law 11, product factorisation, enforced by a law-harness test.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/population`: a new requirement for a metric homed in one group of a product anchor (plain, spine,
  filtered, combined, reordered and three-group anchors); the row-supply requirement's wording is unchanged.
- `queries/unrelated-datasets`: a new requirement for product-anchor metrics under each `to_many_handling` mode, and
  the announcement requirement gains one `unrelated_dataset` warning per metric home for product anchors.

## Impact

- `slayer/engine/plan.py`, `slayer/engine/elaborate.py`, `slayer/engine/extensions.py`: scope plumbing removed;
  `plan_query`, `elaborate_query` and `typing_bind` lose their `scope` parameter.
- `slayer/engine/compile/row_supply.py`: `refuse_product_split` and `_connected` removed.
- Population inference under non-associating modes, producer synthesis in `slayer/engine/compile/stages.py` and
  `slayer/sql/generator.py`, and the unrelated-dataset warning.
- `architecture/semantics.arc42.md` §3 (Law 11), `docs/concepts/queries.md` (row supply).
- Tests: `tests/test_dev2212_row_supply.py`, `tests/test_dev2218_spine_rows.py`, `tests/_dev1871_raise_ledger.py`,
  `tests/test_source_bundle_builder.py`, new `tests/test_dev2390_product_anchor_homes.py` and
  `tests/test_law_product_factorisation.py`.
