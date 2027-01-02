## Why

A stored relationship with a condition works into a table-backed dataset and breaks into a query-backed one
(DEV-2831):

- When the query-backed dataset is stored without its output fields (a raw storage save, a seeded store, hand-written
  YAML), the condition does not bind, and every query reading across the relationship fails with
  `RelationshipConditionError: … condition does not bind`. Saving the declaring dataset is wrongly refused when the
  target is already stored, and accepted when it is not.
- However the query-backed dataset is stored, an interval hop into it is not an interval hop: it is not proven to-one
  and carries no instant, so a later `as_of()` relationship raises `MissingInstantError`. DEV-2979 waits on this.

Both come from one cause: a condition is checked against its target in a form that is not the one the statement reads.

## What Changes

- A relationship's condition is resolved once, against each of its two datasets as the statement reads it. A
  query-backed dataset is read as its backing query defines it.
- A query-backed dataset is read with the range keys it declares.
- A plain, an interval and an `as_of()` condition into a query-backed dataset return the rows the same relationship
  returns into a table-backed dataset of the same rows, in every position a reference may cross the hop.
- Saving checks a condition's target-side names, and a query-backed dataset's range keys, against the columns the
  dataset's backing query defines, whether or not the stored dataset lists them.
- A range key naming a column its query-backed dataset does not have is refused when the dataset is saved and when a
  query reads it.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/relationship-conditions`: a condition reads a query-backed target's fields as its backing query defines
  them, at query time and at save time.
- `models/range-keys`: a query-backed dataset's range keys are checked against, and read with, the columns its backing
  query defines; an interval hop into it is provably to-one.
- `queries/carried-instants`: an interval hop into a query-backed dataset carries its instant.

## Impact

- `slayer/engine/relationship_conditions.py`, `slayer/engine/plan.py`, `slayer/engine/definitions.py`,
  `slayer/engine/query_engine.py`: where conditions are resolved.
- `slayer/core/relationship_condition.py`, `slayer/sql/conditioned_joins.py`: the statement-build resolver is removed.
- `slayer/ir/source_bundle.py`: the dataset a query-backed dataset is read as.
- `slayer/storage/base.py`: save-time checks of conditions and range keys for a query-backed dataset.
- `docs/concepts/`: the pages on relationships and range keys.
- No stored format change, no API change, no new dependency.
