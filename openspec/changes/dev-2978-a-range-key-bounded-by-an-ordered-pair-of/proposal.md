## Why

A change log often orders its rows by a date plus a tie-break sequence, and the row in effect at a step `(day, seq)`
is the one whose `(date, seq)` is at or before the step and whose successor's is after it. A range key takes one
start and one end field, so that test is a free condition: the hop is not proven to-one and binds no instant, and a
later `as_of()` hop on the path is refused (DEV-2978).

## What Changes

- A range key's `start` and `end` each take a field name or an ordered list of field names, a **point**, compared
  lexicographically. A single name is a point of one.
- An end is open exactly when its first field is NULL.
- A condition testing a point of the source row against those bounds, in the expanded `a > x or (a = x and b >= y)`
  form, is an interval hop: to-one, and it binds its instant.
- A point shorter than the bounds is tested against their prefixes and makes an interval hop too: the last row in
  effect at that prefix value.
- A source row whose instant holds a NULL value joins no row.
- `as_of(n)` reads the n-th value of the carried instant, counting from 1; `as_of()` is `as_of(1)`.
- `validate_datasets` checks overlap, duplicate starts, inversion and gaps in lexicographic order, and reports a new
  kind, `partial_end`.
- On DuckDB and MotherDuck a pure hop on a several-field as-of key uses the native as-of join.
- A payload holding a list bound is payload version 7.
- Semantics axiom 3.5 is reworded into four sub-clauses (points, range keys, interval hops, carried instants).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/range-keys`: bounds are points; as-of keys, interval hops and the data check follow lexicographic order;
  prefix hops; `partial_end`.
- `queries/carried-instants`: `as_of(n)`.
- `sql/conditioned-joins`: the open-end bound and the native as-of join for bounds of several fields.
- `models/stored-format`: payload version 7 for a list bound.

## Impact

- `slayer/core`: `range_keys.py`, `relationship_condition.py`, `relationship_walker.py`, `models.py`, `syntax.py`,
  `keys.py`, `slayer_extension.py`, `errors.py`.
- `slayer/engine/relationship_conditions.py`, `slayer/sql/conditioned_joins.py`, `slayer/sql/generator.py`,
  `slayer/sql/dialects/`.
- `slayer/live_schema/range_key_check.py`.
- `slayer/inspect`, `slayer/search`, `slayer/storage`, MCP and REST schemas, both help topics,
  `docs/concepts/datasets.md`.
- `architecture/semantics.arc42.md` axiom 3.5.
