## Why

A filter and a dimension on a to-many dataset are read row by row by one metric of a query and from one arbitrary row
per parent by another metric of the same query, so the result depends on physical row order (DEV-2984). The trigger is
two nested untrusted to-one hops with a to-many dataset beneath them whose columns the query filters or groups on.

## What Changes

- A distinct projection nested inside another inherits the enclosing projection's grouping, so a to-many dataset's
  filtered and grouped columns beneath nested untrusted hops are read row by row.
- One rewrite of a statement projects every untrusted hop in it, nested ones included; no later pass completes it.
- `queries/semantics` › Declared cardinality never changes a value gains two scenarios pinning this.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/semantics`: the requirement "Declared cardinality never changes a value" gains scenarios for a to-many
  dataset read beneath nested untrusted hops; its text is unchanged.

## Impact

- `slayer/sql/untrusted_projection.py` only. No API, storage or documentation change.
- Emitted SQL changes only for statements with nested untrusted hops over a to-many dataset; existing golden SQL is
  unchanged.
