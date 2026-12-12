## Why

On Snowflake (and Oracle), a query whose window is computed in the layer beneath its plan fails with
`invalid identifier 'ORDERS.__SLAYER_W_0'`: the layer defines the window column quoted (`AS "__slayer_w_0"`) and the
plan reads it unquoted, which those databases fold to upper case. The scope-closure validator, the offline backstop
meant to catch such SQL, misses it because it compares column names case-insensitively and lets a star export any
name, so the bug reached main unseen (the Snowflake suite does not run on every push).

## What Changes

- A query window's column (and a nested window's) has one spelling, derived from one field, where the layer defines it
  and wherever the plan reads it, on every dialect.
- The time spine's column (`time_spine.timestamp`) likewise has one spelling, derived from the spine's field, where
  the bucket series defines it and wherever the plan reads it (the stricter validator found it defined quoted and read
  unquoted on Snowflake).
- The window layer's and the window producer's minted column names come from the naming authority.
- The scope-closure validator matches a column reference against projected names as the database resolves them, and a
  star exports a reserved `__slayer_` name only from a derived relation that projects it, so a column defined in one
  spelling and read in another is caught offline.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — a bug fix restoring behaviour `queries/window-functions` already requires on Snowflake; the change sets
`skip_specs: true`.

## Impact

- `slayer/ir/planned.py` (`window_field`), `slayer/sql/generator.py` (`_population_window_layers`, `_spine_relation`),
  `slayer/core/time_spine.py` (`spine_field`),
  `slayer/engine/compile/stages.py` (window routing and producer naming), `slayer/sql/naming.py` (new name helpers),
  `slayer/sql/scope_check.py` (check C2).
- Emitted SQL: window-layer columns are read quoted (`orders."__slayer_w_0"`) on every dialect.
- Tests: new `tests/test_population_window_spelling.py`; additions to `tests/test_scope_check.py`. Any other emitted
  SQL the stricter validator flags surfaces in the test suite.
