## Why

A filled time dimension `fill(<name>)`, where `<name>` is another dimension's alias, fails inside SQL generation with an
internal `ValueError` instead of returning its rows. The same crash hits a filled query whose dimension alias is
spelled like a time dimension's field name, with no alias read at all. The unfilled form of the issue's query runs, but
keys its time dimension by a name SLayer minted (`__slayer_joined_0.status`) or by the population (`orders.d`).

## What Changes

- A filled dimension's row supply tells SQL generation which grain member each of its columns supplies by the member
  itself, never by a spelling read back, so two grain members sharing a spelling no longer crash the query.
- An unaliased time dimension whose field is a name another entry of the query declares is keyed as the same time
  dimension with that entry's definition written in place of the name, through any chain of such names, and is one time
  dimension with that written-out twin. **BREAKING** for result keys only: keys such as `__slayer_joined_0.status` and
  `orders.d` become the written-out keys (`o.created_at`, `orders.date_add_created_at_1_day`).
- `fill(k)` whose `k` is such a name is keyed and planned as `fill` of the written-out `k`.
- A spine bucket beside its axis column at the same granularity keeps both as grain members, so `sum` no longer
  repeats a cell's total in every spine month and a degenerate re-aggregation no longer crashes.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/references`: "Result keys never depend on the population" gains the rule for an unaliased time dimension
  reading a declared name, and its merge with the written-out twin.
- `queries/population`: the filled-dimensions requirement gains scenarios for a filled time dimension reading a
  dimension's alias and for a dimension alias spelled like a filled time dimension's field.

## Impact

- `slayer/ir/planned.py`: the row-supply IR (`PlannedRowBranch`, `PlannedFill`) carries the consumer stage's key of
  each supplied grain member.
- `slayer/engine/compile/stages.py`, `slayer/engine/compile/row_supply.py`: the planner records those keys at every
  naming boundary.
- `slayer/sql/generator.py`: `_row_supply_base`, `_row_supply_branch`, `_row_branch_rows` and `_fill_crossed` resolve
  stage slots by key.
- `slayer/engine/bind_inputs.py`: time-dimension naming and `_dedupe_equivalent_time_dimensions`.
- Result keys of the affected time dimensions change in responses, later stages and saved query-backed datasets.
