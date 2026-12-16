## Why

The rows of a query that omits its population are worked out from the query's parsed text, before binding, by code that restates what the binder decides on bound values: reference kinds, homes, grains, and which constituents supply rows. A second-order operand's own rows are worked out a third way, from bound values. The copies have drifted three times (DEV-2511, DEV-2523, DEV-2517), each time returning different rows for an expression and for the same expression written another way.

## What Changes

- The rows of an inferred query are planned from the bound stage. One supply rule and one cells builder serve the query's rows and every second-order operand's rows.
- `slayer/engine/population/row_supply.py` is removed. Nothing in `slayer/engine/population/` reads a metric's homes, grains or reference kinds from text.
- An inferred stage is typed under a provisional host, its rows are planned, and it is then bound under the host its rows pick.
- DEV-2517 is folded in. An operand with no constituent at its union grain supplies the union of its constituents' extended cells, for the query and for the operand alike. A `window=` or `time_shift` inside a second-order source on the spine supplies its operand's tuples. A nested operand's rows are read on the consuming grain with no restriction dropped.
- A second-order operand's dimension anchor is the dimension anchor a query grouped by that grain gets.
- A saved metric named inside an aggregation supplies the rows of its formula (the DEV-2523 shape).
- The memory resolver roots a rootless query with no dimensions at the first dataset it names.
- The SQL of row-supply cells may change shape. Each changed golden is shown to the user before it is re-blessed.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/population`: *Rows of an inferred query are the row supply* states the second-order rule as the operand's own row supply, removes the sentence leaving a windowed or shifted spine constituent unspecified, and requires name and formula forms to supply the same rows.
- `queries/semantics`: *Second-order aggregation over attached values* makes the no-full-grain rule a union over constituents, defines a nested constituent's cells, and names the operand grain's dimension anchor.
- `queries/time-spine`: *A spine query's population is the spine times P* covers a window or shift inside a second-order measure.

## Impact

- Code: `slayer/engine/compile/` (new `row_supply.py`, `stages.py`), `slayer/engine/plan.py`, `slayer/engine/query_engine.py`, `slayer/engine/population/` (`row_supply.py` removed, `inference.py`), `slayer/ir/source_bundle.py`, `slayer/ir/planned.py`, `slayer/sql/generator.py`, `slayer/memories/resolver.py`.
- Results change for the DEV-2517 shapes only. No API, storage or wire-format change.
- Architecture: no `arc42` or `.c4` edit is planned. The import arrows used (`plan → compile`, `compile → population`) already exist.
- Issues: closes DEV-2524 and DEV-2517. Makes the DEV-2523 test pass; closing DEV-2523 is the user's call. DEV-2525 is the follow-up for a host that never depends on metrics.
