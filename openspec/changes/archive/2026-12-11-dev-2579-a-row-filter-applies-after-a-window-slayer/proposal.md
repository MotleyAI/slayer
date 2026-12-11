## Why

In SQL, `WHERE` removes rows before any window is evaluated. SLayer evaluates a row-level window written in a query over every row of its dataset and filters afterwards, so `SELECT deptno, SUM(sal) OVER (PARTITION BY deptno) FROM scott_model.emp WHERE job = 'CLERK'` returns `(10, 8750)` where SQL and Ossie Layer 2 give `(10, 1300)`. The native query has the same result, and contradicts itself: `sum(x, partition_by=r)` and metric-position windows read the filtered rows while `SUM(x) OVER (PARTITION BY r)` in a dimension reads every row. Agents hit it on TPC-H (a dimension `NTILE` ranked the whole population).

The cause is structural: a window written in a query is reduced to a stored windowed field — rendered to datasource SQL and attached to its dataset as a hidden field — so it is computed in the relation door below every query filter, and the algebra orders filters only before aggregations.

## What Changes

- **BREAKING (result values)**: a row-level window written in a query (a **query window**) reads its anchor dataset's rows that the query's field filters keep, restricted as those filters restrict an aggregation's home (inline, or by association across a fanning hop). Queries combining such a window with a row filter return SQL's values; with no filter restricting its anchor, values are unchanged.
- One stratum for terms reading other rows: query windows, and aggregates inside a dimension or a field filter, read the rows kept by the field filters that read neither. A filter reading a query window applies after the windows, as SQL's `QUALIFY` does.
- A window in a stored definition (a windowed field) is unchanged: a column computed over its dataset's rows before any query filter.
- SLayer SQL statements combining `WHERE` with a window return SQL's rows; its conversion to the native query is unchanged.
- The query-window lifter that synthesized hidden Mode A fields is removed; a query window compiles as a producer over its anchor's filtered rows, attached back by row identity.
- semantics arc42: Axiom 1 (query window), Axiom 14 (stratification) and Law 9 (filter non-expansion) wording.
- Docs and agent help: row-level windows now read the query's filtered rows.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/window-functions`: the row-level window requirement is replaced — a query window reads the rows the query's field filters keep; a windowed field is unchanged.
- `queries/positions`: "Filter conjuncts stratify by position" places query windows in the stratum of aggregates inside dimensions and field filters.
- `queries/semantics`: "Filters restrict every home of an inferred query" names query windows beside aggregates in that stratum.
- `lang/query-results`: a statement with no aggregation evaluates its windows over the rows passing `WHERE`.

## Impact

- `slayer/engine/window_columns.py` (removed lift), `slayer/engine/elaborate.py`, `slayer/engine/plan.py`, `slayer/engine/compile/` (producer for query windows, filter stratification), `slayer/sql/generator.py` and `slayer/sql/render/` (producer emission, typed window rendering).
- `architecture/semantics.arc42.md` (approved wording).
- `docs/concepts/expressions.md`, `docs/concepts/references.md`, `docs/concepts/filters.md`, `slayer/memories/help_content/04_transforms.md`, query tool descriptions.
- Tests: new `tests/test_dev2579_query_windows.py`; aligned `tests/test_dev2457_window_functions.py` and `tests/_ossie_gate_suite.py`.
