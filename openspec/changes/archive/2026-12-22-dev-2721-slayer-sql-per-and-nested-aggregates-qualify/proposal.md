## Why

MetricFlow v2's query language spells multi-level aggregation (`PER`), filled inner levels (`WITH FILL`),
grain-relative windows (`PARTITION BY EXCLUDING`), window filters (`QUALIFY`) and list or relationship expansion
(`UNNEST` in `FROM`); native SLayer queries already do each, but SLayer SQL refuses or cannot parse them
(DEV-2721, from the DEV-2713 comparison). An aggregate over a dataset metric still fails in some positions
(DEV-2572), and two probes found windows over aggregates evaluated before `HAVING` and per grouping set, where SQL
evaluates them over the statement's final groups.

## What Changes

- Under `slayer`, an aggregate over aggregates, `AGG` calls or bare measures reads as the native nested aggregation
  (`AVG(SUM(sal))`, `AVG(AGG(sum_sal))`, `SUM(sum_sal)` in every position); refused under `ossie`.
- `<aggregate>(<expr> PER (<key> [WITH FILL [FROM (<query>)]], …))`: the inner aggregates grouped by the enclosing
  grain plus the keys, lowered to DEV-2722's `partition_by=plus(…)` and `fill(…)`.
- `OVER (PARTITION BY EXCLUDING k, …)`, lowered to DEV-2722's `except(…)`.
- `QUALIFY <condition>`: a filter after windows, in SQL's clause order.
- A window over aggregates is evaluated over the groups `HAVING` keeps and over every grouping set's rows together,
  as SQL evaluates it (today: before `HAVING`, and per set).
- `UNNEST(<path>)` in `FROM`: a list's elements or a relationship path's rows as a joined operand with SQL's rows;
  a native `unnest` join operand carries it.
- `to_slayer_sql` prints joined populations (today a raw `ValidationError`), the `unnest` operand as `UNNEST`, and a
  filter reading a window as `QUALIFY`.
- Each new form is refused under `ossie`.

## Capabilities

### New Capabilities

### Modified Capabilities
- `lang/measures`: an aggregate over aggregates reads as the native nested aggregation.
- `lang/extensions`: `PER`, `WITH FILL`, `PARTITION BY EXCLUDING` and `QUALIFY`.
- `lang/statements`: the grammar reads `QUALIFY`, `PER`, `EXCLUDING` and `UNNEST`; nested aggregates leave the
  "lowered by a later change" refusal; the new words reserve no field name.
- `lang/conformance`: `ossie` refuses each new form; an aggregate over a dataset metric works in every position.
- `lang/query-results`: windows over aggregates read the statement's final groups.
- `lang/relations`: `UNNEST` in `FROM`.
- `lang/printer`: joined populations, `UNNEST` and `QUALIFY` print, and DEV-2572 leaves the round-trip exemptions.
- `queries/joined-relations`: the `unnest` operand.

## Impact

- `slayer/core/syntax.py` (grammar, statement tree), `slayer/lang/` (binding, lowering, printer),
  `slayer/core/query.py` (`RelationJoin`), `slayer/engine/joined.py` and the joined-population checks and storage.
- Depends on DEV-2722's native `plus(…)`, `except(…)` and `fill(…)`; this branch stacks on DEV-2722's.
- Docs: `docs/interfaces/slayer-sql.md`, the joined-relation docs.
