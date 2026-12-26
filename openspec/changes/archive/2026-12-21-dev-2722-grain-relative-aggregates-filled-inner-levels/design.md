## Context

- `partition_by=` keys bind in `slayer/engine/binding.py` (`_bind_partition_keys`) and are validated per aggregation/transform in `slayer/engine/bind_inputs.py` (`_validate_partition_keys`, via the post-order `rewrite_rank_partition_keys` in `slayer/core/keys.py`). Dimensions, ranked grains (`settle_ranked_grains`) and nested defaults (`default_nested_grains`) settle **after** that validation.
- `slayer/engine/elaborate_env.py` (`check_partition_key_resolves`) refuses a `TimeTruncKey` partition key that is not a query time dimension even for a lenient re-aggregation operand key — the gap R2 lifts.
- A re-aggregation's operand rows come from `_operand_rows` → `row_supply.operand_branches` (`slayer/engine/compile/stages.py`, `row_supply.py`); its carrier renders through `_row_supply_base` (`slayer/sql/generator.py`), which already crosses tuples with the spine (`_spine_crossed`). `spine.plan_spine` discovers the spine from projected spine time dimensions only; `_spine_aggregate` skips re-aggregations.
- Probes (this branch, DuckDB): a windowed field `lag(order_date) over (partition by customer_id order by order_date, id)` under the query filter `order_date >= '2025-01-01'` reads the 2024 order for a customer's first 2025 order (item 3 holds); `avg(sum(amount, partition_by=[region, date_trunc('day', order_date)]))` is refused ("not one of the query's time dimensions"); a two-stage spine query computes average daily revenue with zeros today; `max(LAG(sum(…)) OVER (…))` over an unfilled inner day level executes but steps over present cells only.
- Ossie (`core-spec/relational_semantics.md` §5.3) leaves "including or excluding fields from the grouping a measure responds to" to engine extensions: this is SLayer-only design space.

Applicable principles: semantics Axioms 2.4, 2.5, 4, 5, 6, 9, 10, 11.3, 11.6, 11.7, 12.4, 14, 15, Laws 3 and 7; system P4 (SQL as AST), P8 (one Mode B reader), P11 (fail at save time), P12 (zoned reads), P13 (one SQL front end); engine P1, P2, P4, P8, P9, P11; core P4 (one key kind per meaning). Specs attach to the existing cross-cutting `queries` group; no new capability.

## Goals / Non-Goals

**Goals:**

- Grain-relative `partition_by=` on aggregations, the rank family and measure-level windows, resolving per query and per nesting.
- Finer time buckets as inner levels of a re-aggregation.
- Filled inner levels from the spine or from any value set, transforms and windows inside seeing the filled cells.
- An inner level's own time axis for time-ordered transforms.

**Non-Goals:**

- SLayer SQL spellings (`PER`, `PER (… WITH FILL [FROM (query)])`, `OVER (PARTITION BY EXCLUDING …)`): DEV-2721 lowers them to the native forms here.
- Dataset window fields (the issue's item 3): already true (Axiom 1 windowed column; `tests/test_dev2432_windowed_columns.py`).
- Filling the query's own rows (MetricFlow's `ORDER BY … WITH FILL`): that is `population` and the spine.
- An observed-range spine fill (first to last bucket with rows): rejected, see decision 5.

## Decisions

1. **Context grain = the enclosing aggregation's grain** (user). A relative set resolves against the nearest enclosing aggregation's grain, else the query's dimensions; options weighed: the query's dimensions always (keeps `plus()` ≡ ungrained everywhere, but nesting composes badly) vs the enclosing grain (composes at any depth, matches MetricFlow's nested `PER`). Taken: enclosing. An ungrained aggregation keeps the query's dimensions.
2. **Spelling `partition_by=plus(…)` / `partition_by=except(…)`** (user). Options: function-shaped values of `partition_by` vs separate kwargs `per=` / `excluding=`. Taken: function-shaped — one place owns the grain, mixing is unwritable; a custom aggregation named `plus` / `except` can no longer be an aggregate-valued key inside `partition_by=`.
3. **`except` removes exactly the listed members** (user); a named time field removes every bucket of it. Option rejected: also removing members "computed from" a removed one (MetricFlow's year-from-month), a second notion of determination.
4. **Measure-level `OVER (PARTITION BY plus/except(…))`** in scope (user): saved window metrics adapt; a row-level window refuses (no context grain).
5. **Spine fill range = the query's spine bounds** (user); lower bound required, upper defaulting to the current bucket. Rejected: MetricFlow's observed first-to-last range. Noted on DEV-2692 (user).
6. **`fill(k, V)` matched by value** (user). Rejected: fill from a relationship target only (needs a declared relationship per set, no stages); `fill(orders.calendar.date, calendar.date)` covers it.
7. **Inner time axis** (user): a time-ordered transform's axis is the inner level's finer bucket of the active column; refined in the approved wording below so a top-level transform keeps today's axis.
8. **A fill never adds a query row** (user; MetricFlow parity): the outer's row supply is the unfilled operand's.
9. **SLayer SQL spellings tracked on DEV-2721** (user): its description gained the `WITH FILL` / `PARTITION BY EXCLUDING` bullet, and its session was told the contract.
10. Approved arc42 wording, all in `architecture/semantics.arc42.md`, applied verbatim:
    - Axiom 5 (user, approved wording): "a **relative** set `plus(K)` / `except(K)` is its **context grain** — the nearest enclosing aggregation's grain, skipping a `first` / `last` whose grain is its operand's, else the query's dimensions — with `K` added or removed, a time field standing for each of its buckets", inserted before "; an unwindowed ranked aggregation's grain drops its ranking key", with the tag `[enforced: test:tests/test_relative_partitions.py]`.
    - Axiom 2.5 (user, approved wording): last sentence becomes "the query's dimensions enter only as the type of an ungrained constituent, and the context grain only as that of a relative one (Axiom 5)."
    - Axiom 11.3 (user, approved wording): "The axis is the finest bucket of the active time column — the query's active time dimension's, else the operand grain's only time column — that the operand grain adds to its context grain (Axiom 5), else the query's active time bucket; it must be in the operand grain, otherwise the transform fails with the `partition_by=` remedy." replacing "The axis is the query's active time bucket and must be in the operand grain; otherwise the transform fails with the `partition_by=` remedy."; Axiom 11 gains `[enforced: test:tests/test_inner_time_axis.py]`.
    - Axiom 11.7 (user, approved wording): "…each key is aggregate-valued or determined by the operand grain (Axiom 5), its `PARTITION BY` may be relative to its context grain (Axiom 5) — a row-level window's never — and a step is a cell, never a calendar step (11.3)."; Axiom 11 gains `[enforced: test:tests/test_relative_partitions.py]`.
    - Axiom 2.4 (user, approved wording): "its home is the operand dataset — the row supply (12.3–12.4) of its constituents at their union grain, a **filled** member's fill set crossed with the other members' tuples (Axiom 15) — not a model."
    - Axiom 15, appended (user, approved wording): "A member of an operand grain finer than its consumer is **filled** when it is a spine bucket, its fill set the in-frame buckets, or is written `fill(k, V)`, its fill set `V`'s distinct non-NULL values over the rows the field filters keep; a coarser bucket of its column is derived from it, never crossed, and filled cells never add a query row (12.4). A query with a filled spine member must bound the spine from below too."; Axioms 2 and 15 gain `[enforced: test:tests/test_filled_inner_levels.py]`.
11. (default) An `except` key absent from the context grain is ignored but must bind; a `plus` key already present is a no-op (Axiom 5). Refusing would break every saved `except` metric in a query without that key.
12. (default) The rank family takes relative `partition_by=` — resolved at the same site as aggregations'.
13. (default) A spine bucket that is a finer inner level fills automatically (Axiom 15: a spine dimension's cells are every bucket in range); `fill` has no spine form.
14. (default) `fill` is legal only on a member finer than its consumer in a re-aggregation operand; elsewhere a typed error naming `population` / a spine time dimension. A filled cell takes the inner aggregation's empty value (Axiom 4).
15. (default) A relative form needs at least one key; it is the whole `partition_by` value; nesting or listing it is a typed error.
16. (default) R2 — finer inner time buckets — is a prerequisite of the fill examples and is lifted for re-aggregation operand keys only.
17. (default) New test files carry no issue number in their names.
18. (codex) Relative grains stay an unresolved node through binding and resolve in **one top-down grain-typing pass after the query grain settles**, before nested defaults and ranked settling; saved metrics are expanded by then, and each stage resolves against its own query.
19. (codex) Transforms and windows are transparent to the context: theirs is their position's. The existing operand-grain checks of the rank family and windows apply to the resolved keys.
20. (codex) `V`'s rows are restricted only by field filters reading `V`'s dataset (directly or over its to-one hops), never by association; `to_many_handling` does not apply to `V`.
21. (codex) `plan_spine` also discovers filled spine members: they join the finest granularity, the lower-bound check and the current-bucket upper bound; a frame-bound spine filter is legal without spine time dimensions when it bounds one.
22. (codex) Fill matching uses SLayer's typed equality (DATE meets TIMESTAMP as its midnight), both sides read in the query zone (system P12); NULLs leave `V`; a fact row with a NULL key keeps its own cell; incomparable types are a typed plan-time error; when `k` is a time bucket, `V` is bucketed to `k`'s granularity (default, folded with this finding).
23. (codex) A moved frame (`time_shift`) moves a spine fill's range; a `V` fill is unchanged. Filled cells are cells: `lag` / `lead` step onto them, `consecutive_periods` judges them by its predicate.
24. (codex) Relative membership is matched on bound keys (aliases and names resolved, canonical paths, `D.*` expanded, a time field matching each bucket). rejected (codex): removal by Axiom 5 determination — decision 3 (user).
25. (codex) Tests: empty values per family; the R2 exemption limited to operand keys with regressions elsewhere; Tier-1 dialect emission for one relative and one fill query plus Postgres execution via `pytest-postgresql`; the expanded refusal matrix (saved metrics, `D.*`, two time dimensions on one column, computed dimensions, custom aggregations, outer `FILTER` / `window=`, `first` / `last` skipping, invalid nestings).

## Risks / Trade-offs

- [Top-down resolution meets bottom-up settling] → the grain-typing pass runs after dimension settling and before `default_nested_grains` / `settle_ranked_grains`; a skipped `first` / `last` resolves its operand against its own context.
- [A fill set crossing an attribute it determines] (a customers fill grouped by `customers.region` crosses every customer with every region) → documented; MetricFlow does the same; `population` is the remedy for per-entity rows.
- [Filled operand size] (days × tuples) → bounded by the required spine lower bound and the current-bucket upper bound; a `V` fill by `V`'s own size.
- [`plus` / `except` as custom aggregation names inside `partition_by=`] → accepted break; no stored model is known to use one.
