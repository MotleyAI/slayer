## Context

See proposal.md for motivation. State on `main` that shapes the approach:

- `slayer/engine/window_columns.py` (`lift_row_windows`, called from `elaborate.py`; `with_window_fields`, called from `plan.py`) turns each row-level `WindowKey` into datasource SQL text and adds it to its anchor dataset as a hidden synthesized `DatasetField` (`__slayer_window_<hash>`). The relation door (`_emit_relation` / `_materialised_windows` in `slayer/sql/generator.py`) then computes it over the dataset's filtered rows, beneath every query filter. This is the whole cause: from that point the planner sees a column, so no filter can reach the window's input. It is also a Mode B → Mode A conversion (semantics Principle 2.3) and a text round trip (engine P1).
- DEV-2457 decision 1 (`openspec/changes/archive/2026-11-26-dev-2457-…/design.md`) chose this deliberately, for parity between an inline window and a stored field of the same text. SQL distinguishes the two (a view's window column ignores the outer `WHERE`; a window in the outer `SELECT` does not), and so does Ossie: Layer 1 allows windows only in fields and lowers a query as `FROM <home dataset> h … WHERE`, Layer 2 is SQL.
- semantics Axiom 14 and `queries/positions` › Filter conjuncts stratify by position order field filters before aggregations only, so `sum(x, partition_by=r)` (stratified) and `SUM(x) OVER (PARTITION BY r)` (a column) read different rows in one query.
- Home filter disposition already exists for aggregations: `slayer/engine/compile/stages.py` (`_home_filters`, `_conjunct_disposition`) reads each population conjunct from a home — inline, semi-join by association, one-sided across a product hop.
- Keyless datasets carry a per-query row identity for association (`slayer/sql/naming.py` `ROW_IDENTITY_FIELD`, `with_row_identity`; minted by `_numbered_relation` in the generator with an unordered `ROW_NUMBER()`).

Principles that apply: system P4, P8, P12, P13; semantics Axioms 1, 2.1, 3.1, 3.3, 7, 8, 12.5, 13, 14, 15, Laws 3, 4, 6, 9, Principles 1, 2.3; engine P1, P4, P5, P6, P9, P10; sql P1, P5, P9, P10, P11, P12, P13.

## Goals / Non-Goals

**Goals:**

- One rule for every term that reads other rows: a query window and an aggregate in a dimension or field filter read the rows kept by the field filters that read neither.
- A query window stays a typed key from binding to render; no synthesized Mode A.
- SLayer SQL statements with `WHERE` and a window return SQL's rows, by the native fix alone.

**Non-Goals:**

- Stored windowed fields: their meaning and their relation-door emission are unchanged.
- Measure-level windows (transforms over cells): unchanged.
- The SLayer SQL → native conversion: unchanged.
- Window typing (row-level vs measure-level), positions, anchor rules and refusals: unchanged.

## Decisions

1. **A query's row filter applies before its windows.** Reverses DEV-2457 decision 1. Weighed: keeping the native meaning and lowering SLayer SQL `WHERE` + window into a filtered inner stage — leaves the native query inconsistent (`partition_by=` vs `OVER`, metric vs dimension windows), keeps the Mode A synthesis, and needs two lowerings. (user)
2. **semantics.arc42.md wording.** (user, approved wording)
   - Axiom 1, replacing its second sentence: "A window with no aggregate-valued argument or key written anywhere else is homed on one dataset: in a definition its declaring dataset, whose windowed column it is; in a query — a **query window** — the one its references are anchored at (Principle 1; anchors apart meet as in 2.6), over its rows the query's field filters keep (Axiom 14). It is illegal with none." plus the tag `[enforced: test:tests/test_dev2579_query_windows.py]`.
   - Axiom 14: "Evaluation is stratified by position: a query window (Axiom 1), and an aggregate inside a dimension or a field filter, read the rows kept by the field filters reading neither, even through a dimension" plus the tag `[enforced: test:tests/test_dev2579_query_windows.py]` after `test_dev1997_filter_over_attached.py`.
   - Law 9: "… except the value of a computed dimension read from an aggregate or a query window over the filtered rows (Ossie S6)."
3. **Existing tests aligned**, approved with the plan: `tests/test_dev2457_window_functions.py` — `test_a_query_filter_does_not_change_the_window` becomes `test_a_query_filter_restricts_the_window`, orders `2`–`7` expecting `1, 2, 1, 2, 3, 1`; `tests/_ossie_gate_suite.py` — `layer1_value` runs a `window` row unfiltered with the extra dimension `orders.id` and reads order 3's row (the manifest's values are unchanged). Comment and docstring references to the removed requirement title are mechanical. (user)
4. **A windowed field stays a dataset column computed before query filters.** Ossie Layer 1's lowering and SQL view semantics; a field's value never depends on the query (Axiom 3.3). (default)
5. **One stratum; a filter reading a window is `QUALIFY`.** Query windows sit with aggregates in dimensions and field filters, so `OVER (PARTITION BY r)` equals `partition_by=r`; a conjunct reading either keeps or drops rows after they are computed. A window inside an aggregate's `FILTER` reads stratum-1 rows while the aggregation in measure position reads every field filter's rows. (default)
6. **Filters reach a query window's dataset exactly as they reach an aggregation's home**: inline, by association, one-sided across a product hop (`queries/unrelated-datasets` › Filters across a product hop are one-sided associations), a query-declared INNER join as `matched(r.J)` from the window's dataset, spine and `date_range` bounds through its axis. The window's rows are its dataset's rows, never the population's cells. (default; Codex findings 6, 7, 10 folded)
7. **Compile route: a producer per anchor, keyed by row identity; the lifter is removed.** The `WindowKey` stays typed through plan; each anchor `D` holding query windows gets one producer whose body reads `D` through its relation door (dataset filters, session policy, stored windowed fields), the to-one joins its windows' operands read, and the stratum-1 conjuncts as `D`-as-home reads them; it projects `D`'s row identity and each window, rendered by the typed window renderer. Windows reading other windows layer by dependency depth inside the producer, as the relation door layers windowed fields. The host attaches it by a null-safe LEFT JOIN on the identity, wherever it reads `D`, and substitutes it by structural identity (sql P10, P12; engine P4: one producer per window body). Reads of a query window therefore have exactly the cardinality of a column of `D`. Fusing a population-anchored producer into the host's own SELECT is a permitted pure optimization (Law 6). Weighed: extending the relation door with typed query restrictions — it would filter `D` for every read, and a to-one `D` would then null-extend instead of masking. (default; Codex findings 2, 3, 4 folded)
8. **Row identity: primary key, else fused.** A keyed anchor joins on its primary key. A keyless anchor that is the plan's population is computed fused: in a window layer over the plan's population rows its stratum-0 conjuncts keep, beneath its grouping and remaining filters, with no join back. A query window anchored at a keyless dataset other than the plan's population fails with a typed error naming the remedies (declare a primary key, or compute it in an inner raw-row stage). Weighed: numbering by every column (refuses unorderable types, mismatches rows a case-insensitive collation ties); the association's row identity (read inside one relation only; two numberings of a table need not agree). (user)
9. **Filter stratification** reuses the DEV-1997 classifier: "reads an aggregate" becomes "reads an aggregate or a query window". (default)
10. **Spec mechanics: REMOVE + ADD** for the row-level window requirement instead of MODIFIED, so no scenario keeps the title "A query filter does not change the window" over a body saying the opposite. (default)
11. **No deprecation path.** The old meaning is a bug against SQL and Ossie Layer 2, and Ossie Layer 1 never writes a window in a query; the value change is announced in the PR description. (default)
12. **Coverage folded from Codex**: keyless anchor with a join; window anchored at a fanning dataset; nested window under a filter; INNER join; session policy plus a query filter; a saved query refined by a filter (inline window restricted, stored windowed field not); a filter on an unrelated dataset. (codex)
13. **Rejected (codex): Scenario 8 arithmetic.** The finding computed `RANK() OVER (ORDER BY customers.id DESC)` over the kept orders; under the anchor rule it ranks the kept customers (`3`, `1`), as "The anchor decides whose rows are numbered" pins, so orders `5`, `6`, `7` carry `1, 1, 2`.

## Risks / Trade-offs

- [Existing native queries with a raw window and a row filter return different values, without an error] → Announced in the PR description; docs and agent help state the rule; stored fields keep the old meaning for anyone who wants it.
- [An inline window no longer equals a stored field of the same text under a filter] → Stated in the spec ("A windowed field does not see the query filter") and in `docs/concepts/expressions.md`.
- [A keyless non-population anchor depends on the one numbered relation being read consistently] → Same reliance Axiom 8 association already has; tested with duplicate rows and a join.
- [An extra producer per anchor costs a join] → Fusion of a population-anchored producer is permitted (Law 6), and windows over one anchor share one producer.
- [Filter disposition for a window's anchor must match an aggregation home's exactly] → One code path: the producer takes its conjuncts from the same home disposition, never a copy.
