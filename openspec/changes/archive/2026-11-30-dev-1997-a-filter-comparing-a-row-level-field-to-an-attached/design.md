## Context

See proposal.md › Why. Reproduced on `main` b5cb96afd (SQLite + DuckDB, `tests/_dev1739_fixtures.py`):

- `type_position_conjunct` / `_field_blockers` (`slayer/engine/elaborate_env.py`) treat an aggregate as row-attached only when it is in `row_agg_set` — the grained aggregates and transform roots of the query's computed dimensions (`position_classes`). Anything else blocks field typing; with an off-grain row ref the conjunct is "valid as neither".
- A METRIC-typed filter is a combined consumer, so `check_combined_partition_keys` → `check_partition_key_resolves` raises PartitionKeyError for a partition key that is not a query dimension, even when a field reading would be legal.
- Every conjunct becomes a hidden slot + `MaskEntry(typing, stratum)`; the generator lowers FIELD masks to the host base WHERE, so host GROUP BY aggregates see every field mask. Synthesized producers inherit only `_population_masks` (FIELD, stratum 0) — local regroups (partitioned, grand total, windowed endpoints, transform domains), wrap attach, cross-model, re-aggregation, population disposition. `_shifted_frame` alone inherits every FIELD mask, un-substituted.
- Producers intern on their full synthesized plan; synthesis order follows grain dependencies only, falling back to source order on a cycle.
- Stratum-1 masks skip the population disposition (inline / semi-join / excluded).
- Already correct, pinned only: measure masks apply after transforms; the filter-only cross-model re-aggregation beside a sibling cross-model producer executes.

Principles in force: semantics Axioms 1, 2.2/2.3, 3.1, 5, 6, 8, 9, 11.3/11.4, 12.4, 13, 14 (amended); Laws 3, 4, 6, 7, 9; engine P4 (amended), P6, P9, P10; system P4, P10.

## Goals / Non-Goals

**Goals:**
- Filter typing derived from the term, in the checker, as two non-raising verdicts.
- One rule for which rows each producer reads, keyed on position, for every producer kind.
- Field-over-attached conjuncts restrict by association through the existing disposition.

**Non-Goals:**
- Raw-row queries (`distinct_dimension_values=False`): aggregates stay refused in every position (DEV-1736).
- Order targets: typing unchanged; a finer-grained aggregate order key in an aggregated query stays refused (Axiom 6).

## Decisions

Implementation shape:

1. **Checker verdicts** (`elaborate_env.py`). Per filter conjunct, a non-raising *measure verdict* — `row_refs_off_grain` empty and partition-key legality via the ONE non-raising partition-key predicate (DEV-2426 makes it determination against the grain, returning the undetermined witness) — and a non-raising *field-over-attached verdict*: constituents extracted with the existing helpers (`operand_constituents`, `constituent_grain`, row-window classification; a row-level windowed column is aggregate-free per Axiom 1; transform inputs, parameters, partition keys and active time bucket per Axiom 11), each with its grain (explicit, else the query grain, a transform's result grain), plus the resolved row home (Axiom 2.2/2.3) or the association restriction. `type_position_conjunct` applies the order: aggregate-free (outside whole-dimension subtrees) → field, stratum 0 iff it reads no aggregate even through a dimension, else 1; measure verdict ok → measure; field-over-attached verdict ok → field, stratum 1; else one PositionTypingError carrying both verdicts' reasons. `row_agg_set` borrowing is removed; `check_combined_partition_keys` reuses the measure verdict. Order targets keep their arms.
2. **Typed hand-off.** `ConjunctTyping` is built only from a successful verdict and carries, for a field-over-attached conjunct, its constituents (key, grain, home / association plan).
3. **Discovery** re-extracts the constituents from each conjunct's current key with the checker's one extractor (compile rewrites after typing, such as partition stripping, change the key), routing each at row phase like a dimension constituent (local / target-rooted / re-aggregation / transform root; ungrained at the query grain), asserting one disposition per required row set; `_assert_total_routing` covers ungrained leaves in FIELD masks.
4. **Row sets by position, mint then substitute.** (a) Every field-position constituent (dimension or field filter) is minted over the stratum-0 masks only. (b) Its attached value is substituted into the field predicate; every measure-position producer — host, local regroup, wrap attach, cross-model, re-aggregation, shifted frame — inherits every FIELD mask in substituted form only, reading the value through the attach edge. No rediscovery below a placeholder; an assertion rejects an inherited stratum-1 predicate holding an unresolved aggregate or transform.
5. **Ordering.** Each synthesis unit records explicit dependencies from its inherited masks (before and after substitution); topological sort; a cycle is a hard internal error.
6. **Interning.** Producer identity stays the full synthesized plan, inherited masks included, so producers over different rows differ by construction and over the same rows share one. Field-position constituents become attached keys, so they never share a host slot with a same-structured measure aggregate.
7. **Association.** A stratum-1 field conjunct goes through the same disposition as stratum-0. In a semi-join each constituent is synthesized over the stratum-0 rows and attached inside the correlated subquery at its complete grain; the whole conjunct (OR/NOT included) stays one existential predicate. An impossible home is refused by the checker (decision 1).
8. **time_shift and spine.** Substitution happens before the frame moves; per Axiom 11.3 an axis-free constituent keeps its in-frame value, a bucket-grained one is read in the moved frame. The substituted predicate reaches every measure home even where a spine unit drops the host mask.

Decisions log:

- D1 Axiom 14 wording (user, approved wording): "14. **Filters**: a field-typed filter masks the rows of the population and of every home before every aggregation in measure position, and never chooses a population (12.4); a measure-typed filter masks result cells after all values are computed, never changing a surviving cell's values. A conjunct types as a field when aggregate-free, a dimension's value counting as such; else as a measure when valid as one; else as a field over its attached constituents (2.3); else it is a type error [target: DEV-1997]. Evaluation is stratified by position: an aggregate inside a dimension or a field filter reads the rows kept by the field filters reading no aggregate, even through a dimension [target: DEV-1997]; every aggregation in measure position reads the rows all field filters keep [enforced: test:tests/test_dev1839_measure_execution.py] [target: DEV-1997]; …" (applied)
- D2 engine Principle 4 wording (user, approved wording): "4. **Interning is the dedup mechanism**: structurally-equal keys over the same rows (semantics Axiom 14) intern to one slot; public names are a separate namespace (one declared name, many aliases); filter/order-only values materialise as hidden slots trimmed from the public projection. [review] A value consumed at several attach phases over the same rows attaches once per phase over one interned producer — never a phase chosen by precedence." (applied)
- D3 Typing order — options: literal "valid-as-both types as field" (every HAVING-style filter becomes a row mask, shrinking coarser siblings) vs measure before field-over-attached. Taken: the latter (user).
- D4 Stratify by position, no producer exemption (user).
- D5 Ungrained constituents legal in field filters at the query grain (user).
- D6 Measure masks after all values — already true; pinned only (user).
- D7 Structural fix — term-derived typing in the checker + one position-keyed row-set rule for every producer kind — instead of patching the two refusals (default).
- D8 Raw rows out of scope; DEV-1736 owns raw-row aggregate positions (default).
- D9 Order targets keep today's typing; finer-grained aggregate order key stays refused under Axiom 6 (default).
- D10 Association through the existing population disposition, one code path (default).
- D11 Interning by full synthesized plan incl. inherited masks; no query-global switch (codex).
- D12 REMOVED + ADDED for the two positions requirements whose scenario titles invert — MODIFIED cannot rename a scenario (default).
- D13 Issue acceptance "equals the workaround restricted to above == 1, for every measure" means filtered by `above == 1` (user, per the issue comment).
- D14 Association lowering with attached constituents specified; impossible homes refused by the checker (codex).
- D15 Producer ordering by explicit mask dependencies; cycles are a hard error (codex).
- D16 Two non-raising checker verdicts; ConjunctTyping only from a successful one; check_combined_partition_keys reuses the measure verdict (codex).
- D17 Mint-then-substitute; no rediscovery below a placeholder; assertion on unresolved aggregates in inherited masks (codex).
- D18 time_shift/spine: substitute before moving the frame; Axiom 11.3 decides axis-free vs bucket-grained constituents; the predicate reaches every measure home under a spine unit (codex).
- D19 Constituent extraction via the existing semantic helpers; row-level windowed columns are aggregate-free (codex).
- D20 Discovery re-extracts constituents from the current key with the checker's one extractor, one disposition per required row set (codex; amended in review: compile rewrites after typing change the key).
- D21 Tests widened: boolean/NULL, dual-role plan shape, field-over-attached masks under windowed/cross-model/time_shift/multi-stage/spine, the comment's exact shape, every-measure equivalence for the cross-model and transform shapes, ordering, checker extraction (codex).
- D22 Golden byte-identity kept as `queries/positions` › Hidden position values are invisible in results requires; intended divergences listed individually for approval at pr-tests — rejected (codex) the proposal to drop the expectation.

## Risks / Trade-offs

- [Semi-join with an attached constituent may need generator support for an attach inside a correlated subquery] → design it in the generator's AST builders; if the existing semi-join emission cannot host it, STOP and ask (never narrow the scenario).
- [Mask dependencies can create producer cycles] → hard internal error plus tests covering every producer kind consuming a field-over-attached mask.
- [Value change for existing queries filtering a computed dimension that reads an aggregate beside a coarser measure] → BREAKING in proposal; spec scenario pins the new value; affected goldens listed for approval.
- [DEV-2426 edits the same typing function] → measure verdict calls its single partition-key predicate; whoever lands second merges.
