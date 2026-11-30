## Context

Symptom: an explicitly grained aggregate is refused once bucketed — as a `time_dimensions` field
(`TimeDimensionFieldError`, "row-level"), as a `date_trunc` dimension or a `date_trunc` nested in any expression
(`GranularityCallError`, wrong shape), and as a measure — while the same value un-bucketed, or under `year(…)`, is
accepted.

Structural cause:

1. **The bucket's phase is pinned.** `TimeTruncKey.phase` is hard-coded `ROW`; every other scalar (`year`, `cast`,
   arithmetic) derives its phase from its operands. Engine Principle 6 ("phase is intrinsic to the term") is violated,
   and the two refusals the issue names (`_bind_date_trunc`'s phase check, `check_time_dimension_row_level`) only
   guard that pin — the first an algebra type error raised in the binder, outside the checker (engine Principle 9).
2. **A time dimension is a second dimension code path.** Computed dimensions get the dimension-position typing (Axiom
   9 residue, raw-rows rule) and regroup discovery (`consumer_roots` → `discover_roots`, attached values substituted
   before staging); time dimensions skip both and survive only because their bucket cannot hold an aggregate.
3. **The active time bucket is a by-value copy of a grain member.** `PreboundQuery.main_time_key` is passed through
   unchanged by the regroup substitution (`compile/stages.py`) while the grain is rewritten, so the windowed producer
   finds no axis ("Windowed metric could not resolve its time dimension"). Homing keeps it in sync by hand.
4. **Walks treat the bucket as a column leaf** (`row_refs_off_grain` and peers) instead of a call over its operand.

Probe (temporary edits, reverted): fixing 1–3 made every dimension/time-dimension scenario in the delta specs return
its hand oracle on SQLite and DuckDB (cohort Jan 140 / Feb 70; `cumsum` 140/210; `window='3m'` 140/210; cohort ×
order month 55/85/70; stage re-bucket year 210, day refused). It also showed the ungrained case silently accepted
(cause 2) and the measure position refused through cause 4.

Principles: semantics Axioms 2.3, 2.4, 4, 6, 9 (closure + residue), 11.3, 12.4, 13, 15 and Law 4; engine Principles
6, 9 and 10; system Principles 4 (sqlglot AST) and 10 (one typing). Specs: `queries/time-dimensions`,
`queries/time-points`, `queries/date-functions` — all under the cross-cutting `queries` entry; no new capability.

## Goals / Non-Goals

**Goals:**

- The bucket is an ordinary phase-polymorphic scalar: legal wherever `year(x)` of its operand is.
- A time dimension is a dimension: typed and discovered by the computed-dimension path, so a grained attached value
  works in every time position and an ungrained one is refused by the same typed error.
- The active time bucket can never drift from the grain.

**Non-Goals:**

- Changing the `date_trunc` order-key rule for a row-level operand (projected-time-dimension match, else the remedy
  error) — unchanged.
- Changing default ranking-key resolution order for `first` / `last` — unchanged; only its reading of an attached
  value is specified.
- Any arc42 axiom wording change — the axioms already cover this; only enforced-test lines are added.

## Decisions

- **D1 — the bucket takes its operand's phase.** `TimeTruncKey`'s phase is its source's, like every other scalar
  key. (default; engine P6)
- **D2 — the refusals go.** `_bind_date_trunc`'s phase refusal and `check_time_dimension_row_level` are removed; the
  `date_trunc` shape error is purely syntactic (no / extra arguments, non-literal unit, `*`, keywords); the
  temporal-type check stays. (default; engine P9)
- **D3 — a time dimension is a dimension.** The time-dimension prefix is dimension position under the one
  classification the checker and regroup discovery use for computed dimensions: its bucket goes through the
  computed-dimension typing (`check_computed_dimension`, located at `time dimension '<name>'`) and through regroup
  discovery, which substitutes its attached values by row-phase attached reads before staging — the same invariant
  computed dimensions holding aggregates already rely on. No separate time-dimension classification. (default;
  codex finding 1 folded in part — a separate classification rejected, see below)
- **D4 — one prebound key rewrite.** Homing and regroup substitution derive every key-bearing field from one
  substitution result: declared keys, filters (date-range masks included), order keys, transform `time_key`s, the
  window axis and `main_time_key`. No site keeps a copy in sync by hand. Invariant: after homing and regroup,
  `main_time_key` and every transform `time_key` equal a grain member structurally, and every grain member is
  `ROW`-phase. (default; codex)
- **D5 — per-walker treatment of the bucket.** Dependency and materialisation walks descend into a bucket's operand,
  so its aggregate gets a producer. Grain and off-grain typing walks stop at a bucket equal to a projected grain
  member (it is the grouped value, Axioms 2.3 and 9) and otherwise descend into the operand like any scalar call. No
  walk treats the bucket as a column leaf. (default; codex)
- **D6 — `date_trunc` order key.** It first matches a projected time dimension (unchanged). With none matching, an
  operand reading an aggregate or transform makes it an ordinary expression order key typed like any other; a
  row-level operand keeps today's remedy error. (user — scope option A)
- **D7 — raw rows.** An aggregate in a time dimension under `distinct_dimension_values=False` fails with the
  computed-dimension raw-rows error. (default)
- **D8 — ungrained aggregate.** An aggregate with no explicit grain, not typed by an aggregate operand, in a time
  dimension fails with the computed-dimension `partition_by=` error naming the time dimension. (default)
- **D9 — transforms inside a time dimension.** They follow the computed-dimension rules; a time-ordered one whose
  axis would be the time dimension itself fails with the Axiom 11.3 time-axis error. (default)
- **D10 — ranked default key.** `first` / `last` default-rank by the time dimension's per-row value as before; over
  an attached value the key reads the attached value broadcast onto the home's rows and is judged by Axiom 2.4's
  determination rule (a home that does not determine its grain members skips it as a candidate, as for a row-level time dimension). Ties on the cohort
  value are the accepted nondeterminism of semantics §5, so tests use tie-free shapes. (default; codex)
- **D11 — bucket provenance is typed.** A bucket's recorded granularity and time zone are part of its operand's type:
  a value-picking aggregation (`min`, `max`, `first`, `last`) keeps its input's, any other aggregate is unbucketed;
  the re-bucketing and zone checks read that type, never an aggregate's interior (Axiom 9 opacity). (codex)
- **Scope — the bucket of an aggregate in measure, filter and order positions is in scope**: option A (include,
  closing the whole position-dependence class) over B (limit to dimension positions, keeping a refusal that would need
  an unmotivated axiom exception). (user)
- **Existing tests aligned**: `tests/test_dev2119_expression_time_dimensions.py::TestExpressionTyping::test_aggregate_inside_rejected`
  becomes `test_grained_aggregate_buckets` (executed per-month oracle) plus an ungrained sibling asserting the
  `partition_by=` error; the `tests/_dev1871_raise_ledger.py` row for `check_time_dimension_row_level` is removed and
  new / changed raise sites get rows per the ledger's convention. (user)
- **arc42 (user, approved wording)**: in `architecture/semantics.arc42.md` Axiom 13, after the line
  `[enforced: test:tests/test_dev2119_ranked_expressions.py]`, insert
  `    [enforced: test:tests/test_dev2423_aggregate_time_buckets.py]`; in `architecture/python.engine.arc42.md`
  Principle 6, after `   [enforced: test:tests/test_dev1800_materialisation_stage.py]`, insert
  `   [enforced: test:tests/test_dev2423_aggregate_time_buckets.py]`.
- **Scenario title kept**: `queries/time-dimensions` › "Aggregate inside a time dimension rejected" keeps its title
  (a MODIFIED delta cannot rename a scenario) with its body now the ungrained `max(created_at)`. (default)
- **Requirement renamed**: `queries/time-points` › "A granularity call is a row-level expression in every position"
  → "A granularity call is an expression in every position" (`validate --strict` accepts the RENAMED + MODIFIED
  pair). (default)
- **Rejected (codex)**: a separate dimension-position / time-axis classification for aggregate-bearing time
  dimensions — it would reinstate the second dimension code path this change removes; BASE staging is correct because
  regroup substitution makes every dimension value row-phase before staging (asserted by the D4 invariant test).

## Risks / Trade-offs

- `TimeTruncKey` has ~150 references (stages, generator, relationship safety, spine, shift, ranked planner, response
  meta). Any that assumes a row-level source is now reachable with an attached / aggregate one. Mitigation: D3's
  substitution makes the bucket row-phase before compile for dimension positions; measure-position buckets are
  ordinary composite slots; the executed scenarios cover every time position on two backends.
- Changing dimension-position classification for time dimensions could perturb SQL for ordinary row-level time
  dimensions. Mitigation: the existing time-dimension, spine and golden suites are in the local test scope.
