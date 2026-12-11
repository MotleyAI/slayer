## Context

Symptom: a time dimension (or `date_trunc` dimension) over `first` / `last` with no explicit ranking key fails with
`NotImplementedError: Ranked CTE cannot anchor a AggregateKey` (`slayer/sql/generator.py`, `_ranked_scope_expr`).
The failing key is the producer's **ranking key**, not a grain member. Probes on DuckDB (`tests/_dev1824_fixtures.py`):

| time dimension (month) | result today |
| -- | -- |
| `first(...)` / `last(...)`, default key; same as a `date_trunc` dimension | `NotImplementedError` |
| `max(first(...), partition_by=customer)` | `NotImplementedError` |
| `first(...)` cohort + measure `last(orders.amount)` | `NotImplementedError` |
| `first(...)` with an explicit key, or `min(...)` | rows |
| unbucketed dimension `first(...)`; measure `date_trunc('month', first(...))` | rows |
| `last(max(ordered_at, partition_by=[customer_id, ordered_at]), partition_by=customer_id)` | `TimeAxisError` (typed) |

Structural cause:

1. **The default ranking key is the one top-down input.** Every other input of an aggregation resolves bottom-up
   from its own parts (semantics Axiom 2.5), which makes producer dependencies acyclic by construction. The default
   ranking key is read from the enclosing query's dimensions (functional-form › Default ranking key), and nothing
   made that read acyclic: tier 2 (the first time dimension's un-truncated source) returns the ranked aggregation
   itself once a time dimension can hold it.
2. **DEV-2423 widened what reaches it.** Before it a time dimension's source was a row-level column; its D10 made the
   default key read an attached cohort value, exercised only for a non-ranked cohort ranking another aggregate.
3. **No plan-time guard.** A producer kernel's ranking key is never checked to be a row value of the rows it ranks;
   the only guard was the generator's render-time branch on key shape (engine Principle 6 violated), so the cycle
   surfaced as a `NotImplementedError`.

Principles: semantics Axioms 2.4 (ranking key determined by the home) and 2.5 (bottom-up resolution — the rationale
for acyclicity); engine Principles 4 (interning), 6 (placement from plan-time typing, never render-time key shape)
and 9 (user-facing errors stay the existing typed / resolution errors). Specs: `aggregations/functional-form` and
`queries/time-dimensions`, under the existing cross-cutting `aggregations` and `queries` entries; no new capability.

## Goals / Non-Goals

**Goals:**

- A default ranking-key candidate never contains the aggregation it ranks — for every producer kind (plain ranked,
  trailing-window ranked, target-rooted).
- A ranked producer's kernel cannot hold a ranking key that is not a row value of its rows; such a plan fails at plan
  time, and SQL generation never branches on it.

**Non-Goals:**

- Resolving the default ranking key once at bind time into the canonical aggregation key (desugaring the default into
  an explicit key): not needed to close this bug class, and nothing shows the binder's tier-1 resolution and the
  planner's disagreeing.
- Changing the explicit-ranking-key rules (behaviour; D12 restores their spec text), the over-cells default (the active time bucket), or the exhausted-cascade
  ranking-key resolution error.
- Any arc42 wording change.

## Decisions

- **D1 — symptom and cause** as in Context. (default)
- **D2 — skip, not refuse.** A self-containing default candidate is no candidate and the cascade continues, as for a
  candidate the home does not determine; the issue's acceptance (`first` cohort = `min` cohort) requires it. (user —
  issue acceptance)
- **D3 — containment at any depth.** A candidate is skipped when the ranked aggregation occurs anywhere in it (nested
  `max(first(...))`, a scalar call such as `date_add(first(...), …)`). A keyword-parameter occurrence takes the same
  traversal and gets no separate scenario. (default; codex finding 4 — keyword case rejected as no distinct path)
- **D4 — one rule, one resolver.** The filter runs once inside the resolver every ranked producer uses, before the
  tiers. The binder's tier-1 resolver is unchanged: tier 1 admits no aggregate-bearing candidate, so it is acyclic by
  construction. (default)
- **D5 — where and how containment compares.** Inside the resolver, where the candidates and the aggregation are both
  in the producer's coordinates (after re-rooting for a target-rooted producer and after grain settling), before
  attached-value substitution; compared by the interned key identity, never by spelling. Tested host-rooted and
  target-rooted. (codex finding 3)
- **D6 — the kernel types guard it.** `RankedProducerKernel` and `TrailingWindowProducerKernel` reject, at
  construction, a ranking key that still contains an unsubstituted aggregate or transform. Kernels are constructed
  with the substituted key — never a `model_copy(update=…)`, which skips validation — and a test asserts no final
  kernel holds such a key. (default, engine P6; codex finding 1)
- **D7 — generator raise is an invariant.** `_ranked_scope_expr`'s terminal raise becomes an internal `RuntimeError`
  (unreachable by D6), like the neighbouring "references a non-aggregate slot" invariant. (default)
- **D8 — explicit keys untouched.** The new rule covers default candidates only; an explicit ranking key stays
  governed by › Positional parameters fold onto declared parameter order — determined by the home per › An expression
  ranking key is judged by its leaves, an attached aggregate or transform included, never literal-only. An explicit
  key cannot contain the aggregation it ranks, so it needs no skip. (codex finding 2; CodeRabbit)
- **D9 — over cells.** A ranked aggregation over an aggregate operand defaulting to the active time bucket that is its
  own bucket already fails with `TimeAxisError`; a scenario pins it. (default)
- **D10 — exhausted cascade** keeps the existing ranking-key resolution error. (default)
- **D11 — no arc42 edit.** Axioms 2.4 / 2.5 already imply a well-founded ranking key; the spec states the rule.
  (default)
- **D12 — positional ranking-key wording restored.** DEV-2436's archive (`d9366768c`) replaced the DEV-2119 refusal
  of aggregate-bearing explicit keys (`d61755b8f`) with › An expression ranking key is judged by its leaves; DEV-2458's
  archive (`dfdeede33`), authored on the pre-DEV-2436 text, re-added it. The delta restores DEV-2436's sentence and
  invalid-key scenario, keeps DEV-2458's parameter list, and rewords the trailing sentence that followed from the
  refusal. Text-only: `tests/test_agg_positional_params.py` and `tests/test_dev2436_ranked_keys_and_supply.py`
  already pin the behaviour. (user; Fable review)
- **Existing test aligned**: `tests/test_law_guard_ratchet.py` drops `r"^Ranked CTE cannot anchor"` from
  `ALLOWED_EXPRESSIVENESS` — the raise is no longer a `NotImplementedError`, and a stale entry would license one.
  (user)

## Risks / Trade-offs

- Identity drift (D5): if the aggregation inside its producer is not interned identically to its occurrence in the
  candidate (settled grains, unmarked written grains, re-rooting), the filter misses and D6's invariant fires as an
  internal error instead of a wrong value — fail-closed, and the host-rooted / target-rooted / nested scenarios cover
  it.
- Constructing kernels with the substituted key changes `_decided_kernel`'s shape; the trailing-window kernel already
  substitutes before construction, the ranked one must follow.
