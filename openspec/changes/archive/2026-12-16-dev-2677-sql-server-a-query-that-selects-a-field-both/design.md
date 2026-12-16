## Context

Engine principle 4 interns structurally equal keys to one slot with many public names, so `customers.region` and
`{"field": "customers.region", "alias": "area"}` are one slot. The planned order (`PlannedQuery.order`) is built in
one place, the order-entry loop of `slayer/engine/compile/stages.py`, and gets one entry per order item even when
two items resolve to the same slot. Every `ORDER BY` emitter (combined statement, CTE-chain producer, host base)
renders one term per entry, so a repeated slot renders a repeated term.

A live probe on SQL Server 2022 established the dialect facts: error 169 fires on any repeated statement-level
`ORDER BY` term (same or opposite direction, qualified column, expression, subquery column); a column next to its
alias (`ORDER BY r, a`), `OVER (ORDER BY r, r)`, `PARTITION BY r, r` and `GROUP BY r, r` are all accepted.

Principles that apply: engine P4 (interning is the dedup mechanism; names are a separate namespace — order is over
values), engine P1 (typed pipeline: no text rewriting of the order), sql P9 (fail closed: never emit invalid SQL).
No arc42 or LikeC4 edit.

## Goals / Non-Goals

**Goals:**
- The planned order names each slot at most once, whatever produced the order (default order, written order,
  saved query, query-list stage, the SLayer SQL front end).
- A planned query with a repeated order slot cannot be constructed.

**Non-Goals:**
- Repeats inside `OVER (ORDER BY …)`, `PARTITION BY` and `GROUP BY` (accepted by SQL Server).
- Two distinct sort values over one field — the `MIN`/`MAX` order wraps a grouped unprojected field gets for
  ascending vs descending; they are different slots and different terms.
- Any warning or refusal for a written repeated order key.

## Decisions

1. **Fix level: a planner invariant.** While building order entries, an entry whose slot already has an earlier
   entry is dropped. Alternatives: dedupe only the default order (misses written repeats and two aliases of one
   metric), or dedupe per emitter (three emitters that must agree by hand). *(default)*
2. **The first entry wins**, keeping its direction and NULL placement, whatever a later entry for the slot says: in
   SQL a later equal key never changes row order, so results are unchanged on every database. *(default)*
3. **No refusal, no warning for a written repeat.** It is valid SQL that answers today on every other database, so
   refusing regresses it; it is not a slack shape (engine P7) because nothing is rewritten. *(default)*
4. **Window, `PARTITION BY` and `GROUP BY` repeats are untouched** — SQL Server 2022 accepts them (live probe).
   *(default)*
5. **Spec home: an ADDED requirement in `queries/result-order`**, which owns result-row order;
   `models/semantic-model-documents` is unchanged — the `a09_aliases` gap is a test declaration, not a spec
   deviation. *(default)*
6. **Sequencing with the corpus re-vendor:** the re-vendored `a09_aliases` (each field bare and aliased) and its SQL
   Server gap reached main and were merged into this branch, so the gap is removed here directly. The open DEV-2663
   branch conflicts with main and is merged once it no longer does; it touches nothing this change depends on.
   *(user)*
7. **Dedup by slot, not by order spec.** Codex proposed deduping order specs by value before the hidden `MIN`/`MAX`
   wraps are synthesised, to avoid dead wraps. Rejected: a wrap is keyed by (value, direction), interned once, and
   gets at most one late producer, so dropping an entry whose slot an earlier entry already sorts by never leaves a
   wrap or producer unread; deduping by value would instead drop the `MAX` tie-breaker of `x asc, x desc` on an
   unprojected grouped field and change today's row order. The spec says "sorted value", and a test pins that
   shape keeping both wraps with no dead CTE. *(rejected (codex), user)*
8. **Tests reach every `ORDER BY` emission path** — combined statement (cross-dataset `a09` shape), host base
   (single-dataset shapes), CTE-chain producer (a transform with its time dimension bare and aliased) — plus a
   query-list final stage and a saved query run by name. *(codex)*
9. **`PlannedQuery` refuses a repeated order slot** (a validator on its order), failing closed in every test run on
   every dialect should a future planner path reintroduce a repeat. The dedup stays at the planner site rather than
   a normalising validator: silently rewriting the order in the IR would hide the planner bug, and `model_copy`
   skips validators. *(codex)*

## Risks / Trade-offs

- [A `PlannedQuery` built through `model_copy(update=...)` skips the validator] → the planner's dedup is the
  primary guarantee; the validator backstops every direct construction, which is how both planner sites build it.
- [A hidden slot reached only by a dropped entry] → impossible: an entry is dropped only when an earlier entry
  sorts by the same slot, which therefore stays read.
