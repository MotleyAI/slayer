## Context

See proposal.md › Why. A producer root's grain key may itself be an aggregate or a transform — a key the grain
determines (`queries/semantics` Axiom 5), opaque and standing for its own grain members (Axiom 2.3). Every plan that
joins the producer back on that key, or supplies rows on it, has to read it through the key's own attached value. Today
each consumer does that by hand, and four do not. Probes on `main` at `0ed789bb5` (throwaway edits, reverted):

1. **Discovery carry.** `_Walker.carried_keys` (`slayer/engine/compile/discovery.py`) routes a root's undimensioned
   partition keys from two call sites only — a transform consumer and an admitted combined root. A row-attach input (an
   aggregate-valued parameter: repros A, B) and a re-aggregation root (C, C1) never carry theirs, so the attach's
   `on=` names an aggregate nothing routes and `_assert_total_routing` raises the bare `ValueError`. Calling the carry
   on every non-inline emission made A and B compute with hand-checked values.
2. **Combined re-aggregation join keys.** `_desugar_regroups` (`stages.py`) synthesizes combined re-aggregations with
   `known=answers.at("row")` — the row-phase re-aggregation answers only, not the row-local producer answers minted
   just before (`mapping`, `stages.py` ~5293–5301). Its `on=` key stays the raw aggregate. Every other combined
   producer joins on the row answers. Passing `mapping` fixed C's join.
3. **Row supply.** `row_supply._Rule._operand` reads a nested operand (re-aggregation, transform) onto its agreement
   keys — the query keys in its grain. A re-aggregation grained only by an aggregate-valued key shares none, so the
   operand rows are read onto `()`: an empty-keyed restriction the generator renders as `EXISTS (SELECT FROM …)`, a
   parser error. `constituent()` treats the same case for a plain aggregate as "agrees with every cell" (`[]`).
4. **Re-aggregation operand.** With 1–3 applied, C1 (an aggregate outer key the operand grain `{city}` does not
   determine) computes the key `sum(amount, partition_by=region)` inside the operand producer as an answer at the
   operand's grain (`SUM(amount) GROUP BY city`), dropping its own `partition_by=` — wrong values (EU 30 / US NULL for
   EU 20 / US 40). The producer nesting rule keeps a producer's own off-grain answers inline as "the synthesizer's
   disposition", and `_assert_total_routing` runs only at the top level, so nothing catches it.

Principles that apply: `queries/semantics` Axioms 2.3, 2.4, 5, 8, 9, 10, 11.4; `python.engine` P4 (one interned
producer per phase), P6 (placement from stage and mask typing, never key shape), P9 (user-facing type errors raise in
the checker); system P4 (AST-built SQL), P10 (one typing). No arc42 or LikeC4 change.

## Goals / Non-Goals

**Goals:**
- Each gap closed by one rule, applied wherever the concern arises, so the bug class cannot recur at a new call site.
- A misrouted aggregate inside a synthesized producer fails loudly instead of returning wrong values.

**Non-Goals:**
- No change to which queries are refused: every refusal stays the checker's (engine P9), and the A0-shaped refusals
  (an aggregate key the query grain does not determine, in any combined position) keep their typed error.
- No requirement text changes; the corpus already requires these queries to compute.

## Decisions

1. **One structural fix for the class, not four instance patches** — the four gaps are one missing rule ("an
   aggregate-valued grain key is read through its own attached value wherever it is read") repeated by hand at each
   consumer. Alternatives: patch the three repros' call sites only — rejected, it leaves the other consumers (and C1's
   silent wrong values) standing. Grounding: Axioms 2.3, 5, 9; engine P6. (default)
2. **Carry at emission.** Every non-inline producer root's grain keys that no dimension names are routed at the one
   point a root is emitted, replacing the admitted-combined `carried_keys` call site; an in-place transform, never
   emitted, keeps its own. A row-attach root its producer does not nest is emitted inline by discovery, so its inputs
   are emitted there too. Emission does not gate on determination: refusals are the checker's (engine P9). (default; the gate part of Codex finding 1 rejected (codex))
3. **One join-key rule.** Every attach's join keys read through the answers minted at earlier phases — combined
   re-aggregations take the row-phase producer answers as every other combined producer does. Row units are synthesized
   before combined re-aggregations today, so no reordering is needed. (default; rejected (codex): Codex finding 2 — the
   claim that combined re-aggregations are synthesized before the row-local answers — contradicted by
   `_desugar_regroups`, where row units are minted first, and by the probe.)
4. **One "agrees with every cell" rule.** A constituent reading no agreement key adds no restriction, a plain aggregate
   and a nested operand alike. (default)
5. **A re-aggregation operand reads an aggregate-valued outer key at the key's own grain**, joined per operand cell —
   attributed when the operand grain determines it, associated (default / `"associate"`) or refused with the typed
   partition-key error (`"broadcast"` / `"error"`) when it does not, exactly as a field outer key resolves (› A
   re-aggregation's outer grain is judged against its operand dataset); never computed as an answer at the operand
   grain. Covered for local and cross-dataset keys. (default; mode and cross-dataset coverage (codex))
6. **Producer-level routing invariant.** Every synthesized producer checks that each aggregate it leaves inline sits at
   a grain its own grain determines, else raises the internal routing error — so gap 4's class fails loudly. If the
   invariant fires on a shape the nesting rule legitimately keeps inline, implementation stops and asks rather than
   weakening it. (codex)
7. **Scope beyond the literal repros** — C1, C4, A1, the cross-dataset outer key and the computed-dimension, filter
   and order positions are included: the corpus already requires them ("Attached parameters on row-level sources", "A
   re-aggregation's outer grain is judged against its operand dataset", "Determined partition keys execute as their
   by-name spelling"), and fixing only the repros turns C1 from a crash into silent wrong values. (default)
8. **Scenarios added to the existing requirements** (MODIFIED, requirement text verbatim) rather than a new
   requirement restating them. (codex)
9. **A0 refusals guarded in every position** — measure, order key, transform input, and a
   re-aggregation's outer key the query grain does not determine. (codex)
10. **The DEV-2522 follow-up naming scenario** lands here under `queries/measure-naming` › Derived names spell every key
    from the expression, as the issue asks once A compiles. (default)

## Risks / Trade-offs

- [Carrying at every emission routes more keys than today] → a key already a dimension is skipped as now; the full
  routing, golden and partitioned-aggregate suites guard against producer-count or SQL-shape drift.
- [The producer invariant fires on a legitimate shape] → stop and ask (Decision 6); never weaken it silently.
- [Weak oracle for B: one order per month makes every weight constant in its cell] → the tests add a variant whose
  weight differs between the rows of one cell, with a hand-computed oracle.
