## Context

Three code paths pick "the dataset that determines a set of inputs":

- `source_frame` (`slayer/engine/population/anchors.py`) — an aggregation's source anchor (Axiom 2.6): the
  strictly-minimal candidates, grouped by `_mutual_classes`; several classes raise the ambiguity error, one class of
  one dataset is the frame, one class of several (one-to-one twins) returns `None`, so input safety refuses with a
  misleading "no dataset determines" error.
- `_choose_anchor` / `select_from_verdicts` (`slayer/engine/population/inference.py`) — the dimension anchor
  (Axiom 12.2): the Ossie-qualified anchor, else the unique fewest-total-hops viable candidate.
- `recommend_population` (`slayer/engine/query_engine.py`) — its own fewest-determination-hops pick with a
  mentioned-dataset and name tie-break; no Ossie precedence.

Probe on `ed6d60051` (DuckDB and SQLite), schema `a → x`, `a → y`, `b → p → x`, `b → q → y`: `dimensions=[x.v, y.w]`
and the computed dimension `x.v || '-' || y.w` answer from `a`; `recommend_population(["x.v", "y.w"])` recommends
`a`; `count_distinct(x.v || '-' || y.w)` is refused with the ambiguity error under no population, `population: a`
and `population: b` alike, suggesting `count_distinct(a.x.v || '-' || a.y.w)`. One-to-one twins `u → v`:
`source_frame([u, v])` returns `None`.

Symptom: a hop-count guess for the dimension anchor. Structural cause: one rule ("the closest determining dataset,
ties refused") implemented three times, two of them wrong. Fix: one helper computes the closest candidates from a
candidate set and a determination relation; every surface calls it.

Principles: semantics Axioms 2.6, 2.8 and 12.2 (`architecture/semantics.arc42.md`); system §3 fail closed;
engine principle 3 (resolution is pure — the helper is a pure function over a datasets-by-name map). All code stays
in `engine.population` and `engine`; no model or arc42 change.

## Goals / Non-Goals

**Goals:**
- The dimension anchor, `recommend_population` and an aggregation's source anchor share one closest-candidate rule;
  hop counts decide nothing.
- Several closest candidates, one-to-one twins included, are refused on every surface with the error naming them.
- One wording, "closest", in specs, docs, help, tool descriptions and error text.

**Non-Goals:**
- `architecture/semantics.arc42.md` keeps its word "smallest" (a separate, approved edit).
- The stored-query upgrade's reconstruction of the pre-2.0 reading (`qualified_references._inferred_population`).
- `recommend_population` attachment-only selection, `root_hint`, coverage, lenient ambiguity paths, linkage warnings.
- Linkage, product groups, spine factor-out: unchanged, apart from the per-group selection rule.

## Decisions

1. **One closest-candidate helper.** In `anchors.py`: given candidates and a `determines(c, d)` relation, return the
   closest classes — candidates every candidate they determine determines back, grouped into one-to-one twin classes.
   Exactly one class of exactly one dataset is the answer; anything else is a refusal by the caller's error.
   `source_frame`, `_choose_anchor` and `recommend_population` call it. (default — structural fix)
2. **The determination relation is the caller's hop rule.** Dimension anchor outside raw rows: one join path whose
   every hop is provably to-one or an unproven hop in its declared direction (association), the same rule its
   viability uses. Raw rows and the aggregation source: provably to-one only. A strict order for the dimension
   anchor would turn unknown-cardinality cases into ties that answer today. (default)
3. **`recommend_population` runs the full dimension-anchor selection** — Ossie precedence, then the closest valid
   root — over its valid roots (strict, else lenient, as today). Options: full selection / closest rule only. Taken:
   full selection, so the two surfaces cannot disagree by construction. (user)
4. **"Closest" wording everywhere**, including the `queries/semantics`, `queries/window-functions` and
   `mcp/tool-surface` specs and the `source_frame` / `home.py` texts. Options: everywhere / the issue's list only.
   (user)
5. **Legacy stored stages without `population`** are inferred again on every run under the new rule and refuse on a
   tie. Options: new rule / old hop pick as fallback. Taken: new rule — the fallback keeps a guess alive in a second
   code path. (user)
6. **A closest twin class of more than one dataset is refused** for the dimension anchor (TIE). The directed-cycle
   scenario requires it, it matches `source_frame`, and the alternative lets hops decide inside the class. (default)
7. **`qualified_references._inferred_population` keeps its pre-2.0 rule.** It only chooses the dataset a pre-2.0
   root-less stage's references are qualified from, reconstructing the path the pre-2.0 engine read them along; the
   converted stage keeps no `population` (`_qualified_stage` rebuilds the query from its own fields), so at run time
   it is inferred by the current rule (Decision 5). Another rule would qualify references along paths they never
   read, changing their meaning or making stored queries unloadable. Stated in the PR body. (default; rejected
   (codex) finding that this contradicts Decision 5 — load and run are different steps)
8. **`CandidateVerdict.total_hops` and the hop-based `select_from_verdicts` are removed**; nothing decides by hops.
   `tests/test_dev1871_population_routing.py::TestRoutedHops` is replaced by closest-order assertions (needs the
   user's test-alignment approval in pr-tests). (default)
9. **One-to-one twins as an aggregation's source candidates raise the ambiguity error** naming each twin's spelling,
   as `queries/semantics` › An aggregation binds from its own anchor already requires ("tied minimal candidates"),
   instead of returning `None` into the input-safety error. Options: in scope / keep and file separately. (user)
10. **The issue's "naming the population answers all three" is corrected for the aggregation.** Axiom 2.6 reads an
    aggregation from its own anchor, never through the population, and `queries/semantics` › Tied minimal datasets are
    refused pins the refusal under a named population; the probe confirms it. Acceptance: the aggregation is refused
    under every population, and its spelling from `a` executes. (default — the spec decides)
11. **The TIE error summary is reworded** to the closest vocabulary; reason code and payload unchanged; no test pins
    the wording. Rejected (codex): a wording snapshot. (default)
12. **Scenario titles stay.** OpenSpec keys a MODIFIED requirement's scenarios by title and refuses to drop one, so
    `Leaves anchored apart meet at the smallest determining dataset` and `Ossie's anchor takes precedence over fewer
    hops` keep their titles; their bodies carry the closest wording. (The approved plan said REMOVED + ADDED for the
    first; REMOVED applies only to whole requirements.) (default)
13. **Tests replacing hop totals (codex):** unit tests on the helper for a comparable chain, non-comparable
    candidates, one-to-one twins and the directed cycle. (codex)
14. **An unproven hop never makes a source candidate (codex):** a scenario pins that association orders dimension
    candidates but never makes an aggregation's source frame. (codex)
15. **The repro's aggregation asserts the typed contract (codex):** `UnresolvableDimensionRelationshipError` naming
    both spellings, separate from `PopulationInferenceError`. (codex)
16. **Release note in the PR body**, not a file: a root-less query or legacy unpinned stored stage whose dimensions
    two non-comparable datasets determine is now refused naming the candidates (name the population to keep the old
    answer); `recommend_population` now applies Ossie precedence; twins as aggregation-source candidates get the
    ambiguity error. (default)
17. **The only closest candidate is the anchor only when every other viable candidate reads the dimensions through
    it** — its path to each dimension is its route to that candidate followed by that candidate's own path. A
    candidate reading a dimension around it makes a TIE naming the closest candidate and the closest of those
    reading around it. Found in pr-implement: notebook 3's `customers.name` + `stores.name` under the `home_store`
    extension (2,569 rows from `customers`, 2,580 from `orders`) was refused on `main` by equal hop totals and
    answered from `customers` under Decisions 1–2, because `orders` determines `customers` yet reaches `stores` by
    its own edge. The premise that a finer candidate reads through the coarser one holds for an aggregation's source
    (exactly one to-one path), not for the dimension anchor (binding's route). Options: this condition / re-bless the
    notebook / replace determination by reads-through alone (twins stop being refused). `recommend_population`
    inherits it through the shared selection. (user)

## Risks / Trade-offs

- [A query that answered by the fewest-hops pick now fails] → the tie error names the candidates and the remedy;
  release note.
- [Legacy unpinned stored stages fail at run] → same error; loading is unaffected.
- [Association-aware determination between candidates is a new search] → bounded like viability probing (one path
  search per candidate pair, capped at two paths); candidates per group are the component's datasets.
- [PR #728 (DEV-2595) rewords `docs/concepts/queries.md` to "fewest relationship hops"] → whichever merges second
  reconciles that sentence to "closest".
