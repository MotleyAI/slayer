## Context

See proposal.md › Why. Traced on `main` at `0c615221c`:

- For a joined population, the bundle's `population` is the first operand that is a stored dataset
  (`follow_sibling_chain`). When that operand is query-backed, the bundle carries it in stored form: no fields,
  `source_queries` set.
- `_StagePlanner.__init__` strips query-backed datasets from the statement bundle's `referenced_datasets`, not from
  its `population`.
- `ResolvedSourceBundle.datasets_by_name` is first-wins, the population first. `_build_joined` (added by DEV-2985)
  assembles the build's universe from `extended.datasets_by_name`, where `extended` is the statement bundle with the
  spliced, as-read datasets appended to `referenced_datasets`. The stored-form population shadows the as-read
  dataset of the same name; the alias gets no fields; the `on` is refused.
- Before DEV-2985 the operand lookup asked the planned stages (`state.schemas`) first, so the stored form was never
  picked. The sibling stage of the issue's shape matters only because it makes the query-backed dataset the first
  stored operand.
- Every joined test, DEV-2985's included, puts a table-backed dataset first, so no test had a query-backed dataset
  as the bundle's population.

**Symptom:** the refusal above. **Structural cause:** one dataset name reaches the planner in two forms (stored and
as-read), and each site that merges dataset maps picks one by merge order. **Grounding:** engine P5 (a stage is read
only as the dataset its schema defines, bound like any other dataset; a spliced query-backed dataset is a stage);
engine P3 (the binder is a deterministic function of the bundle); engine P11 (stage identities are minted apart from
dataset names, which is what makes the maps disjoint); system P11 (a stored joined query is planned at save by the
same planner); semantics Axiom 16. No arc42 contradiction.

Verified by throwaway probes (reverted): with the entry invariant alone, ten variants of the issue's script return
the rows of `58a635df` and 6844 joined / query-backed / stage unit tests pass; with the invariant and the
one-form checks as assertions, 4741 joined / query-backed / splice / composite tests pass and no check fires.

## Goals / Non-Goals

**Goals**

- A query-backed dataset is held by the stage planner in one form per attempt: as a placeholder until spliced, as
  read once spliced. Its stored form stays in `query_backed` only.
- A name that arrives in two forms fails loudly, at the place the maps are merged.
- The class is pinned by a law: a joined relation's rows do not depend on what backs an operand.

**Non-Goals**

- Changing which dataset the bundle builder names as a joined population's `population`: consumers outside the
  planner (datasource resolution, normalization) read it.
- Adding sibling stages to the universe `unnest` hops and alias edges read (decision 6).
- A Tier-1 server check (decision 7). A 1.x backport (decision 8).

## Decisions

1. **Structural fix over instance fix.** Options: restore a "planned stages first" precedence in `_build_joined`'s
   lookup / remove the second form at the planner's entry and refuse two forms. Taken: the second; the first leaves
   every other first-wins merge exposed. `(user)` — "go for the structural, clean solution".
2. **A spec requirement for operand backing**, extending the issue's three cases to the whole regressed class
   (query-backed first: single stage, beside a sibling stage, self-join; the inner join). `(user)` — approved
   extension of the issue's scope.
3. **The law test is its own file, tagged on engine P5.** Options: new `tests/test_law_joined_operand_parity.py`
   with a tag on P5 / the matrix added to `tests/test_law_stage_dataset_parity.py`. Taken: the first. `(user)`.
   The edit to `architecture/python.engine.arc42.md`, principle 5, one line added after its two existing tags, the
   principle's wording unchanged — `(user, approved wording)`:

   ```
   [enforced: test:tests/test_law_joined_operand_parity.py]
   ```
4. **The invariant is enforced at the planner's entry.** Options: the planner's statement bundle / the bundle
   builder. Taken: the planner; see Non-Goals. One helper builds the statement bundle: query-backed datasets
   stripped from `referenced_datasets` (as today) and a query-backed `population` dropped. `data_source` is still
   read from the incoming bundle. `(default)`
5. **Two forms refuse with an internal error naming the dataset, not an `assert`**: it must hold under
   `python -O`. `(default)`
6. **`unnest` hops and alias edges keep reading the universe without sibling stages.** Stored definitions never
   see a stage name (engine P11); adding them changes behaviour this issue does not cover. Operand lookup reads one
   mapping that adds the sibling stages to that universe. `(default)`
7. **No Tier-1 server check.** The fix is in the planner and emits only SQL shapes already emitted; the law runs on
   SQLite and DuckDB. `(default)`
8. **No backport.** `(default)`
9. **What the one-form check compares.** A spliced dataset's final stage keeps the dataset's name
   (`localize_stages`), and `_known_datasets` files it among the datasets. The check refuses a planned stage's or
   spliced dataset's name only when the *statement's* datasets already hold it; by decision 4 they hold no
   query-backed dataset, so a splice inserts and never replaces. `(codex)`
10. **A lowering base that is the query-backed population.** `_lowered` resolves its base through the statement's
    datasets; a query-backed base that is not the population already resolves to none there and is read as the
    sibling its schema defines. With decision 4 the population takes that same path instead of being hosted in
    stored form. A test pins an inferred stage whose host and lowering base is the query-backed population, with one
    variant under a query time zone. If it fails, `_lowered` resolves the base from the planner's as-read map
    (`_known_datasets`). `(codex)` — two findings (the `None` base; `_lowered` and `_base_time_dimension` reading
    one source through two representations).
11. **The operand mapping is checked after extensions and variable binding.** `_build_joined` checks the assembled
    mapping (statement datasets with the query's extensions applied, spliced datasets as read, placeholders, sibling
    stages), not the entry bundle alone. A law case applies an extension and a variable to the query-backed
    operand. `(codex)`
12. **The law covers every join family.** One case each for `right`, `full`, `using`, `natural`, a nested relation
    and an `unnest` path, with the query-backed dataset as the first stored operand, each compared with its
    all-table twin. `(codex)`
13. **`_hosted` no longer re-adds a query-backed former host.** Intended: the stored form has no place in a stage's
    universe. Covered by the single-stage *query-backed dataset as the first operand* scenario and decision 10's
    test. `(codex)`

Codex findings not folded: none.

## Risks / Trade-offs

- [A reader of `self.bundle.population` assumed it set for a query-backed population] → the 6844-test probe passed
  with it dropped; decision 10's test covers the one reader Codex could not clear (`_lowered`).
- [The one-form refusal fires on a legitimate shape] → the probe ran it as an assertion over 4741 tests without a
  hit; `tests/test_query_backed_named_like_a_table.py` and `tests/test_dev1966_stage_scope.py` are in the local
  test scope.
