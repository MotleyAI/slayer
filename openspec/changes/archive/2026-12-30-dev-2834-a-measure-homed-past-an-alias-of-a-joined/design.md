## Context

A joined population `J` gives each alias `a` a dataset of its own: the distinct rows of `a`'s operand that `J` reaches.
An aggregation homed there is right. A dataset reached *past* `a` is not one of these: it is the stored dataset, or a
stage operand's own carried-alias rows, whole. Probed on `main` at `6d2f81183` (scott, DuckDB):

| Shape | Saved metric | Hand-written aggregate |
| -- | -- | -- |
| Stage operand that joins, `m.x.sum_sal` / `m.x.emp_count` | 29,025 / 14 (want 19,275 / 6) | the same wrong figures |
| `m.emp_to_dept.dept_count`, ungrouped | 4 (want 3) | 4 |
| The same, `e.ename = 'SMITH'` in `on` | 4 (want 1) | 4 |
| The same, by `e.job` | `MANAGER → 3` (want 1), no error | right |
| Stage operand, by `e.job` or filtered on `e` | "reached by more than one path" | right |
| A raw-row stage over either, read one level further | `UnknownReferenceError`; 4 (want 1) | — |
| `m.dept_n`, defined on `emp` as `count(dept.deptno)` | 4 (want 3) | — |
| `d.emp.emp_count` (a relationship walked backwards) | "hop 'emp' does not resolve from dataset 'd'" | the same |

Two defects:

- **No restriction.** Nothing ties a home past an alias to `J` unless a filter or dimension happens to associate it.
- **Two readings of the way back.** A hand-written aggregate keeps the population as its frame and reads another
  alias back along its own path (`_back_then_forward`, `slayer/engine/population/home_reading.py`). A saved metric is
  framed at its own dataset (`_resolve_saved_metric` → `compose_frame`, `slayer/engine/binding.py`) and searches for a
  route to `J` (`_read_own` → `anchor_route`). It finds several inherited ones, and refuses or takes the wrong one
  (`dept ← e`).

Principles that bind the work: semantics Axioms 2.9, 8, 14 and 16, Principle 1, Laws 3, 4 and 5; engine principles 3
(pure binding), 5 (stages compose through schemas) and 9 (type errors in the checker); system principles 4 (SQL as
AST), 16 (minted names) and 17 (errors name fields as written). No capability is added: both specs are already mapped
in `architecture/index.yaml` (`queries`).

## Goals / Non-Goals

**Goals**

- One rule and one code path for every aggregation through an alias, saved or hand-written.
- The same rule for an alias of a joined population, an alias a raw-row stage carries, and any depth of further stages.
- A relationship walked backwards past an alias.

**Non-Goals**

- An aggregation over several aliases (homed on their joint rows) that reads a field past one of them: DEV-2936.
- A measure past a member of a composite dataset: a composite's path stops at a member
  (`queries/composite-datasets`).
- A measure past a list child: a list child has no metrics and no relationships.
- A runtime notice for a changed figure.

## Decisions

1. **Axiom 16 wording** `(user, approved wording)`. In `architecture/semantics.arc42.md`, Axiom 16, the clause
   "`a`'s rows are those `J` reaches, so an aggregation through `a` associates over `J`'s filtered rows (Axiom 8)."
   becomes:

   > `a`'s rows are those `J` reaches, and a dataset read through `a` holds the rows they reach, so an aggregation through `a` associates over `J`'s filtered rows (Axiom 8), reached back along its own path.

   Options: amend Axiom 16; no edit (the fix would contradict Principle 1's ambiguity rule for a saved metric); the
   route clause in Principle 1 and the restriction in Axiom 16 (the rule split across two places).
2. **Axiom 16 tag** `(user, approved wording)`. Appended after Axiom 16's two existing tags:

   > `[enforced: test:tests/test_measures_past_an_alias.py]`

3. **A reverse hop past an alias is in scope** `(user)`. Options: in scope; a new issue; leave it. Taken because the
   rule must hold across a fanning hop, and no query can reach one today.
4. **An aggregation over several aliases reading past one is out of scope**, tracked as DEV-2936 `(user)`. Options: a
   new issue; in scope; leave it. It is a different mechanism (what joint rows inherit from their members).
5. **One mechanism, not two** `(default)`. An aggregation through alias `a` reads the population back along its own
   written path, and carries an implicit field filter: `a` is matched along that path. Saved metrics and hand-written
   aggregates go through the same reading. Not taken: re-deriving a stage operand's carried rows from the outer alias's
   rows, plus a separate join-presence mask in the cross-dataset producer for stored relationships — two mechanisms
   that must agree by hand.
6. **How the filter is represented** `(codex)`. It is the reverse of the edge the path leaves the alias by, tested at
   the alias's row identity:
   - past a stored relationship, the relationship's own keys back to the alias's rows;
   - past a carried alias, the identity column the raw-row stage already holds for it (`Planner._carry`,
     `carried_fields`), which the outer alias's rows keep;
   - across a reverse hop, the filter applies at the alias, before the fan-out.
   It is written by no one, so it is pushed unwarned, as a restricted stage's presence marker is
   (`present_rows`, `slayer/core/keys.py`). Whether it reuses that marker or a "hop matched" key
   (`_hop_matched`, `slayer/engine/compile/stages.py`) is the implementer's choice; a second, parallel mechanism is not.
   If a shape cannot be expressed this way, the implementer stops and asks (tasks.md, 2.1).
7. **Reverse edges on an alias's rows** `(codex)`. An alias's rows take the relationships that point at its operand as
   well as the operand's own, so a path walks them as from the operand.
8. **Hand-written aggregates past an alias are restricted too** `(default)`. Axiom 16 says "an aggregation through
   `a`", and Law 4 gives a metric and its expression one value.
9. **A metric whose own definition reads another dataset is restricted too** `(codex)`. `m.dept_n` with
   `dept_n = count(dept.deptno)` on `emp` is homed past `m` by its definition; found while checking finding 6.
10. **The restriction is unwarned and holds under every `to_many_handling` mode** `(default)`. It is part of what the
    dataset is, not an association the query asked for. A dimension or filter on another alias keeps its `associated`
    warning and its refusal under `"error"`.
11. **Changed figures carry no notice** `(default)`. The old figures violated Axiom 16; the upgrade page records the
    change, as DEV-2819's did. The tests assert that no read-path notice is raised.
12. **Scenarios added from the Codex review** `(codex)`: a full join and a left join padded by its condition; a keyless
    carried alias; three stages deep; the measure as a filter, an order key and re-aggregated; a row-level policy; a
    statement with a condition in its outer `ON`; a task to re-check existing tests for pins.
13. **Rejected** `rejected (codex)`:
    - Unnest operands: nothing lies past a list child.
    - Composite datasets declaring a joined relation: a path stops at a member, so a measure past one cannot be
      spelled.
    - Comparing generated SQL between a statement and its query objects: a statement converts to the query objects and
      runs through the same engine (system principle 13), so there is no second path to compare; the results are
      compared.

## Risks / Trade-offs

- **The filter cannot be expressed for some shape** → task 2.1 probes every shape before any production code, and
  stops for a decision.
- **Each aggregation past an alias gains a semi-join** → accepted; DEV-2925 tracks the cost of aggregates over an alias.
- **A stored query's figure changes** → it was wrong; the upgrade page says which queries and why.
- **A saved metric's route changes where it resolved before** (`dept ← e`) → that route contradicted the metric's own
  written path; no notice (decision 11).

## Migration Plan

Nothing in a store is rewritten. `docs/upgrading/joined-populations.md` gains a section naming the queries whose
figures change.
