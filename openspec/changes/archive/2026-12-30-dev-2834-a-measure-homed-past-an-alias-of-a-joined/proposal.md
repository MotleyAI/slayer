## Why

Over a joined population, a measure of an alias counts only the alias's rows the join reaches. A measure homed on a
dataset reached *through* an alias does not (DEV-2834): `m.emp_to_dept.dept_count` over `emp e JOIN emp m ON e.mgr =
m.empno` returns 4 where 3 is right, and a saved metric of a subquery that itself joins returns 29,025 where 19,275 is
right. A restriction is missing; no row is repeated (Ossie guarantee G1). Grouping or filtering such a saved metric by
another alias's field is refused as ambiguous, or is routed through the wrong alias and returns a wrong figure with no
warning.

Two code paths decide how a home past an alias relates to the joined relation, and they disagree: a hand-written
aggregate reads back along its own path, a saved metric searches for a route afresh. Neither restricts the home.

## What Changes

- **One rule for every aggregation through an alias.** A dataset read through an alias holds the rows the alias's rows
  reach. An aggregation homed there counts those rows once each, and reaches the joined relation back along its own
  written path: a filter or a dimension on another alias restricts or groups it through the joined rows on that path.
  A saved metric and the same aggregation written by hand return the same figure. **BREAKING**: a query whose
  aggregation is homed past an alias returns the restricted figure where it returned the whole dataset's.
- **The same rule through stages.** It holds for an alias of a joined population, for the aliases a raw-row stage
  carries when that stage is an operand of a join, and through any number of further raw-row stages
  (`<stage>.a.<path>.m`).
- **A grouped or filtered saved metric past an alias returns a result**, where it was refused as reached "by more than
  one path" or silently grouped by the wrong alias's rows.
- **A reverse hop past an alias resolves.** `d.emp.emp_count` over `dept d JOIN emp e …` follows `emp`'s relationship
  backwards from `d`, as `dept.emp.emp_count` does from the stored dataset.
- Semantics Axiom 16 is reworded and gains a test tag (design.md, decisions 1 and 2).

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/joined-relations`: adds the rule for a measure past an alias; a path beyond an alias follows the operand's
  relationships in both directions.
- `queries/multi-stage`: a raw-row stage carries a metric reached past an alias it carries.

## Impact

- `slayer/engine/joined.py` (an alias's rows and their relationships, carried aliases), `slayer/engine/binding.py`
  (how a saved metric past an alias is read), `slayer/engine/population/home_reading.py` (the route back),
  `slayer/engine/compile/stages.py` (the home's restriction), `slayer/engine/plan.py` (what a raw-row stage carries).
- `architecture/semantics.arc42.md` (Axiom 16).
- Docs: `docs/upgrading/joined-populations.md`, `docs/concepts/cross-dataset-queries.md`.
- Out of scope: an aggregation over several aliases that reads a field past one of them (DEV-2936).
