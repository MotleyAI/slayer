## 1. Tests (written first, failing)

- [x] 1.1 Check the delta spec's expected values against the fixtures before asserting them. Run on DuckDB during
  planning: the stage statement `(2024-01-01, 315.50)`, `(2024-04-01, 210.00)`; the `customers` join by region
  `210.00 / 247.50 / 68.00` (inner join; the `NULL, 33.00` row of the left join is arithmetic); the partial case
  `115.50 / 132.00 / 68.00 / 210.00`; the two `LAST`s and the nested average. Not run: SQLite; the `right` and `full`
  joins; the scott sums `24025.00` (taken from the existing "A plain sum beside a metric" scenario); the further
  conjunct's `558.50` (sum of all eight orders); `AGG(SUM(o.amount) PER (c.region))` by `o.status` (spelling and
  rows); the one-row stage and the unnest (pick the fixture from `tests/_slayer_sql_unnest_fixtures.py`); how a
  statement passes `to_many_handling: "error"`. If a value or a spelling is wrong, STOP and ask for the exact spec
  edit; do not change a scenario. Verified when each value is reproduced by a query or by arithmetic on the fixture.
- [x] 1.2 New `tests/test_joined_relations_pinned_aliases.py`: one test per new scenario of `queries/joined-relations`
  › A field of an alias is determined by that alias, on SQLite and DuckDB, over `tests/_slayer_sql_shop.py` and the
  scott fixtures, asserting rows, the absence or presence of the `associated` warning by its kind (never its
  wording), and the outcome under `"error"`. Verified by the no-warning tests failing today on the warning and the
  "pins nothing" tests passing today.
- [x] 1.3 Same file, the yardstick of design decision 12: each ranked, nested and partitioned statement is compared
  with the same aggregation over `orders` reading `customers.region` through the declared relationship, rows and
  warnings. Verified by the `LAST` cases failing today on the warning only.
- [x] 1.4 Same file: one relation judged through attribution and through grain determination gives the same answer
  for a pinned and for an unpinned alias (design decision 10). Verified by the pinned case failing today.
- [x] 1.5 Find existing tests that pin the old behaviour for an alias that is pinned (start with
  `tests/test_joined_relations_count_once.py`, `tests/test_dev2501_joined_relations.py`,
  `tests/test_slayer_sql_repeated_rows.py`, and any test asserting an `associated` warning over a joined relation).
  For each, STOP and ask for approval to align it, naming the file and the change. The "another alias's field" test
  (`m.sum_sal` by `e.job`) must stay as it is.

## 2. Engine

- [x] 2.1 `RowRepetition` (`slayer/core/models.py`): the closure of an alias set is public; `repeated()` and
  `slayer/engine/repeated_rows.py` read it unchanged in behaviour. Verified by `tests/test_slayer_sql_repeated_rows.py`
  passing untouched.
- [x] 2.2 One function in `slayer/engine/cardinality/` answers "is the step from these aliases' rows (an alias's
  rows or joint rows) into their joined relation and out to alias `b` to-one?" from the relation's repetition.
  Audit every hop-chain judgement and caller (`safe_reachable`, `attributable_from_root`,
  `grain_member_attributable`, `_hop_pins`, `_path_grain_determined`, `broadcast_reason`, the ranking-key and
  input-safety checks in `slayer/engine/bind_inputs.py`, `home_reach`) and make each chain judgement call it.
  Verified by 1.4 and by no second copy of the rule (`grep`).
- [x] 2.3 Producer synthesis (`_synthesize_cross_dataset_producer` in `slayer/engine/compile/stages.py`): a
  dimension determined only through a pin is its own classification: association evaluation, no `associated`
  warning, not refused under `"error"`, never the direct-join path (design decision 11). Verified by 1.2, the
  "another alias repeats the home's rows" figures in particular.
- [x] 2.4 Keep comments and docstrings terse, with no issue numbers; bring each touched file into compliance with
  the repo conventions.

## 3. Harnesses and gates

- [x] 3.1 `architecture/semantics.arc42.md` Axiom 16: add the sentence and the tag of design decision 9, verbatim.
  Verified by `poetry run la-arch-check`.
- [x] 3.2 `poetry run la-arch-check`, LikeC4 validation, `poetry run basedpyright` (no new errors against the
  baseline), `poetry run ruff check slayer/ tests/`. No new import arrow is expected; if one is needed, STOP and
  present the model edit.
- [ ] 3.3 Local test scope per the flow (`la-affected-tests --base main` plus the joined-relation and association
  test files); the full suite is CI's.
