## Context

`_synthesize_reaggregation_producer` (`slayer/engine/compile/stages.py`) compiles an aggregation over attached
values as a carrier (one row per operand cell, one column per attached constituent) under an outer aggregate. It has
four input positions: source, ranking key, parameters, outer keys. Three are split with `operand_constituents`; a
parameter counts as a constituent only when it *is* an `AggregateKey` or a transform — in the carrier loop, in
`_param_is_determined`, in `field_params` and in `_association_arm`. An aggregate inside a combined parameter is
therefore never carried; the outer producer receives it unsubstituted and re-enters the synthesizer without end.

Probed on main after merging `origin/main` (SQLite, the city seed of `tests/test_transform_operand_grain.py`):

- Hang or `RecursionError`: `weight=REG * X`, `RK + 0`, `RK * X`, `sum(amount) + 0`, `sum(amount) * X`,
  `REG * length(city)`, `corr(X, REG * X)`, `weight=sum(X, partition_by=region) * 2`; over `[region]`; with
  `window='2m'`; with `cumsum(...) + 0` over a month bucket; cross-dataset on the 2212 seed
  (`weighted_avg(X_AT_RS, weight=X_BY_REGION * X_AT_RS)`, `weight=X_BARE + 0`).
- Works only when every aggregate of the parameter is already a source constituent (`weight=X * length(city)`).
- Row-level sources work: `weighted_avg(amount, weight=REG * X)` = 32.248.
- For `weight=sum(amount)` the ungrained-parameter normalisation (`ck.partition_keys is None` → the outer grain) does
  not execute: binding has already defaulted the grain to the query grain.

(`X` = `sum(amount, partition_by=[region, city])`, `REG` = `sum(amount, partition_by=region)`,
`RK` = `rank(REG, direction='desc')`.)

Principles that apply: semantics Axioms 2.3 (a constituent is opaque and stands for its grain), 2.5, 2.7 (spelling
invariance), 5 (determination closed under combination), 9 (closure), 10, 11.4 / 11.6 (a transform parameter is a
dataset at its result grain over its own domain); engine P4 (one interned producer per constituent), P9 (type errors
raise in the checker); system §3 (AST-built SQL, keyword arguments, imports at the top).

## Goals / Non-Goals

**Goals:**

- Every combined parameter, ranking key and outer key of an aggregation over attached values compiles and returns
  the value its constituents define, on both the carrier and the reduced-home routes.
- One reading of an input position, so the positions cannot disagree.

**Non-Goals:**

- Row-level sources (already correct; regression pins only).
- `FILTER` conditions (row-level by type).
- Any change to the parameter-determination error's wording.

## Decisions

1. **Structural fix, not a patch of the parameter loop.** Options: add an `operand_constituents` call to the
   parameter loop; or one reading of every input position with the carrier's constituents derived from a single walk
   of the root's inputs. Taken: the second — an uncarried attached value in the outer aggregate becomes impossible by
   construction. `(user)`
2. **The one reading covers parameters, the ranking key and outer keys.** Options: parameters only; all three.
   Taken: all three. The ranking-key and outer-key positions collect row fields with `outside_aggregates`, which
   descends into a transform (a suspected, unreproduced leak of the same class). `(user)`
3. **arc42 edit.** In `architecture/semantics.arc42.md`, Axiom 2's tag list, after the line
   `[enforced: test:tests/test_dev2436_ranked_aggregation.py]`, add:
   `[enforced: test:tests/test_reagg_combined_inputs.py]` `(user, approved wording)`
4. **No axiom wording changes.** Axioms 2.3, 2.7, 5 and 9 already state the rule. `(default)`
5. **The spec delta is one rule sentence plus scenarios on existing requirements**, not a new requirement and not
   `skip_specs`: the behaviour was already required and lacked acceptance criteria. `(default)`
6. **An ungrained aggregate inside a combination types exactly as it does alone** (Axiom 2.7). `(default)`
7. **The refusal's message is unchanged**: it names the parameter and the grain, as for a single parameter.
   `(default)`
8. **The hang is the issue's crash**, one cause; no separate guard. `(default)`
9. **New test file `tests/test_reagg_combined_inputs.py`** rather than extending `test_dev1892_parameter_typing.py`:
   it covers three input positions. `(default)`
10. **Backends: SQLite and DuckDB**, per the issue's acceptance. `(default)`
11. **The input split happens before the `_reduced_home` dispatch, and both routes consume it**
    (`_synthesize_cross_dataset_producer`, `_association_arm` included); a test demonstrably takes the reduced-home
    route. `(codex)`
12. **Constituents dedupe by their typed key after grain defaulting.** Tests: one ungrained aggregate in the source
    and in a combined parameter; the same one twice in one parameter. The normalisation arm for an ungrained
    parameter is removed if no route reaches it, else applied per constituent. Codex asked for a role-aware alias map
    up front; decided from evidence instead, since the arm it guards did not execute in the probe. `(codex)`
13. **A scenario proves opacity**: a transform's interior names a row field the operand grain does not determine
    while its result grain is legal; the query succeeds and the field is no carrier column. `(codex)`
14. **Nesting is covered in both directions**: a re-aggregation inside a combined parameter, and a re-aggregation
    with a combined parameter inside another re-aggregation, one with a repeated constituent. `(codex)`
15. **The mixed aggregate × field scenario uses a field of varying value** (the file seeds cities whose names differ
    in length): with the city seed every name has length 1 and a dropped field would go unseen. `(codex)`
16. **The reduced home is chosen from every input's constituents.** Probed on this branch: root-less by
    `customers.region` and `tickets.priority`, `weighted_avg(sum(orders.amount), weight=sum(returns.amount))` reads
    WEST 300 (home `orders`, the `returns` weight not read per region); by `customers.region` alone it reads NULL.
    Options: fix here; a new issue. Taken: here — it is the same one walk of the root's inputs. `(user)`

## Risks / Trade-offs

- The ranking-key and outer-key leak is unreproduced → the opacity scenario (decision 13) decides it; if those shapes
  are refused for an unrelated reason, stop and ask (never narrow the scenario).
- Removing the normalisation arm on a route that does reach it would change an ungrained parameter's grain under an
  explicit outer `partition_by=` → remove it only on evidence that no route reaches it; the existing
  *Ungrained parameter on a re-aggregation* scenario and its tests stay green either way.
- A constituent shared by the source and a parameter now always dedupes → pinned by the shared-constituent scenario.
