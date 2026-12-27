## 1. Tests first (pr-tests)

- [x] 1.1 Ask approval to align each existing test that pins the retired figure, naming file and change: `tests/test_dev2501_joined_relations.py::test_a_plain_aggregate_counts_the_joined_rows` (rows become `(19275, 19275)` and `(29025, 29025)`); any golden SQL, doc-example or help-example test over a joined population that the new plans change (find them with `la-affected-tests` and by grepping `tests/` for `self_join(`, `joined(` and `JOIN scott_model`). `tests/test_slayer_sql_measures.py` "an ordinary aggregate counts the joined rows" keeps its rows and gains the warning. Verify: the list is approved before any of those files is edited.
- [x] 1.2 Write the failing tests for `queries/joined-relations` (all three ADDED requirements), on DuckDB and SQLite through the `make_exec_engine`-style scott fixtures, exact rows. Verify: each fails for the stated reason before implementation.
- [x] 1.3 Write the failing tests for `lang/measures` (the MODIFIED refusal list and the three ADDED requirements), under both conformances where the scenario says so; the `notes` relation is a fixture table with no metrics. Verify: as 1.2.
- [x] 1.4 Write the failing tests for `lang/printer` (the joined-population scenario and the round trip) and `queries/attribution-modes` (the error-mode refusal). Verify: as 1.2.
- [x] 1.5 Tests for the surfaces: the MCP `query` tool as markdown and as JSON, and REST, carry the `repeated_rows` warning. Verify: as 1.2.
- [x] 1.6 A test per silent aggregation (`min`, `max`, `count_distinct`, `count_distinct_approx`, `sum_distinct`, `avg_distinct`, `first`, `last`, `collect`) and for `array_agg` and a custom aggregation, over a repeating join. Verify: as 1.2.
- [x] 1.7 Tests that native query text and a stored metric definition still refuse `AGG(<aggregate>)`, and that `AGG` of a field, of an expression holding no aggregate, of another `AGG` and of `METRIC(…)` is refused under both conformances. Verify: pass before and after implementation.

## 2. Reading an alias's field

- [x] 2.1 Make every read of `alias.field` over a joined population the alias's field over its to-one hop (`slayer/engine/binding.py`, `slayer/engine/joined.py`): `J` holds no resolvable fields; the flat columns stay as the relation's emitted SQL; a join's `on` keeps binding against its operands. Verify: `queries/joined-relations` › "A plain sum beside a metric", "Grouped by another alias's field" and "A field of an alias is determined by that alias" pass; raw-row and `USING` / `NATURAL` tests of `tests/test_dev2501_joined_relations.py` still pass.
- [x] 2.2 Confirm no alias read depends on the hidden columns `Planner._carry` adds for saved metrics (`slayer/engine/plan.py`, `carried_fields` in `slayer/engine/joined.py`). Verify: `lang/measures` › "A relation with no measure columns" passes.

## 3. Joint rows

- [x] 3.1 PROBE FIRST: an aggregation reading two aliases under a third that repeats their pairs (`queries/joined-relations` › "Joint rows"). If generalising one alias's distinct rows to an alias set is not sound, STOP and ask; do not narrow the scenario. Verify: the probe's outcome is recorded on the tracker issue.
- [x] 3.2 Home an aggregation reading several aliases on their joint rows, a combination null-padded on some of them kept. Verify: "Joint rows", "A null-padded combination" and "A value merged from two aliases" pass.

## 4. SLayer SQL

- [x] 4.1 Accept `AGG(<aggregate expression>)` under `slayer` in every clause `AGG` of a measure stands in, lowering it to the aggregate; keep every other `AGG` refusal, and the refusal under `ossie` (`slayer/lang/bind.py`; list every validation site reached, `slayer/core/ossie_validity.py` included). Verify: `lang/measures` › "AGG over an aggregate expression counts the rows it reads once" and the MODIFIED refusal scenarios pass; task 1.7's tests pass.
- [x] 4.2 Pass the projected-name map in `_Joining.staged` (`slayer/lang/lower.py`), first projection winning as in `raw_stage`. Verify: `lang/measures` › "A measure a subquery defines counts its defining rows through a join" passes under both conformances.
- [x] 4.3 PROBE FIRST: the raw-row-stage lowering of a naked aggregate through `FILTER`, `PER`, a window over it, grouping sets, `UNNEST`, a path beyond an alias, a correlated subquery, and an `AGG(<aggregate>)` or measure beside it. Bring back any shape that cannot be carried; if one needs DEV-2834's fix, STOP and ask. Verify: the probe's outcome is recorded on the tracker issue.
- [x] 4.4 Lower a naked duplicate-sensitive aggregate over a join that is not trusted to-one from the rows it reads to a raw-row stage (`FROM` and row-level `WHERE`) and the rest of the statement over it, measures and `AGG(<aggregate>)` carried; every other naked aggregate in one stage. Verify: `lang/measures` › "Every clause keeps SQL's rows" and the existing "An ordinary aggregate counts the joined rows" pass.
- [x] 4.5 Print each outermost aggregation call over a joined population inside `AGG(...)` (`slayer/lang/printer.py`). Verify: `lang/printer` › "An aggregation over a joined population" and the round-trip law (`tests/` printer round-trip suite) pass.

## 5. The repeated-rows warning and its refusal

- [x] 5.1 One predicate: "this joined relation may repeat these aliases' rows", by declared keys, a written `on` that equates every field of a declared primary or unique key included. Verify: `queries/joined-relations` › "A join that repeats nothing the aggregation reads" passes.
- [x] 5.2 Record on a raw-row stage's columns the alias whose rows a join may have repeated, kept and reset as `design.md` decision 28 gives, computed at plan time and never stored (`slayer/core/scope.py`, `slayer/engine/plan.py`). Verify: "Through a further stage, a limit and a union", "A stage that forgets" and "A stored query-backed dataset" pass.
- [x] 5.3 Add the `repeated_rows` warning (`slayer/core/warnings.py`, its vocabulary entry) and emit one per duplicate-sensitive aggregation, with the aggregation as written, its place, the alias, the join and the fix in the query's language (statement under `slayer`, under `ossie`, query object). Verify: `lang/measures` › "An ordinary aggregate over rows a join may have repeated is warned" and task 1.5's and 1.6's tests pass.
- [x] 5.4 Under `to_many_handling: "error"` raise the typed refusal with the same content (`slayer/core/errors.py`; raised in the checker, engine principle 9). Verify: `queries/attribution-modes` › "Error mode refuses an aggregation over rows a join may have repeated" passes; the raise-ledger goldens are updated.

## 6. Normative text and docs

- [x] 6.1 Apply the Axiom 16 wording of `design.md` decision 10 verbatim to `architecture/semantics.arc42.md`, the second tag naming the test file of task 1.2. Verify: `poetry run la-arch-check` passes.
- [x] 6.2 Edit the `## Purpose` of `openspec/specs/queries/joined-relations/spec.md`: "whose plain aggregates count those rows" becomes "whose aggregations count the rows of the aliases they read once". Verify: `openspec validate --specs --strict` passes.
- [ ] 6.3 Docs: `docs/interfaces/slayer-sql.md` (the aggregate row of the join table, `AGG(<aggregate>)`, the warning), `docs/concepts/queries.md` (joined populations, the `warnings` row), `docs/reference/mcp.md` and `docs/reference/rest-api.md` (the `repeated_rows` kind), help topics `slayer/help/content/07_queries.md` and `08_sql.md`, and an upgrade-guide entry under `docs/upgrading/` with the two-stage form. Verify: the documented-example tests pass and every page stays in `zensical.toml`'s nav.
- [x] 6.4 Check the MCP surface budget after the new warning text and field descriptions. Verify: `tests/test_mcp_surface_budget.py` passes.

## 7. Gates

- [ ] 7.1 Run the local test scope (`la-affected-tests --base main`, plus goldens and conformance cases this change reaches), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, and `openspec validate dev-2819-joins-written-out-in-sql-or-a-joined --strict`. Verify: all pass.
- [x] 7.2 Ossie gate: the vendored Layer 2 join cases (`b01`–`b20`, `join_without_measures`) return their expected results under both conformances. Verify: the gate suite passes on DuckDB and SQLite.
