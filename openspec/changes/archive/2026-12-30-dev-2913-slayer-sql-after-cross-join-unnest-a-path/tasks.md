## 0. Before anything

- [x] 0.1 Merge `origin/main`. Check that DEV-2914's change is on it: `SELECT customers.name, COUNT(*) AS n FROM
  orders CROSS JOIN UNNEST(orders.customers.tags) AS e GROUP BY 1` no longer fails with `no column 'customers.name'`.
  If it still does, DEV-2914 is not merged: STOP and ask whether to wait, since the scenario "The path written from
  the relation it starts at" (`lang/relations`) cannot pass without it and this change must not write that rule.
  Verified by running the statement on the fixture of `tests/_list_fix_fixtures.py`.

## 1. Tests (written first, failing)

- [x] 1.1 Fixtures: the datasets of `tests/_list_fix_fixtures.py` with order `(3, customer 1, 5.0)` added, under two
  declarations (the relationship on `orders` only; on `customers` only), plus the variants the scenarios name (a
  named relationship `placed`; `customers` with no `primary_key`; customer 3 with tags `[b, b]` and an order
  `(4, NULL, 7.0)`). Extend the shared fixture module; do not copy it. Verified by the two control queries
  `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1` returning `(gold, 15.0)`,
  `(silver, 20.0)` under each declaration.
- [x] 1.2 Native tests, one per scenario of `queries/joined-relations` › References into a joined relation, each
  run under both declarations where the scenario says so. Every figure of the scenarios except "An operand with no
  primary key" and "Repeated elements and a NULL key" was reproduced with the prototype of design decision 7; those
  two were computed by hand. If one is wrong, STOP and ask for the exact spec edit. Verified by each new test failing
  today: `UnresolvableDimensionRelationshipError` for the paths, a raw `TypeError` for the alias named as its dataset,
  rows of NULL (no error) for the metric several aliases reach.
- [x] 1.3 Strict xfail naming DEV-2834: customer 3 (no tags) holds an order of `100.0`; the ungrouped
  `sum(c.orders.amount)` over `customers c` cross-joined to unnest `c.tags` returns `35.0`. It returns `135.0` today
  under the declaration on `customers`. Verified by the test failing as expected, and `strict=True` set.
- [x] 1.4 SLayer SQL tests, one per scenario of `lang/relations` › A statement follows a relationship from either
  end. Verified by each failing today (`UnresolvableDimensionRelationshipError`, `no column`, or "reads a list field
  or a relationship of a relation to its left"), except the `DESCRIBE` scenario, which passes before and after.
- [x] 1.5 SLayer SQL tests for `lang/entry-point` › A naked aggregate over a to-many path in a joined FROM names AGG
  and UNNEST: run, dry-run and described. Add the aggregate in `HAVING` and in `ORDER BY` (the requirement names
  those places; they were not probed). Verified by the fix assertions failing today (the fix reads "Read the finer
  dataset in FROM…" and the summary names `__slayer_joined_0`) and by the last scenario passing before and after.
- [x] 1.6 Route regressions (design decision 13), each asserting exact figures, or the exact candidates of a
  refusal, that hold today under the declaration that works today and must hold under both after:
  `customers c JOIN customers d ON c.id = d.id` with `sum(d.orders.amount)` by `c.tier` (`(gold, 15.0)`,
  `(silver, 20.0)`, reproduced); `customers c JOIN orders o ON o.customer_id = c.id` with `sum(o.amount)` and
  `sum(c.orders.amount)` by `c.tier` (not run: compute before asserting); two relationships between `customers` and
  `orders` on the same keys, where `c.orders.amount` is refused as an ambiguous hop exactly as
  `customers.orders.amount` is on the plain population; a joined population over a dataset with a time axis, whose
  results and warnings do not change and which gains no path through `time_spine`; a sibling stage as an operand with
  a path past its alias; a query extension that adds a relationship to an operand's dataset. Verified by each passing
  today in the declaration that works today.
- [x] 1.7 Conditions (design decision 11): a relationship with a `condition`, and one reading `as_of()`, each
  followed past an alias. First record what each does today past an alias (result or typed refusal); the test pins
  that outcome. Verified by passing before and after.
- [x] 1.8 `tests/test_law_errors_speak_query_language.py` and `tests/test_law_refusals_name_fields_as_written.py`:
  add the two refusals this change produces (several aliases reach a dataset; the naked aggregate) to whatever
  enumerates covered refusals there, if they enumerate. Verified by the law tests failing on the minted names today.
- [x] 1.9 Regression targets that must stay green unedited: `tests/test_inherited_edge_names.py`,
  `tests/test_dev2219_stage_inheritance.py`, `tests/test_unrelated_datasets.py`,
  `tests/test_joined_refusal_wording.py`, `tests/test_dev2212_raw_rows.py`, `tests/test_slayer_sql_discovery.py`,
  `tests/test_dev2501_joined_relations.py`, `tests/test_joined_relations_count_once.py`,
  `tests/test_dev2501_carried_measures.py`, `tests/test_composite_datasets.py`. If one pins a shape this plan changes
  (an `unrelated_dataset` warning over a joined population whose dataset is now reached; the wording of "reached by
  more than one path"), STOP and ask approval to align that test, naming the file and the assertion.

## 2. Engine

- [x] 2.1 Diagnose the raw `TypeError: no type derives for FieldKey(path=('customers', 'customers', 'e'), …)` for
  population `customers` (no alias) joined to unnest `customers.tags` as `e`, metric `sum(customers.orders.amount)`
  by `e.e`, before writing a fix. If the cause forces a design choice, STOP and ask. Verified by a written root cause
  in the PR description and the "An alias named as its dataset" test passing.
- [x] 2.2 `_alias_dataset` (`slayer/engine/joined.py`) takes its edges from the shared inheritance rule
  (`slayer/engine/stage_edges.py`), both for a joined population's aliases and for `carried_aliases`: every edge
  incident to the operand, from either end, grain the alias's row identity (decision 10), no edge the current copy
  carries lost (decision 11). The universe is the planner's bundle at `Planner._joined` (`slayer/engine/plan.py`),
  which holds the operand's connected component. Verified by the tests of 1.2 except the two refusal cases, and by
  1.6 and 1.7 staying green; no second copy of "edges of an operand" left in `joined.py` (`grep`).
- [x] 2.3 An aggregation whose source names a dataset several aliases reach is refused where the dimension is
  (`slayer/engine/population/anchors.py`), a typed error raised per engine Principle 9. Verified by "A dataset
  several aliases reach".
- [x] 2.4 That refusal, for the dimension and the aggregation, spells each candidate from its alias
  (`c.orders.amount`) and names no minted relation; the fanning raw-row refusal over a joined population names no
  minted relation in its summary either. Verified by 1.5, 1.8 and the candidate assertions of 2.3's test.

## 3. SLayer SQL

- [x] 3.1 `CatalogDataset` gains traversal edges beside `relationships` (decision 12), filled by `catalog_dataset`
  (`slayer/engine/slayer_sql.py`) from the engine's edge listing (`neighbors`), each with its pairs and cardinality
  oriented from the dataset and its target's model; `paths` holds their heads. `relationships` and everything
  `DESCRIBE` and discovery read stay as they are. Verified by the `DESCRIBE` scenario and
  `tests/test_slayer_sql_discovery.py` unchanged.
- [x] 3.2 The `UNNEST` path walk (`_PathHead.reached`, `slayer/lang/lower.py`, or wherever DEV-2914's PR left it)
  reads the traversal edges. Verified by the two `UNNEST` scenarios of 1.4.
- [x] 3.3 The refusal of 1.5: the engine's remedy for a fanning raw-row column carries the path; `in_sql`
  (`slayer/lang/remedies.py`) writes the `AGG(…)` and `UNNEST` fix when the refused column is one the lowering added
  for an aggregate's argument, and today's fix otherwise. The native refusal's text is unchanged byte for byte apart
  from the minted relation name of 2.4. Verified by 1.5.

## 4. Docs

- [x] 4.1 `docs/interfaces/slayer-sql.md`: a relationship path is followed from either end; over a join, an aggregate
  of related rows is written `AGG(SUM(<path>))` or over a `CROSS JOIN UNNEST(<path>)` operand. One sentence each.
  Verified by `grep` finding no statement in `docs/` that a path follows only relationships declared on the relation.
- [x] 4.2 `docs/concepts/queries.md`, where it describes a joined-relation population: a path beyond an alias follows the alias's dataset's
  relationships from either end; an unqualified dataset several aliases reach is refused. Verified by reading the
  page against the delta spec.

## 5. Gates

- [x] 5.1 The local test scope (`la-affected-tests --base main` plus the files of 1.9), `poetry run ruff check
  slayer/ tests/`, `poetry run basedpyright` against its baseline, `poetry run la-arch-check`,
  `openspec validate dev-2913-slayer-sql-after-cross-join-unnest-a-path --strict`. Verified by each exiting 0.
