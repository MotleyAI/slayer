## 1. Tests (pr-tests stage) — SQLite + DuckDB, executed values

Fixtures: `tests/_dev1739_fixtures.py` (orders → customers → regions; oracle in its docstring) and `tests/_dev1847_fixtures.py` (customers ← corders). "FoA filter" = a field-over-attached conjunct; "workaround" = the computed dimension `CASE WHEN <predicate> THEN 1 ELSE 0 END` filtered by `== 1`.

- [x] 1.1 S1 issue filter: dims [region], `count(*)`, `sum(amount)`, filter `amount > avg(amount, partition_by=region)` → only North, n=2 s=70; equals the workaround. Fails today with PositionTypingError.
- [x] 1.2 S2 every measure reads the mask: + `sum(amount, partition_by=[])` → 70; the workaround with the same grand total also 70 (210 today).
- [x] 1.3 S3 ungrained `amount > avg(amount)` ≡ `partition_by=region` under dims [region].
- [x] 1.4 S4 to-one cross-model row operand `orders.customers.spend > avg(orders.amount, partition_by=orders.region)` equals the workaround for host, grand-total, cross-model and windowed measures.
- [x] 1.5 S5 fanning row operand restricts by association (population customers, comparison homed on orders, attached constituent inside the semi-join): each customer once; hand oracle.
- [x] 1.6 S6 grained transform: the issue shape `orders.amount > rank(sum(orders.amount, partition_by=orders.region), direction='desc')` and `rank(sum(orders.amount, partition_by=orders.region), direction='desc') = 1` under dims [city]; each equals the workaround for host, grand-total, cross-model and windowed measures.
- [x] 1.7 S7 finer-grained aggregate alone: dims [region], `sum(amount, partition_by=city) > 35` → North 40, South 50, NULL 60 (PartitionKeyError today).
- [x] 1.8 S8 boolean and NULL: `sum(amount, partition_by=region) > 50 or status == 'ok'` (dims [region, city]); `NOT(amount > avg(...))`; `amount > avg(...) OR <nullable field> = 'x'`; `NOT(<nullable field> = 'x' OR amount > avg(...))`; `avg(..., partition_by=...) IS NULL` — explicit NULL-row oracles; one association variant. Add a nullable column to a fixture only if none fits.
- [x] 1.9 S9 measure precedence: `sum(amount, partition_by=city) > 45` under [region, city] and `sum(amount) > 55` under [region] leave the grand total 210.
- [x] 1.10 S10 two FoA conjuncts: same result in either order; each constituent over the stratum-0 rows.
- [x] 1.11 S11 stratum-0 feeds constituents: with `status = 'ok'`, South's average is over its ok row only.
- [x] 1.12 S12 same key, filter + measure: filter `avg(amount, partition_by=region)` (North 25) and the same expression as a measure (North 35), beside a second field mask; plan-shape assertion: two producers.
- [x] 1.13 S13 same key, dimension + filter: one constituent in a computed dimension and an FoA filter shares one stratum-0 producer (plan-shape assertion); band values over stratum-0 rows.
- [x] 1.14 S14 a trailing-window (90d) measure and a cross-model measure read the FoA-masked rows.
- [x] 1.15 S15 the issue comment's exact shape on the dev1847 fixture (filter-only `sum(sum(corders.amount, partition_by=[corders.id, customers.id])) > 20` beside sibling `customers.corders.amount:sum` / `sum(customers.corders.amount)`), asserting the sibling's value and the filtered rows; plus a variant adding an FoA filter.
- [x] 1.16 S16 time_shift: an axis-free constituent keeps its in-frame value, a bucket-grained one is read in the moved frame; an inferred-spine query with a windowed and a time_shift measure under an FoA filter.
- [x] 1.17 S17 multi-stage: an FoA filter in a downstream stage over upstream columns with population omitted; a spine-backed stage; upstream and downstream masks each at their own homes.
- [x] 1.18 S18 refusals kept: raw rows (DistinctDimensionValuesError) for an FoA filter; order key `sum(amount, partition_by=city)` under dims [region]; a row-level read across × (Axiom 3.1) → PositionTypingError naming why each typing failed.
- [x] 1.19 S20 producer ordering: one FoA constituent feeding local, cross-model, re-aggregation, windowed and time_shift producers in one query executes with oracle values.
- [x] 1.20 S21 checker unit tests: a row-level windowed column in a filter is aggregate-free (stratum 0); an aggregate-backed transform and a windowed inner are constituents; the typing error carries both verdicts' reasons.
- [x] 1.21 Ask approval (exact file + change) to align the tests the plan contradicts: `tests/test_dev1865_typing_errors.py` TestMixedGrainOr; `tests/test_dev1824_golden_sql.py:188-192` + `tests/golden/dev1824_sql_baseline.json:44-60`; `tests/test_dev1850_keyless_grain.py` `filter_only-cross_model`; filter half of `tests/test_dev1976_dimension_values.py:503-513`; `tests/test_dev1894_query_type_errors.py` `position-typing`; `tests/_dev1871_raise_ledger.py:240,:450`; name/docstring of `tests/test_dev1865_stratification.py` TestAttachedValueDoesNotFeedProducers. List every golden whose SQL changes on purpose (S19) for individual approval.
- [x] 1.22 Verify: the new tests fail on the branch head for the right reason (refusal / wrong grand total), the pinned-only ones pass.

## 2. Checker typing

- [x] 2.1 Non-raising partition-key predicate (coordinate with DEV-2426: one predicate, the raising checks wrap it) and the measure verdict; `check_combined_partition_keys` reuses it. Verify: S7, S9, 1.20.
- [x] 2.2 Field-over-attached verdict: constituent extraction outside whole-dimension subtrees (`filter_constituents`) with `constituent_grain` / row-window classification; grains (explicit, query grain, transform result grain); home refused when a row-level read crosses a product hop. Verify: 1.20.
- [x] 2.3 `type_position_conjunct` applies the typing order; remove `row_agg_set` borrowing; order targets unchanged; one PositionTypingError carrying both verdicts. Verify: S1–S3, S8, S18 typing.
- [x] 2.4 `ConjunctTyping` carries constituents (key, grain); built only from a successful verdict; association is the population disposition's, over the substituted conjunct. Verify: plan-shape tests.

## 3. Compile

- [x] 3.1 Discovery routes the constituents of each conjunct ConjunctTyping marks at row phase (local / target-rooted / re-aggregation / transform root), extracted from its current key; ungrained ones are grained at the query grain during typing, so none reach compile. Verify: S1, S3, S6, S13.
- [x] 3.2 Mint field-position constituents over stratum-0 masks only. Verify: S10, S11, S13.
- [x] 3.3 Substitute attached values into FIELD predicates; every measure-position producer (host, local regroup, wrap attach, cross-model, re-aggregation, shifted frame) inherits every FIELD mask in substituted form; assertion against unresolved aggregates in inherited masks. Verify: S2, S12, S14, S15.
- [x] 3.4 Synthesis units record mask dependencies; topological order; cycle → hard internal error. Verify: S20.
- [x] 3.5 Stratum-1 conjuncts through the population disposition; semi-join with attached constituents at full grain, whole conjunct existential. Verify: S5, S8 association variant, inferred-population scenario in `queries/semantics`.
- [x] 3.6 time_shift and spine: substitute before moving the frame; Axiom 11.3 rule; predicate reaches every measure home under a spine unit. Verify: S16, S17.
- [x] 3.7 Goldens byte-identical except the approved divergences. Verify: golden suites.

## 4. Docs and architecture

- [x] 4.1 `docs/concepts/filters.md`: filter typing paragraph — typing order, position rule, worked example. Verify: docs build nav unchanged.
- [x] 4.2 arc42 tags: flip Axiom 14's `[target: DEV-1997]` tags to `[enforced: test:<new test files>]` (exact edit shown for approval). Verify: `poetry run la-arch-check`.

## 5. Gates

- [x] 5.1 Local test scope per la (`la-affected-tests --base main` + goldens + CI failures) green; `poetry run ruff check slayer/ tests/`; `poetry run basedpyright` (no new errors vs baseline); `poetry run la-arch-check`; `openspec validate dev-1997-a-filter-comparing-a-row-level-field-to-an-attached --strict`.
