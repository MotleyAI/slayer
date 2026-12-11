## 1. Tests (pr-tests stage)

- [x] 1.1 Scenario tests for `queries/references` › A bare name is a metric (every scenario in the delta), on the in-process DuckDB/SQLite fixtures; verify each fails on the current branch for the right reason (unknown name, wrong value or missing error), and the two pre-existing scenarios still pass
- [x] 1.2 Scenario tests for `queries/references` › Pre-2.0 root-relative spellings convert: the new "A result-key short form converts" scenario (warning count and qualified twins); verify it fails today
- [x] 1.3 Scenario tests for `queries/model-scoped-metrics`: the two new scenarios (sibling alias shadows inside a metric; entry aliased as the model-scoped metric reads it) on Appendix B.1 data; verify the first fails today
- [x] 1.4 Scenario tests for `queries/partitioned-aggregates` › A dataset as a partition key is its row identity (all six scenarios, a TPC-H-shaped fixture with declared PK/FK: part, partsupp composite key, lineitem, a keyless dataset); verify each fails today
- [x] 1.5 Issue repro tests (DEV-2619 › Tests): `qty_per_line` = sum/count; `change_pct(rev)` = `change_pct(lineitem.revenue)`; forward reference; `a → b → a` refused; `revenue`/`revenue` unchanged; time-dimension alias in filter and order = aliased `date_trunc` dimension rows; `partition_by=part` = `partition_by=partsupp.part_key` (with the warning); `partition_by=lineitem.part`; keyless refused
- [x] 1.6 Collision-precedence tests (design Decision 11): bare declared name vs model-scoped metric; dotted field vs derived key; two entries sharing a spelling refused where read; identical entries merge; existing declaration-time collisions unchanged
- [x] 1.7 Keyless contract: an existing keyless association (per-query row identity) is unchanged beside the new refusal
- [x] 1.8 Law test `tests/test_law_one_query_namespace.py`: cross product of declaring entry kind (metric alias, dimension alias, computed-dimension name, time-dimension name, derived result key) × reading position (metric entry incl. inside an aggregation and a transform, dimension entry, time-dimension entry, `main_time_dimension`, filter, order key, `partition_by=`), each name binding to the value of the entry's own expression written in its place (or the same typed error); plus own-name and cycle cases per position, and a model-scoped metric name alone and shadowed by a sibling alias; verify it fails today

## 2. Static membership (one source of declared names)

- [x] 2.1 One static membership function beside `stage_output_names` (`slayer/engine/extensions.py`): per entry, its explicit name, its derived result key when not itself a reference, and its root-relative short forms (incl. `count` for `_count`); `declared_aliases` becomes a view of it or is replaced at every caller; verify `la-arch-check` passes and the DEV-2434 law test (static names = compiled stage schema names) still passes
- [x] 2.2 Legacy converter (`slayer/engine/legacy_references.py`, `slayer/core/query.py` `pre_qualified_reading`) reads that membership: declared names everywhere, short forms convert to `P.<key>` with `deprecated_input`; verify 1.2 passes and the existing `queries/references` pre-2.0 tests pass unchanged

## 3. One namespace in the binder

- [x] 3.1 Parse every entry first; build the read-set graph from parse trees against the static membership (own name excluded); refuse cycles with `MetricCycleError` (entry-name chain) before binding; verify the cycle tests pass
- [x] 3.2 Bind entries in topological order into one namespace object (name → the entry's projected value per design Decision 7); projection order stays declaration order; verify the forward-reference test passes and result keys/column order are unchanged elsewhere
- [x] 3.3 Every position reads the namespace: metric, dimension and time-dimension entries, `main_time_dimension`, filters, order keys, `partition_by=`; delete `declared_alias_to_bound`, `filter_alias_map` and `dim_alias_map` (and the `alias_map` / `dim_alias_map` threading in `binding.py` they need) rather than wrapping them; verify 1.1, 1.5, 1.8 pass
- [x] 3.4 Precedence (design Decision 11) and ambiguity (`NameCollisionError` where read, identical entries merge); verify 1.6 passes

- [x] 3.5 Order keys read the result column first (design Decision 5): an order key spelling an entry's result key, or its flattened column name, reads that entry's column, a time dimension's bucket included; regression tests for an order key on an unaliased time dimension's key (SQL orders by the bucket; a windowed supply query sorts by month), and `Airport.city__name` ordering `Airport.city.name`
- [x] 3.6 A short form whose key also names a metric of P is refused with `NameCollisionError` (design Decision 6); test the new scenario

- [x] 3.7 `P.count` converts like the bare `count` short form when P has no field or metric `count` (`P._count`, one `deprecated_input` warning); test the new scenario

## 4. Dataset partition keys

- [x] 4.1 `partition_by=` binder: `D.*` / `A.<route>.*` expands to the reached dataset's primary-key fields by the same path rules (composite keys all fields), for aggregations and rank-family transforms; verify 1.4's equality scenarios pass
- [x] 4.2 Slack reading: after a declared name, a model-scoped metric and a field fail, `D` / `A.<route>` reaching a dataset reads as its star form and records `DATASET_PARTITION_KEY` through the `STALE_PATH_SPELLING` channel (rule id + doc line in `slayer/engine/normalization.py`); verify the warning scenario passes
- [x] 4.3 `PartitionKeyWithoutPrimaryKeyError(QueryTypeError)` in `slayer/core/errors.py`, raised in the checker (`elaborate_env.py`), naming the dataset and suggesting `primary_key`; verify 1.4 keyless scenario and 1.7 pass

## 5. Harness and docs

- [x] 5.1 Apply the approved wording to `architecture/semantics.arc42.md` §4 Principle 1 verbatim (design Decision 3) and add `[enforced: test:tests/test_law_one_query_namespace.py]`; verify `poetry run la-arch-check` passes
- [x] 5.2 Docs: alias rules in `docs/concepts/queries.md` and `docs/concepts/expressions.md`; `partition_by=` docs (dataset keys, star form, keyless refusal); the query tool's `metrics` and `filter` field descriptions; `help.queries` and `help.aggregations` topics; verify every changed page is in `zensical.toml` nav and the docs tests pass
- [x] 5.3 Grep docs and help topics for statements that a metric cannot read an alias or that alias references work only in filters/order, and update them; verify no stale statement remains

## 6. Gates

- [ ] 6.1 Run the local test scope (`la-affected-tests --base main` plus the law and spec tests above); all pass
- [x] 6.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`, `npx -y likec4@1.47.0 validate architecture`; all green
