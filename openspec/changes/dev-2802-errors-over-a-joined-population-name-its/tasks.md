## 1. Tests (written first; they fail until sections 2–4 are done)

Spec: `queries/type-errors` › An error names fields as the query wrote them. SQLite and DuckDB through
`tests/_slayer_sql_fixtures.py` (`scott_fixtures`, `run`, `scott_engine(datasets=…)` for extra datasets); unit, not
`integration`. Native multi-stage queries are a list passed to `engine.execute([...])`.

- [ ] 1.1 `tests/test_law_refusals_name_fields_as_written.py`: a matrix of refused queries over joined populations —
  native and SLayer SQL; dataset, CTE, stage, unnest and self-join operands; the families `PartitionKeyError` (field,
  bucket, identity), `PositionTypingError`, `TransformInputError`, `AggregationNotAllowedError`, unknown-name errors.
  For each: no line holds any column name of the host's `joined_columns` nor the host's generated name, and the
  written `alias.field` is present. Verify: fails today on every case but the unknown-alias one.
- [ ] 1.2 Same file: every field and row identity of a joined population, bound as `alias.field`, displays as
  `alias.field` through `key_display`, alone and under a time bucket, a cast and a list read. Verify: fails today.
- [ ] 1.3 `tests/test_joined_field_written_form.py`: two `FieldKey`s over one column differing only in the written
  form are equal, hash alike, intern to one, pickle with the form kept, and share the pinned legacy spelling; a key
  copied or passed through `map_children`, substitution and reroot keeps the form. Verify: fails today (no such data).
- [ ] 1.4 `tests/test_joined_refusal_wording.py`: each scenario of the requirement with its exact text — native and
  statement partition key, row-level field beside an aggregate, transform leaf, partition bucket, error outside the
  family, row identity, self-join, derived operand field, two stages sharing a column name (`e` with `m__sal`, `e__m`
  with `sal`), the flattened name written by the query. Verify: each fails today with the flattened name.
- [ ] 1.5 Same file: the dimension list over a plain population (`deptno`, `emp_to_dept.dname`, `hiredate`; `nm` when
  aliased) and over a joined one (`d.dname`, `who`, `e.emp_to_dept.loc`, `e.hiredate`). Verify: the plain
  `emp_to_dept.dname` and all joined entries fail today; `deptno`, `hiredate`, `nm`, `who` pass (pinned).
- [ ] 1.6 Same file: a query over a raw-row stage over a joined population names `job`, and `e.job` through the
  carried alias, each fix listing `dname`. Verify: passes today (pins kept behaviour).
- [ ] 1.7 Same file: unchanged output — the accepted joined query's SQL, columns and response metadata equal a
  golden captured on `de383471f`; the single-dataset refusal's text is byte for byte today's. Verify: passes today.
- [ ] 1.8 Align `tests/test_slayer_sql_refusals_in_sql.py`: the `NATIVE` joined case expects `'e.job'` and
  `choose one of: d.dname`. Verify: fails today, passes after section 2.
- [ ] 1.9 Align `tests/_dev1871_raise_ledger.py` and `tests/test_dev1850_keyless_grain.py` only where a pinned text
  holds a flattened dimension name; align any test of `field_reference`, `RemedyReference.field` or
  `joined_column_owner` (none found by search). Verify: `la-affected-tests --base main` scope lists them and they
  pass after sections 2–4.

## 2. The written form on the field and its key

- [ ] 2.1 `slayer/core/keys.py`: `FieldKey` carries the written `(alias, field)` outside its identity — equality and
  hash ignore it; `refs.py` `_LEGACY_KEY_SPELLINGS` does not spell it. Verify: 1.3.
- [ ] 2.2 `slayer/core/models.py`, `slayer/engine/joined.py`: each field of a joined relation's host dataset records
  its `(alias, field)`, set in `_host_dataset`, the identity as `(alias, "_id")`; remove `joined_column_owner`.
  Verify: 1.2, and `poetry run basedpyright` shows no new errors.
- [ ] 2.3 `slayer/engine/binding.py`: `_joined_field` builds the key with the form, through one constructor used by
  every producer of a key over a joined relation's column. Verify: 1.2.
- [ ] 2.4 `slayer/core/refs.py`: `field_display` (and so `key_display`, `dotted_key_display`, `_key_display`) spells
  `alias.field` when the key carries it. Verify: 1.1, 1.4.
- [ ] 2.5 Keep the form through every key rebuild: `bind_inputs.py` `_Respeller`, `reference_closure.py`,
  `population/stage_reading.py`, `compile/stages.py`, `compile/spine.py`, `cardinality/relationship_safety.py`,
  `population/home.py`, `param_binding.py`, `key_metadata.py`, `sql/generator.py` — each `FieldKey(` site either
  copies the key or cannot hold a joined relation's column (say which, in the commit). Verify: 1.1, 1.3.

## 3. Display consumers and message text

- [ ] 3.1 Classify every `key_display` / `field_display` / `dotted_key_display` call as message text or as SQL,
  result key, derived or stored name, or response metadata. The second group reads the column through a function
  named for it: `sql/render/value_expr.py` `_window_labels`, the generator's `argument` entries (`generator.py`
  ~3016, ~7404, ~7416), `compile/stages.py` ~2341 and ~2357, `agg_kwarg_canonical_str`. Verify: 1.7, plus the SQL
  goldens under `tests/golden/` and `tests/fixtures/per_file_goldens.json` unchanged.
- [ ] 3.2 Messages built from a raw leaf or a host field's name use the display: `compile/stages.py`
  `_ranking_key_crossing` (`field_leaf` into `check_input_dependencies_analyzable`), `AggregationNotAllowedError` and
  its eligibility reason (`core/aggregation_eligibility.py`), and any other found by searching `field_leaf(` and
  `.leaf` in message arguments. Verify: 1.1, the `AggregationNotAllowedError` case of 1.4.
- [ ] 3.3 The qualify-by-dataset suggestion for an unknown bare name never offers a joined relation's generated
  dataset name. Verify: the flattened-name case of 1.4.
- [ ] 3.4 The dimension list: `bind_inputs.py` `_available_dims`, the grain-metric list in `elaborate_env.py` (~686)
  and the `dimension '<name>'` location (`bind_inputs.py` ~395) name an aliased entry by its alias, an unaliased
  reference by its display, a computed one by its derived name. Verify: 1.5, 1.8.

## 4. Remove the per-site recovery

- [ ] 4.1 Remove `field_reference` and the `population=` parameters threaded for it (`elaborate_env.py`
  `check_partition_key_resolves` and its callers), `RemedyReference.field`, and the field branch of
  `lang/remedies.py` `_written`; `bind_inputs.py` `_operand_leaf` reads the key. Verify: `rg` finds none of the
  removed names in `slayer/`; `tests/test_slayer_sql_refusals_in_sql.py` and
  `tests/test_law_errors_speak_query_language.py` pass.

## 5. Architecture and docs

- [ ] 5.1 `architecture/system.arc42.md` principle 17: the wording of design decision 11, verbatim. Verify:
  `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture` pass.
- [ ] 5.2 Docs: search `docs/` and `slayer/help/content/` for `__`-flattened names in error examples over joined
  populations or dimension lists and update any found. Verify: none left by `rg`.

## 6. Gates

- [ ] 6.1 The local test scope (`la-affected-tests --base main`, plus the SQL goldens and the raise ledger) passes;
  `poetry run ruff check slayer/ tests/` and `poetry run basedpyright` are clean against the baseline. Verify: the
  commands' output.
