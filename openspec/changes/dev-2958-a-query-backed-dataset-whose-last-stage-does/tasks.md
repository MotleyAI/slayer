## 1. Failing tests (pr-tests)

Every test that executes SQL runs on SQLite and DuckDB (the in-process engines; unit tests, not `integration`).

- [x] 1.1 The issue's reproduction as a test: cases 0a, 1 (key inferred), 2, 3 and 4 succeed, 0b and 0c keep
  succeeding, and the composite reads `amount` 12, 0 and 1. Verify 0a, 1, 2, 3 and 4 fail today with the errors the
  issue quotes.
- [x] 1.2 `models/join-cardinality` › *Stage outputs carry their provable uniqueness*: one test per new scenario
  (projection, expression, to-one `left` and `inner`, to-many, null-padded part, `right` / `full`, `cross`, chain with
  a window function, keyless sources, every cell key, zoned timestamp, `using`, raw-row query stage, join onto a
  keyed raw-row sibling stage).
- [x] 1.3 › *Trusted hops*: a derived key over an enforced key is trusted; over a declared key it is not, and each
  order counts once on data that violates the key.
- [x] 1.4 › *A grain determines a dataset only through a cell key*: a derived key with a null-padded part determines.
- [x] 1.5 `queries/multi-stage`: the two new inherited-edge scenarios and *A raw-row stage's derived key is read by
  every reader* (binding, population inference, a stored model's final stage).
- [x] 1.6 `models/composite-datasets`: the two new base scenarios and the `key` composite member scenario.
- [x] 1.7 `models/save-validation`: inferred key, declared key kept, a stored dataset saved again, and the three
  refusals with their cause as structured fields.
- [x] 1.8 Round trip: a query-backed dataset with a derived key exported and imported into an empty datasource
  carries the same keys, an untrusted key stays untrusted, and a composite on it still saves.
- [x] 1.9 Regression tests that a keyed raw-row stage still carries its population's metrics and aliases, its
  presence column and its `repeated` record, and that a `UNION ALL` of keyed stages and a restricted raw-row stage
  behave as before (the `grain is None` branches).
- [x] 1.10 Find the existing tests that pin the old behaviour (a raw-row stage or an ungrouped query-backed dataset
  has no key; a join onto a raw-row sibling stage broadcasts or is unproven; `tests/test_law_stage_dataset_parity.py`
  and the DEV-2623 / DEV-2878 tests). List each file and the change it needs, and ask for approval before aligning
  any.

## 2. Implementation (pr-implement)

- [ ] 2.1 `StageSchema` records the stage's keys, each with whether it is unique by construction; `grain` keeps its
  meaning and stays `None` for a raw-row stage.
- [ ] 2.2 One derivation of a raw-row stage's keys: over a single population from its cell keys and the stage's
  pass-through fields; over a joined relation from an `identifies` proof over the whole join tree (pin closure plus
  the padding condition) and each alias's cell keys. "Shown unchanged" excludes expressions, a `full` join's merged
  key and a timestamp whose read converts between zones.
- [ ] 2.3 `dataset_from_stage_schema` and the population-inference stand-in read keys from the schema: derived keys
  as unique keys that are cell keys, constructed only when trusted. The parity law test covers both.
- [ ] 2.4 `inherited_edges` judges the stage side against every key of the stage.
- [ ] 2.5 Save path: store the derived keys; `_refuse_undetermined_keys` names the cause (member, join, or keyless
  relation, at the first stage that loses the key) as structured fields of `DatasetKeyError`.
- [ ] 2.6 Composite: a base whose last stage does not group is told apart by its first derived key, NULL counting as
  one value.
- [ ] 2.7 Docs: `docs/concepts/` pages on query-backed datasets, composites and SLayer SQL state which keys an
  ungrouped last stage has and what the refusal reports.
- [ ] 2.8 Gates: the local test scope, `ruff`, `basedpyright` (no new errors), `la-arch-check`.
