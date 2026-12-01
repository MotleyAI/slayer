## 1. Tests (pr-tests stage)

- [x] 1.1 `tests/test_response_meta.py` (build with `_meta_for`): saved metric with label → its label; saved metric without label over `count(id)` → none; `count`/`count_distinct`/`sum`/`avg` → none; `max`/`min`/`first`/`last`/`percentile_disc` over a labelled field → its label (parametrized); query label beats saved label; two metric columns over one value keep their own labels; two dimension columns over one field keep their own labels; joined `first`/`last` and observed-value aggregates under `FILTER (WHERE …)`, `partition_by=` and `window=` inherit; the DEV-2555 repro end to end. Verify: each fails on the base commit.
- [x] 1.2 Stage schema parity (a query-backed model's fields): label and description per column equal the response `attributes` for the same stage run as a query; a query metric entry's `description` reaches the field; a saved metric's description is read; `count(id)`, `sum`, `avg`, `count_distinct` carry no inherited description, `max(amount)` carries `amount`'s. Verify: fail on the base commit.
- [x] 1.3 Saved-measures scenario: a dotted saved metric's label and description are inherited, the entry's label overriding. Verify: fails on the base commit.
- [x] 1.4 Coercion (executed on SQLite/DuckDB, unit suite): `x: Integer` and `y: Decimal` over one fractional sum return different values with their own types, each column's SQL casting the sum exactly once; a non-coercing declared datatype shares one computed value; a single declared-type entry's SQL is byte-identical to the base commit's (pin the base SQL text); a formula's text naming two coercions is refused with a typed error naming both aliases; a single coerced entry's raw-formula order still resolves. Verify: the new-behaviour cases fail on the base commit, the unchanged-behaviour cases pass on it.
- [x] 1.5 Duplicates: a saved metric listed twice merges into one column; beside a restatement of its own saved label it merges; with a conflicting label, description or coerced type it is refused with the metadata-conflict `NameCollisionError` whose suggestion names `alias`; the existing different-formula collision suggestion names `alias`. Verify: fail on the base commit (except the different-formula collision, whose suggestion text is a wording fix — not pinned by a test).
- [x] 1.6 Align existing tests that pin the old field-label fallback or the old `set 'name'` wording only with the user's approval (per-file list), after running the local test scope.

## 2. Bind-time column metadata

- [x] 2.1 Resolve each metric entry's label (entry → saved metric → observed-value field label) and description (entry → saved metric → observed-value field description) at bind, alongside `datatype`; the observed-value predicate uses `OBSERVED_VALUE_AGGREGATIONS` on an `AggregateKey` whose source is a field (local or joined), whatever its filter, partition or window. Verify: 1.1 / 1.3 metric cases pass.
- [x] 2.2 Resolve each dimension entry's label (entry → field) and description (field) at bind, per column. Verify: 1.1 dimension cases pass.
- [x] 2.3 Constrain `metric_key_format_description`'s description inheritance to the same observed-value predicate (one shared predicate, no second classification). Verify: 1.2 description cases pass.

## 3. Coercing declared datatypes

- [x] 3.1 Bind a coercing declared datatype (entry, else saved metric) into the value as a `CastKey` over the underlying value; a non-coercing one (equal to the inferred type, or `Decimal` over kept native decimals) binds the value unchanged. Remove declared-type coercion from slot metadata (`type_is_explicit` / `cast_type`) for such entries so the `CastKey` is the column's only cast. Verify: 1.4 passes, including the byte-identical single-entry SQL.
- [x] 3.2 Raw-formula filter/order resolution: one entry listing the formula → its column (as today); several entries with different coercions → typed `QueryTypeError` raised in the checker naming their aliases. Verify: 1.4 raw-formula cases pass.

## 4. Per-column projection

- [x] 4.1 Replace the slot-carried label/description with an ordered projection-column list on the plan (result key, slot id, label, description per column); `response_meta` and `_stage_field` / stage-schema emission read it, and a plan validator pins its aliases to the generator's; delete `response_meta._metric_label`'s key-based re-derivation. Verify: 1.1, 1.2 pass; `ValueSlot` no longer carries per-column label/description.
- [x] 4.2 Dedupe after resolution: resolve each entry's full column metadata and effective coercion before the duplicate check; repeated saved-metric references without alias dedupe like unnamed formulas; compare resolved label, description and coerced type; conflict error suggests `alias`. Verify: 1.5 passes.

## 5. Docs and gates

- [x] 5.1 `docs/concepts/terminology.md` › Label: precedence, observed-value inheritance, per-column labels; `docs/concepts/queries.md`: `attributes` row and a note that a declared `datatype` coerces the column's value. Verify: docs build nav unchanged (no new pages).
- [ ] 5.2 Run the local test scope (`la-affected-tests --base main` + goldens/snapshots touching response attributes or projection SQL), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`. Verify: all green.
