## Context

`_metric_naming` (`slayer/engine/bind_inputs.py`) gives an aliased or saved-metric entry a `canonical` name: the formula's derived name (`amount_sum`, `_count`, or a saved metric's aggregate name). It stores this as `DeclaredMetric.canonical_alias` whenever it differs from the declared name. A comment claims this keeps the formula's name readable by filters and order keys, but nothing reads it. Only `slayer/engine/compile/projection.py` consumes it, in two places:

- `ProjectionPlanner.plan` reserves it so hidden slots are uniquified against it.
- `ValueRegistry._validate_alias_collisions` raises `CanonicalAliasShadowsFieldError` when it equals a field of the population. `stages.py` passes `_source_field_names(scope)`, which is empty when no population is named.

Probes on SQLite (main at `c2b13ca9e`):

- With no colliding field, an aliased `total = sum(orders.amount)` beside a filter or order on bare `amount_sum` fails with `UnknownMetricError`. A filter on `orders.amount_sum` fails with `UnknownReferenceError`. Only the raw formula text resolves, and it does so by key.
- With `amount_sum` / `_count` fields and the check stubbed out, these all return the values of the field-free query:
  - aliased `sum` and `count`, and an aliased and an unaliased saved metric;
  - hidden ORDER BY and raw-formula filter dependencies;
  - `cumsum` over an alias, a transform's unaliased inner aggregate, and a ratio;
  - a multi-stage downstream read;
  - a hidden `sum` beside a grouped `orders.amount_sum`;
  - cross-dataset aggregates under both populations.
- The probes are in this session's scratchpad: `probe_shadow.py`, `probe_nocheck.py` and `probe_cross.py`.

Principles that apply:

- semantics arc42 §4 Principle 1: "A bare name is a metric: a name some entry of the same query declares …"; "an alias keys as itself". This is enforced by `tests/test_law_one_query_namespace.py`.
- engine arc42 Principle 4: interning is the dedup mechanism. Slots stay keyed by value, so it is unaffected.
- system §3 Principle 11: fail at save time. No save-time check is involved.

No arc42 or LikeC4 edit is needed, and no import edge changes.

## Goals / Non-Goals

**Goals:**
- Remove the phantom formula name of aliased and saved-metric entries, together with the reservation and the check built on it, so the refusal cannot recur.
- Pin that an aggregate runs beside a field of its derived name, in every position the probes cover.
- Retire `CanonicalAliasShadowsFieldError` without breaking code that imports or catches it.

**Non-Goals:**
- GraphQL tests. The GraphQL API is not on main; it inherits the fix through the engine.
- Coverage for refinements, query extensions and the `_written` path. They bind through the same `_metric_naming` / `_bound_metric`, and `_written` already clears `canonical`.
- Any change to the unaliased case, which `queries/references` already specifies.

## Decisions

1. **Remove the formula name rather than narrow the check.** Delete `DeclaredMetric.canonical_alias`, `_MetricNaming.canonical`, `_saved_aggregate_alias`, `ValueRegistry.intern(canonical_alias=)` and its entry in `reserve_public_names`. The rejected alternative was keeping the check for some other case, but `canonical_alias` is non-`None` only for aliased or saved-metric entries, so nothing would remain to check. Grounding: Principle 1 and the probes, which show the name is unreachable. (default)
2. **The unaliased case runs, and its derived name's qualified spelling reads the field.** This is already specified in `queries/references` › "A field reads before a derived key of the same spelling", and the probe confirms current behaviour matches it. No change; pinned by a new scenario. (default)
3. **Retire `CanonicalAliasShadowsFieldError` as a deprecated class that nothing raises, removed in 3.0.**
   - The alternative was deleting it, as DEV-2217 did with `MetricNameCollidesWithFieldError` before the 2.0 release. That would break `import` and `except` lines in integrator code in a 2.x minor release, which contradicts the owner's rule that warnings accompany deprecations, not breaks.
   - This supersedes the DEV-2217 Ruling 1 and DEV-2081 "stays" rulings, because this issue leaves no case that raises the error.
   - (default; surfaced to the user, who approved the plan)
4. **Remove the plumbing that only the check used:** `check_canonical_alias_shadows_field`, `ValueRegistry._validate_alias_collisions`, the `source_field_names` / `host_dataset_name` parameters of `ValueRegistry` and `ProjectionPlanner.plan`, `stages._source_field_names`, and the raise-ledger row. `core.scope.host_dataset_name` stays, because filter reachability still reads it. (default)
5. **Mechanism for the retired class.** (codex)
   - The class moves to a private backing name, so the module global no longer exists and lookups go through `__getattr__`.
   - Both `CanonicalAliasShadowsFieldError` and the 1.x `CanonicalAliasShadowsColumnError` resolve through the module `__getattr__` to that one class object, so `isinstance` and `except` treat them alike.
   - The 1.x name leaves `_RENAMED_CLASSES`, so the rename chain doesn't add a second warning.
   - Each lookup emits exactly one `FutureWarning` through the shared marker (`slayer/core/deprecation.py`, `removal="3.0"`). The message names the class as retired and never raised, and SLayer 3.0.
   - The `TYPE_CHECKING` stubs keep both names visible to type checkers as deprecated.
6. **SQL alias collisions are covered by execution scenarios, not argued away.** (codex)
   - Dropping the reservation could let a hidden slot take the bare derived name. A hidden slot can already be named that today, unreserved, for an unaliased formula. Its alias is a SELECT-level column, and the probes show correct values beside a same-named field.
   - The regroup producer's and the combined SELECT's own canonical column names (`stages.py` `_regroup_producer_prebound`, `generator.py` `_public_aliases_for_cross_dataset_agg`) are separate mechanisms that never read `DeclaredMetric.canonical_alias`.
   - The new measure-naming scenarios pin hidden, transform, cross-dataset and later-stage reads.
7. **Compatibility-surface tests join the alignment list:** `tests/test_ossie_vocabulary_python_names.py`, `tests/_dev2220_deprecation_catalogue.py`, `tests/fixtures/vocabulary_identifier_allowlist.yaml`. (codex)
8. **Reference-position coverage covers filters, ORDER BY and multi-stage reads.** (codex) Rejected (codex): refinements, query extensions and `_written` forms. They bind through the same naming path, so they add no distinct case.

## Risks / Trade-offs

- [The deprecated class lingers until 3.0] → The removal tripwire stops the 3.0 release while it exists.
- [Hidden-slot names may now equal a formula name that an aliased entry used to reserve] → Scenarios run hidden, transform, cross-dataset and later-stage cases on SQLite and DuckDB beside the same-named field.
- [Branch DEV-2635 also edits `slayer/core/errors.py` and `slayer/core/vocabulary.py`] → Its hunks are in unrelated classes and functions, so at most a trivial merge.
