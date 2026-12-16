## Context

An unaliased aggregate's public result key comes from its key: `canonical_aggregate_alias` in
`slayer/sql/naming.py`, which also names its internal SQL aliases (profiles `cte_schema`,
`declared_name`, `cross_dataset_cte`, `stage_expression`). It composes fragments from helpers in
`slayer/core/refs.py` that render field keys and fall back to an internal spelling for every other kind:

| Helper | Fallback |
|---|---|
| `_partition_key_display` (behind `partition_by_suffix`, and transform partition/time keys via `_time_aware_key_display`) | `legacy_key_str(key)` |
| `_agg_key_canonical_str`, grain of an aggregate-valued parameter | `str(p)` (raw Pydantic) |
| `_transform_key_canonical_str`, input of a transform-valued parameter | `legacy_key_str(value.input)` |

Symptom → structural cause: the fragment renderers are not total over the key kinds, so each one guesses
with a repr. DEV-2070 patched one instance; this change makes the class impossible.

Principles that apply: `python.sql` P3 (one naming authority: `naming.py` owns every alias decision),
`python.core` P3 (deliberately asymmetric visitors dispatch explicitly with a fail-closed raise tail),
`python.core` P7 (`core` imports no other node), `semantics` P1 (an alias keys as itself; keys carry no
query alias). No model, arc42 or spec-mapping change: `sql → core` is an existing arrow, and
`queries/measure-naming` is already mapped.

## Goals / Non-Goals

**Goals:**
- One fragment renderer, total over every key kind; no `legacy_key_str` / `str()` fallback in any naming
  fragment.
- An aggregate `partition_by=` key spelled by its own derived name.
- Every name that carries no internal spelling today stays byte-identical.

**Non-Goals:**
- One namer for the key and text paths (DEV-2598).
- Time-bucket fragments keeping their granularity; the month/year `NameCollisionError` (DEV-2598).
- The parameter form of an aggregate dropping a non-field source and its filter (DEV-2598).
- Spelling a partition key by the query alias it was written as (`partition_by=k`).

## Decisions

1. **Scope: the in-scope fix; unifying the key and text namers is DEV-2598.** Options: one namer over keys
   now (renames many working result keys, breaking) vs. a total fragment renderer now. Taken: the latter;
   DEV-2598 filed with its own worktree. (user)
2. **An aggregate partition key is spelled by its own canonical name** (`amount_sum_partition_by_status`,
   the `declared_name` profile), matching its own column and the text path; other non-field keys by
   `auto_name_from_expression(key_display(key))` (DEV-2070's convention). An aggregate nested inside a
   row-level key keeps the `key_display` form. Rejected: `key_display` for aggregates too
   (`sum_amount_partition_by_status`), which differs from the same aggregate's own column. (user, option B)
3. **Time-bucket fragments keep dropping their granularity**; the month/year collision goes to DEV-2598,
   which decides time-bucket naming for dimensions and fragments together. (user, option B)
4. **Aligning existing pins is approved**: `tests/test_dev1871_alias_stability.py` `_IIF_SUFFIX` becomes
   `_partition_by_iif_sum_amount_partition_by_city_35_1_0`, `test_aggregate_key_legacy_str` is removed with
   `legacy_key_str`, the module docstring loses its `partition_keys_frozenset_…` example;
   `tests/golden/dev1824_sql_baseline.json` `lift/nested_attach` is re-blessed (bigquery, duckdb, sqlite),
   aliases only. (user)
5. **`partition_by_suffix` moves from `slayer/core/refs.py` to `slayer/sql/naming.py`** (its only production
   caller), where the aggregate branch calls `canonical_aggregate_alias(…, profile="declared_name")`; `refs`
   keeps one total renderer for parameter fragments (`agg_kwarg_canonical_str`, transform canonical
   strings), in which an aggregate keeps its parameter form (`sum_amount_by_status`). Rejected: a namer
   callback threaded through `refs` (naming logic stays in `core`, against `python.sql` P3). The test import
   of `partition_by_suffix` in `test_dev1871_alias_stability.py` moves with it. (user, option A; codex)
6. **Every repr fallback in the fragment helpers is fixed**, not only the aggregate partition key: the grain
   of an aggregate-valued parameter and a transform input too — same bug class. (default)
7. **`partition_by=k` is named from the expression `k` names** (`concat_status_city`): a key carries no
   alias. (default)
8. **`legacy_key_str` is removed** once it has no caller; `legacy_key_repr` and `legacy_class_name` stay.
   (default)
9. **The issue comment's widening to any non-field partition key is part of the brief.** (default)
10. **Similarly-sanitised partition keys collide loudly** (`iif(amount > 20, 1, 0)` vs `iif(amount < 20, 1, 0)`
    both spell `iif_amount_20_1_0`), as colliding derived keys and expression sources already do; aliased,
    the allocator keeps their CTEs distinct (probed). A scenario pins both. (codex)
11. **The "names stay identical" claim is narrowed** to names carrying no internal spelling today: a
    transform-valued parameter with a non-field input is renamed. A unit case covers it. (codex)
12. **Every `canonical_aggregate_alias` profile is unit-tested** to carry the clean suffix, beyond executed
    result columns. (codex)
13. Rejected (codex): composed alias length is unbounded — identifier fitting already covers every
    SLayer-minted identifier (`queries/identifier-fitting`), and the fix shortens names.
14. Deferred to DEV-2598 (codex): the parameter form of an aggregate drops a non-field source and its filter
    (not a leak; collides loudly) — recorded in DEV-2598's agent notes.

## Risks / Trade-offs

- Two partition keys that sanitise alike now share a derived name and need an alias; before, their leaked
  reprs were distinct. Accepted: the product-wide convention already behaves so for expression sources.
- Aggregates are spelled two ways in names (canonical in the partition suffix, parameter form inside a
  parameter) until DEV-2598.
