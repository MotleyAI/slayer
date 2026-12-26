## Context

- `QueryDimension.is_computed` (`slayer/core/query.py`) is `ref is None or (alias is not None and alias !=
  "_".join(ref.parts))`; the plain-reference branch of `_declared_dimension` (`slayer/engine/bind_inputs.py`) never
  reads `alias`. So an alias equal to the reference's parts joined by `_` is dropped — `orders_id` on `orders.id`,
  `id` on a root-relative `id`, `customers_region_id` on `customers.region_id` — in the result key and the stage field.
- Origin: 1.x `ComputedDimension._fill_name` auto-filled `name = auto_name(expression)`, and 1.x read `name ==
  auto_name` as unnamed. 2.0's `{expression, name}` → `{field, alias}` conversion (`vocabulary.dimension_entry`) put
  that name into `alias`, and the test moved into `is_computed`. 1.x had no dimension `alias` key, so a 2.x
  `{field, alias}` entry never carries a 1.x auto-name.
- The test is re-applied by every consumer of `is_computed` (core, engine, storage, live_schema, usage_reporting) and
  by `legacy_references._noop_alias` / `_live_aliases`; `_declared_dimension`'s `aliased` flag honours every alias
  under a joined population only — a patch over the same cause.
- Every 2.x release since 2.0.0 applied the test, so stored 2.x documents may hold such aliases and mean the
  unaliased reference.
- Probed on SQLite at `fdb5a940e`: time dimensions, metrics, field metadata on aliased references and SLayer SQL
  (`AS orders_id`) are unaffected.

Principles that apply: storage §3 (versioned persistence; §3.1 a load never writes); engine §8 (a deprecated spelling
is stored as its canonical twin); engine §5 and `queries/measure-naming` (a stage's static output names equal its
compiled ones — both read `is_computed`). No arc42 or model edit. The spec attaches to the existing cross-cutting
`queries/computed-dimensions`.

## Goals / Non-Goals

**Goals:**
- `alias` means one thing — a chosen name — so every reader of a dimension entry agrees by construction.
- The 1.x meaning is decided once, where 1.x data enters: the deprecated spelling's converter and the stored-document
  migration.
- Stored documents keep their meaning; fresh `{field, alias}` input honours every alias.

**Non-Goals:**
- Unifying the reference and expression binding paths of a dimension: field metadata already survives an alias.
- Time dimensions, metrics, SLayer SQL: unaffected.
- A hand-written versionless Ossie SLAYER source query: fresh input, read with the current meaning.

## Decisions

1. **Settle the 1.x meaning at the input boundary, not in `_declared_dimension`.** Patching the plain branch to read
   `alias` would leave the dual meaning and the 17-site test standing. `is_computed` becomes `ref is None or alias is
   not None`; the joined-population `aliased` flag and `legacy_references._noop_alias` (with its `_live_aliases` and
   `_Converter._dimension` uses) are removed, subsumed. (default)
2. **The deprecated `{expression: E, name: N}` spelling keeps its 1.x meaning.** Its converter drops `name` when `E` is
   a reference and `N` equals its parts joined by `_`; any other `N` becomes `alias`. Honouring every `name` would
   change what a caller still sending the deprecated spelling gets. (default)
3. **Stored documents keep their meaning through a stored-only migration** — `SlayerQuery` v25→v26 drops the alias of
   every dimension entry whose field is a reference and whose alias equals its parts joined by `_`, in every stage,
   nested source query and inline dataset; `SlayerModel` v36→v37 and `Memory` v19→v20 mark nested queries stored
   (the `quoted_names_migration` pattern). Precedent: DEV-2598, DEV-2499 ("stored documents mean the old convention;
   fresh input the current one"). Dropping it with no migration would silently rename stored columns and break their
   readers. (default)
4. **The predicate is exactly today's**: field parses as a reference, alias == its parts joined by `_`, judged on the
   stored text. `{var}` placeholders bind as literals (`slayer/ir/variables.py`), never references, so text-time
   judgement is exact. (default)
5. **The migration is silent**: the meaning does not change, as in DEV-2598. (default)
6. **Root-relative leaf aliases and joined-route aliases are the same bug class** and are fixed with it, per the
   issue's expected behaviour. (default)
7. **The derived-names migration reads a stored stage as it meant at its own step.** `derived_names_migration._as_query`
   validates nested stages at the current version, which would skip the v25→v26 step and read a stored `orders_id`
   alias with its new meaning. It SHALL read each stage at the version after its own step so later steps still apply
   (one rule, not a second copy of the alias test); a scenario pins a dataset stored before that step. (codex)
8. **Refinement merge parity is pinned**: a saved `{orders.id, alias: orders_id}` merges as any aliased reference
   (`oid`) does, for the same alias, a different alias and an unaliased `orders.id`. (codex)
9. **Consumer parity is pinned**: an alias of this shape behaves as any other alias in population inference, the
   unrelated-dataset check and schema-drift attribution, for root-relative and joined references. (codex)
10. **Ossie SLAYER source queries are covered by the query step**: SLayer always writes their `version` (`model_dump`;
    `_apply_source` reads it); a round-trip scenario pins it. Stamping versionless payloads is rejected: one without a
    version was hand-written, i.e. fresh input. (rejected in part (codex))
11. **Brief**: "look for the clean, structural solution". (user)
12. **A stored text rewrite keeps a no-op alias a no-op.** A stored-only step that respells a dimension's field (the
    derived-names step) drops the entry's alias when it was the old field's parts joined by `_`, so the entry keeps
    meaning the unaliased reference instead of reading the stale alias as a chosen name. (codex)
13. **A stored alias under a joined population is kept.** A joined population always named an aliased column by its
    alias, so the stored-only step leaves every dimension of a query whose population is a joined relation as stored.
    The deprecated `{expression, name}` spelling drops a no-op `name` everywhere: fresh input. (coderabbit)

## Risks / Trade-offs

- [Fresh input that wrote such an alias and relied on it being dropped now gets the alias] → the issue's expected
  behaviour; stored documents are migrated.
- [Running later migrations from inside the derived-names step could re-enter it] → versions only increase, so each
  step runs once; covered by the stored-dataset scenario.

## Migration Plan

Stored documents step through the new versions on read; a save or `slayer storage upgrade` persists. Rollback: an
older SLayer reads a migrated entry as the unaliased reference — the same meaning.
