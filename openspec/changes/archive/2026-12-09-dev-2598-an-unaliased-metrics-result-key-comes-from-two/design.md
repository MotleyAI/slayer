## Context

See proposal.md › Why. Today's derivations:

| Derivation | Where | Names |
|---|---|---|
| Key namer | `canonical_aggregate_alias` (`slayer/sql/naming.py`) + `refs.py` fragments (`partition_key_fragment`, `agg_kwarg_canonical_str`, `_agg_key_canonical_str`, `_transform_key_canonical_str`, `_key_fragment`), `expression_source_leaf` | unfiltered aggregates not naming a saved metric; every internal SQL alias |
| Text namer | `expression_text_alias` / `legacy_result_name_seed` / `auto_name_from_expression` | every other unaliased entry; computed dimensions |
| Static mirrors | `stage_output_names` / `_expression_field_name` / `_over_leaf` (`slayer/engine/extensions.py`), `computed_dimension_name` (`slayer/core/query.py`), stored aliases (`storage/qualified_references.py`, `storage/extension_fields.py`), `facade/translator.py` | names before binding |

The fork is `_expression_key` / `_canonical_alias_for_expression` / `_metric_key` / `_template_key` in
`slayer/engine/bind_inputs.py`.

Symptom → structural cause: one entry's name depends on the namer it reaches because names are derived twice, over
two representations (parsed text, bound key), with a third spelling (the parameter form) and hand-kept static
mirrors. Fix: one compositional namer, two thin front ends, a parity law. Principles: `python.sql` P3 (one naming
authority, `naming.py`), `python.core` P3 (explicit kind dispatch, fail-closed tail), `python.core` P7 (`core`
imports no other node; no new `#legacy` arrow), `semantics` P1 (keys carry no query alias; reference keys carry
anchor and route), `queries/identifier-case` (declared spelling), system P11. No model, arc42 or spec-mapping edit:
every touched capability is already mapped.

## Goals / Non-Goals

**Goals:**
- One namer, total over every name-tree node kind, composing every derived name (specs/queries/measure-naming).
- Static names equal compiled names wherever datasets are known.
- `core` derives no names.

**Non-Goals:**
- Changing reference keys (dimensions, time dimensions, saved-metric references, field partition keys) or aliases.
- Changing which formulas collide when their names sanitise alike (operators still drop).
- Static names of custom aggregations' positional parameters inside stored-only migrations (no datasets there).

## Decisions

1. **Saved metric inside a formula is named by its name**: public names come from the written formula (decision 8),
   so a saved metric is named by its written route and name; key identity, interning and dedupe are untouched.
   Rejected: naming from the expanded formula (loses the author's name; `orders.y * 2` → `amount_sum_2_2`). (user, B)
2. **A time bucket inside a name carries its granularity** (`created_at_month`); a top-level time bucket keeps its
   key — a field's reference key, an expression's derived name — with today's `.month` suffix on a shared source.
   Rejected: granularity on every time-dimension key (renames the most common key). (user, A)
3. **Names are composed in full and folded once at the end**: each emitted name over 48 characters →
   `<head28>_<hash8>_<tail8>`, hash = SHA-256 of the full unfolded name; no hash inside a name. Rejected: never
   folding (long names in MCP dry-run SQL), folding every part (nested hashes; a part's name ≠ its column's). (user)
4. **Old derived names resolve as deprecated spellings**; the old derivation is frozen as legacy code used only to
   resolve references. (user, B)
5. **Filter spelled `_filter_<condition>`**. Rejected: `_filter_where_` (keeps public keys of field-source filtered
   aggregates; six characters carrying no information). (user, A)
6. **Namer, name tree and both front ends live in `slayer/sql/naming.py`; `core` stops deriving names.**
   `QueryDimension.is_computed` becomes name-free (an expression, or an alias differing from the reference);
   `QueryDimension.name` / `TimeDimension.effective_name` return the alias or the reference's leaf only; callers
   needing a derived name ask `naming`. The construction-time uniqueness check keeps its name-free parts (same given
   name twice; same canonical expression); distinct expressions deriving one name are refused at binding with the
   existing typed collision error. Rejected: namer in `core` plus a `python.sql` P3 rewording (splits naming
   across two nodes). (user, A)
7. **The parse front end is dataset-aware wherever datasets are known**: it resolves each reference's anchor and
   canonical route with the binder's `anchored_spelling`, so routed, short-form and alias-hop names equal compiled
   names. Datasets are passed to `stage_output_names` from the SLayer SQL catalog, `legacy_references`,
   `qualified_references` (`datasets_by_ds`) and the engine's extension paths; only stored-only migrations
   (dict→dict, no datasets) spell written routes. Rejected: parity law scoped to canonical written routes (keeps two
   names for one column). (user, A)
8. **One namer over a neutral name tree with two front ends**: `parsed → tree`, dataset-aware (decision 7), names
   every public name — result keys at binding, static stage output names and `{variable}` templates, a placeholder
   named by its variable, a `partition_by=` query alias by the expression it names; `key → tree` names internal SQL
   aliases only. **A parity law** holds over every node kind and position. Rejected: binding every pre-binding path —
   stored legacy documents do not bind and some callers hold no datasets; bound names from `key → tree` over a
   written view recording saved-metric inlining sites — instruments every inlining site and needs two front ends to
   agree on every public name. (user)
9. **Old-name resolution hooks** (codex): (a) a stored-only migration — `SlayerQuery` 20→21, `SlayerModel` 32→33,
   `Memory` 15→16 — rewrites each reference within a stored document that names an entry's old name (old names by
   the frozen derivation, current names by the parse front end, both over the document's own stages) to the current
   name, silently; (b) at binding, a reference that resolves to nothing — a stage field, a bare name in a filter or
   order item, `partition_by=`, `main_time_dimension` — is retried against the old names of the entries in its
   scope, current names always winning; a hit warns per the `queries/expression-grammar` legacy-spelling contract
   and a save stores the current name. This closes the ambiguity of an old name equalling another entry's current
   name: stored documents mean the old convention throughout; fresh input means the current one. (codex)
10. **Collisions are checked on composed names and again on emitted (folded) names** per namespace, failing closed
    with the existing typed collision error; identifier fitting's own distinctness check is unchanged. (codex)
11. **Only written parameters enter a name**, in both front ends; a definition default never does. Builtin
    positional parameters map to their declared names from the builtin registry. (codex)
12. **Every retired helper has no caller left**, the facade's `computed_dimension_name` call included; a repository
    test asserts it. (codex)
13. Rejected (codex): a saved-metric resolver in the namer — public names name a saved metric by its written route
    and name, exactly as a field, so the namer never resolves it. Parity cases cover direct, joined, nested and
    parameter-position saved metrics.
14. **Transforms are named in their own-column form at every depth**: input, positionals, named parameters sorted
    by name, partition keys, bare direction last; never the time axis. (default)
15. **Declared spelling, no lowercasing**, per `queries/identifier-case`. (default)
16. **A SQL-fragment parameter is named by its sanitised text**, not `expr_<hash8>` — the last hash in a part name.
    (default)
17. **48 characters and `<head28>_<hash8>_<tail8>` are kept**; folding applies to internal SQL aliases too, since
    dry-run SQL shows them. (default)
18. **Symbolic operators vanish, word operators stay**; route-relativity rules are unchanged (top-level relative to
    the common anchored prefix; an aggregate source relative to its home anchor; a nested aggregate's references as
    its own column spells them). (default)
19. **`partition_by=k` stays named from `k`'s expression** (DEV-2522). (default)
20. **A top-level expression time dimension keeps its derived name without its granularity**, extending decision 2
    to expressions. (default)

## Risks / Trade-offs

- [Breaking result keys and dry-run aliases] → the renamed shapes are enumerated in the specs; old names keep
  resolving until 3.0; SQL goldens are re-blessed with aliases-only diffs.
- [A distinct-expression computed-dimension name clash now fails at binding, not construction] → same typed error,
  still before any SQL runs.
- [Stored-only migrations name written routes] → stored text means written routes; references across documents
  fall back to binding-time resolution, which is dataset-aware.
- [Folding hides structure in very long names] → the hash is over the full name, so folding never merges distinct
  names; collisions are checked after folding too.

## Migration Plan

Stored documents step through the new versions on read (decision 9a); a save writes current names. Rollback: an
older SLayer reading a migrated document sees current names it derives differently — the same as any version step.
