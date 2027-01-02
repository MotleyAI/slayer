## Context

See proposal.md (Why). Facts read on `1154d0c5b`:

- `StageSchema.grain` is `None` for every raw-row stage (`slayer/engine/plan.py:440`, `slayer/engine/joined.py:736`).
  `dataset_from_stage_schema` (`slayer/ir/source_bundle.py:405`) turns only the grain into keys: one field becomes
  `unique_keys: [[f]]`, several become `primary_key`, and the grain is marked with `with_constructed_keys`, which
  means trusted (`slayer/core/models.py:2254`).
- `grain is None` is also the "raw-row or set stage" test: carried metrics and aliases (`plan.py:344`), repeated-row
  tracking (`slayer/engine/compile/stages.py`), set operations (`plan.py:438`).
- `SlayerDataset.row_identity_key` is the primary key, else the first constructed key
  (`slayer/core/models.py:2457`).
- The save path stores `virtual.primary_key` / `virtual.unique_keys` and refuses any other declared key
  (`slayer/engine/query_engine.py:601`, `:4871`).
- Axiom 16's pin proof is computed by `_repetition` (`slayer/engine/joined.py:352`) into `RowRepetition`
  (`slayer/core/models.py:1393`): each rule `(alias, by)` says the aliases `by` match at most one row of `alias`. It
  reads `_padded(tree)` but does not expose whether a row of an alias can survive with its pinning aliases padded.
- A `using` / `natural` key is its left input under `inner` / `left`, its right input under `right`, and
  `coalesce(left, right)` under `full` (`merged_key`, `slayer/core/query.py:1637`).
- A stage's timestamp output holds the stage zone's wall clock (`StageField.time_zone`, `slayer/core/scope.py:117`);
  a converting read can map two instants to one value.
- `StageField.pass_through` marks an untransformed public row-level output (`slayer/core/scope.py:113`).
- `inherited_edges` takes one `grain` (`slayer/engine/stage_edges.py:107`); the composite reads a grouped base's key
  through `grain_key` (`slayer/core/composite.py`).

Principles that apply: engine P5 (stages compose only through schemas; one builder, enforced by
`tests/test_law_stage_dataset_parity.py`), semantics Axiom 5 (cell keys), Axiom 12.5 (raw rows), Axiom 16 (joined
relations, pinning), system §3 "fail at save time".

## Goals / Non-Goals

**Goals:**
- One derivation of a stage's keys, recorded in its schema, read by every reader of the stage.
- A raw-row stage has every key the axioms prove, over a single population and over a joined relation.
- A refused key says what stops it.

**Non-Goals:**
- Accepting a declared key the backing query cannot prove. Weighed and put off until something needs it; a table's
  declared key is already handled that way (decision 2).
- Keys for set queries (`UNION` distinct), table functions and list positions.
- Changing how a raw-row stage operand's rows are identified (decision 6).
- The rentman statement edits that make their keys provable (recorded on DEV-2959).

## Decisions

1. **Scope of the key rule.** Options: the population's key only, when every other alias is to-one from it (the
   issue's Expected) / the full row identity: the keys of every alias, less each alias the kept ones pin. **Taken:
   full row identity.** The first leaves `orders JOIN lines` keyless and the same refusal one step later. (user)
2. **A declared key the backing query cannot prove.** Options: refuse it / accept it as an untrusted declaration, as a
   table's `primary_key` is. **Taken: refuse; add acceptance later if it is needed.** The motivating statements can be
   made provable (DEV-2959). (user)
3. **A join that only removes rows.** Options: it keeps the key / it gives no key unless provably total (the issue's
   acceptance line). **Taken: it keeps the key.** Removing rows cannot make two rows share a key, and a filter is
   already treated so; totality is a property of a hop, not of a key. This departs from the issue's wording. (user)
4. **The refusal names its cause.** Options: name the member, join or relation that stops the key / keep "its backing
   query does not determine it". **Taken: name the cause**, since authors must restructure a statement rather than
   assert a key. (user)
5. **Where the fix lives.** Options: the stage schema carries the stage's keys / patch the save path / patch the
   composite's base check. **Taken: the stage schema**, so every reader of a stage agrees (engine P5). (default)
6. **Row identity of a raw-row stage operand.** Options: derived keys are unique keys and the operand stays identified
   by a per-statement row number / store a derived key as the primary key and identify rows by it. **Taken: unique
   keys; row identity unchanged.** Identifying rows by an untrusted key would undercount a measure over the stage on
   data violating a table key beneath it, which cannot happen today; a trusted key would identify the same rows as
   the row number does, so nothing observable changes there either and `queries/joined-relations` › An alias's row
   identity is not modified. This replaces the approved draft's "identified by its key". (user; raised by codex)
7. **Trust of a derived key.** It is unique by construction only when every key it rests on (the cell keys it is made
   of and the keys its aliases are pinned by) is enforced or unique by construction; otherwise it is an untrusted
   cell key. (default; codex: keep "cell key" and "trusted" as separate facts on the schema)
8. **`grain` stays `None` for a raw-row stage.** The schema gets a separate record of keys with their trust; `grain`
   keeps meaning "grouped", so every `grain is None` branch is untouched. (codex)
9. **No NULL in a primary key.** A derived key is never a primary key, so a null-padded part cannot violate the
   primary-key contract; it counts NULL as one value, as a grain does. A multi-field grouping grain stays a primary
   key as today. (codex)
10. **Every cell key of an operand is carried**, not only its primary key. (default)
11. **The rule holds for every stage**, not only a saved dataset's last stage. (default; engine P5)
12. **Inherited edges read every key of the stage.** (codex)
13. **An explicit `identifies` proof** over the whole join tree — nested joins, `right` / `full` padding, `cross`,
    `unnest` — beside the pin closure, since the closure alone says nothing about padded pinning aliases. (codex)
14. **"Shown unchanged" is settled from the code**: a `using` / `natural` key is its kept side's field except under
    `full`; a timestamp whose read converts between zones is not unchanged. (codex)
15. **Round-trip coverage**: an older stored dataset saved again, export and re-import, and a composite afterwards;
    no untrusted key comes back trusted. (codex)
16. **No arc42 edit.** Axioms 5, 12.5 and 16 and engine P5 cover the rule as written. (default)
17. **The upstream plan for the rentman marts** is a comment on DEV-2959. (user)

## Risks / Trade-offs

- [A derived key is proven only relative to the keys declared beneath it] → it is untrusted unless they are enforced
  or constructed, so hops onto it are evaluated defensively (`queries/semantics` › Declared cardinality never changes
  a value).
- [Typing of existing queries changes: joins onto keyed raw-row stages become provably to-one] → values are equal on
  data satisfying the declared keys; tests pinning a broadcast or `associated` warning there need aligning, each
  named for approval in the tests stage.
- [Stored query-backed datasets gain unique keys on their next save] → the keys are derived on every read from the
  backing query, so a dataset not yet re-saved already reads with them.
- [Several aliases with several cell keys multiply the derived keys] → one key per smallest identifying set and per
  choice of cell key; bounded by the declared keys, in practice one or two per alias.
