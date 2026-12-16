## Context

See proposal.md for motivation. Current state that shapes the approach:

- A document load copies each entity's `ai_context` into `meta["osi_ai_context"]` (`with_ossie_meta`, `slayer/storage/semantic_models.py`). Search and `inspect` re-parse that stash (`meta_ai_context_text`, `slayer/search/render.py`). `ModelScopedMetric` already has a typed `ai_context`.
- `Dimension.is_time` exists on the strict Ossie document model (`slayer/core/semantic_model.py`) and is ignored by `_field`. Export reads `meta["osi_is_time"]` (`_time_role`, `slayer/storage/ossie_render.py`), which only the 1.x importer wrote.
- The axis is `SlayerDataset.effective_default_time_dimension` (`slayer/core/models.py`) over `TEMPORAL_DATATYPES` (`Date`, `DateTime`, `DateTimeTz`; `Time` is excluded by `DataType.is_temporal`). `check_default_time_dimension` (`slayer/core/time_spine.py`) runs at save (`storage/base.py`) and again in `engine/compile/spine.py`.
- The lexical index has one analysed field, `text`; `search_index` parses the question against `["text"]` (`slayer/search/index.py`), called twice by `TantivyRetriever`.
- The stored format is frozen until Ossie 0.4.0 (`models/stored-format` › The format-freeze corpus loads with no migration). A `SLAYER` payload embeds whole `DatasetField` / `DatasetMetric` / `DatasetRelationship` objects, and a payload shape change needs a new payload version.

Principles that apply: system 10 (one typing: one derivation of the time role), system 11 (fail at save time: the refused default, with the query-time backstop), core 8 and 9 (input refuses what it does not read; every write is checked), storage 3.1 (a load never writes), semantics Axiom 15 (the axis). No arc42 file changes: Axiom 15's "its declared default time column, else its sole one" holds with a time column being a field with the time role and a calendar type. Spec attachment: `models/time-role` joins the cross-cutting `models` group and `search/agent-context` the `search` group, both already mapped, so `architecture/index.yaml` and `model.c4` are unchanged.

## Goals / Non-Goals

**Goals:**
- One typed home for each value, read by every surface.
- One derivation of the time role; one axis rule for the declared and the picked axis.
- No change to any stored document, and no new payload version.

**Non-Goals:**
- A non-calendar axis. An `Integer` year or `String` month marked `is_time: true` is classified only; it is never an axis, a ranking default or a query time dimension (decision 1).
- Showing synonyms or examples in compact views (decision 4).
- Repeating a model's instructions on field, metric or search-hit views (decision 5).
- `ai_context` on aggregations: Ossie defines none.
- Refreshing embeddings behind writes on surfaces that do not refresh today: DEV-2496.
- Making every other Ossie key canonical on dataset input, and deprecating `meta` spellings: DEV-2695.

## Decisions

1. **A non-temporal field marked `is_time: true` classifies only; the axis stays calendar-typed.** Weighed: letting it be the declared or sole `default_time_dimension` for the `first`/`last` fallback ranking only. Taken: classification only. The axis is an instant on the spine (Axiom 15), Ossie says not to infer a scalar type from the flag, and ranking by a string is silently wrong for month names. `(user)`
2. **`is_time: false` on a calendar field: never the axis, still a date.** Weighed: candidacy only, a declared default naming it being honoured. Taken: no candidate, a declared default naming it refused at save with the query-time backstop, bucketing by a query still allowed. One axis rule for both halves of the flag; the break hits only a document that contradicts itself. `(user)`
3. **Typed `ai_context` only; a load no longer fills `meta["osi_ai_context"]`.** Weighed: keeping the `meta` copy beside the attribute. Taken: attribute only, with the `meta` key still read as input. Two representations would need a precedence rule in every writer. `(user)`
4. **Compact views show instructions only.** Weighed: instructions and synonyms; all three parts. Taken: instructions wherever a description shows, cut by `descriptions_max_chars`. Synonyms work through search; examples are the bulkiest part. `(user)`
5. **A model's instructions show once per response.** Weighed: on the model only; inherited on every view. Taken: once in `datasets_summary` per model, once on a single-dataset `inspect`, labelled with the model's name. `(user)`
6. **`Time` has the time role by Ossie's default and is never an axis, as today.** The axis rule's calendar types are `TEMPORAL_DATATYPES`. `(default)`
7. **The field attribute is Ossie-shaped: `dimension: {is_time}`.** Not a flat `is_time`. DEV-2695 makes Ossie's keys canonical on dataset input, so the Ossie spelling needs no later conversion. `(default)`
8. **`SLAYER` payloads keep their version-4 spelling.** Inside a payload, an embedded field's, metric's or relationship's `ai_context` and `dimension.is_time` are written as `meta.osi_ai_context` and `meta.osi_is_time`, as version 4 holds them today, and read back into the attributes; the mapping lives at the payload encode/decode boundary. The format freeze leaves no other option: a typed key in the payload would be a new payload version. `(default)`
9. **The role follows a field through stages by the existing provenance.** `_source_field` (`slayer/engine/compile/stages.py`) already resolves a stage output that is one field, bare, renamed or under a time bucket, and carries `format` and `granularity` from it; `dimension` rides the same path. Without it the opt-out is lost one stage later. `(default)`
10. **Synonyms get a lexical field of their own, boosted.** The index schema gains `synonyms` (same analyser as `text`); the question is parsed against `["text", "synonyms"]` with `field_boosts` on `synonyms` (tantivy-py `Index.parse_query(query, default_field_names, field_boosts)`). A string `ai_context` and a relationship's lines are text only. The boost is one named constant; its value is set by the ranking tests. `(default)`
11. **No arc42 edit.** `(default)`
12. **`null` clears.** `edit_dataset`'s dataset-level `ai_context` uses the unset sentinel `meta` and `query_variables` use; in a field, metric or relationship entry an explicit `null` key clears and an absent key keeps. `(codex)`
13. **`edit_semantic_model` clears a model's `ai_context` on `null`.** Today the tool reads `null` as omitted although storage supports clearing (`UNSET`). An extension beyond the issue's wording, approved: every level clears the same way. `(user)`
14. **Relationship rows carry the declared relationship's `ai_context`.** Full `inspect` lists oriented hops, inherited and reverse-oriented ones included; each row shows the `ai_context` of the relationship it derives from, in markdown and JSON. `(codex)`
15. **`datasets_summary` is given the models.** The renderer receives datasets and metrics only, so the caller passes each model's name, description and `ai_context`; JSON key `semantic_models`. `(codex)`
16. **The lexical query API carries the fields and boosts.** `search_index` takes them, and both kind-filtered `TantivyRetriever` calls pass them; tests cover ranking and non-leak. `(codex)`
17. **Acceptance covers every level and surface.** String and structured forms at each level, examples, model instructions in the summary, model-scoped metric `inspect`, edit and clear per entity kind, the YAML and SQLite storage round trip, and the legacy `osi_*` input. `(codex)`
18. **Keep the `meta["osi_ai_context"]` copy as a read-only view.** `rejected (codex)`: decision 3 replaces the spec requirement Codex cites.
19. **Make `Time` an axis.** `rejected (codex)`: the premise is wrong; `TEMPORAL_DATATYPES` excludes `Time`, and the time-spine spec's "type `time`" is the earlier name of a timestamp.

## Risks / Trade-offs

- [A reader of `dataset.meta["osi_ai_context"]` finds nothing] → upgrade note; the attribute holds the same value in the same shape.
- [A stored dataset with `is_time: false` and a `default_time_dimension` on one field stops saving, and its spine queries fail] → the typed error names both settings; upgrade note.
- [A `SLAYER`-held entity's values live under `meta` keys on disk while memory holds attributes] → one mapping at the payload boundary, covered by a round-trip test on a `SLAYER`-only field, metric and relationship, and by the format-freeze corpus.
- [The `_BUILT` and decomposition memos key on document content] → the attributes derive from that content only, so the keys stay valid.
- [A synonym boost can over-rank an entity whose synonym is a common word] → the boost is one constant, pinned by the ranking and non-leak tests.
- [Existing tests assert `meta["osi_ai_context"]` or the one-line `AI context:` rendering] → they pin the retired shape; aligning them needs the user's approval per file (tasks 1.1).
