## Context

See proposal.md for the motivation. The facts that shape the approach:

- The corpus in `tests/fixtures/ossie_corpus/` is at upstream `c2980498` (2026-11-26). Upstream main has 16 commits since; the breaking ones are apache/ossie#794 (`cardinality`) and #817 (`nonportable_dialects`).
- SLayer 2.0.0 and 2.1.0 are released. They wrote the expression key `dialects` into stored semantic-model documents, standalone datasets (`SlayerModel` v32) and `SLAYER` payloads (`PAYLOAD_VERSION` 3). Ossie had no cardinality key, so they wrote a one-to-one as a plain relationship plus a `SLAYER` entry, flipped a one-to-many so `from` was the many side, and kept many-to-many and unset cardinalities in a `SLAYER` entry on a core relationship.
- Step direction is one function today, `ossie_from` (`slayer/core/ossie_steps.py`), which returns a single many side. Its callers are Layer 3 (`slayer/engine/ossie_l3.py::_steps`), native Ossie precedence (`relationship_walker.ossie_step`, `HopFilter.OSSIE`) and the exporter. A document relationship's stored `from` overrides it outright (`document_from`).
- The native validity check (`slayer/core/ossie_validity.py`) is a port of upstream `validation/validate.py`. It runs on sqlglot 30.17.x (the cap in `pyproject.toml`); the vendored validator declares `sqlglot>=30.29.0` and runs in its own `uv` environment in the differential tests. The two already agree across that gap.
- This change is based on DEV-2463's branch (PR #681, the Ossie stored format), not on `main`, so users migrate their stores once. That branch already moved every stored dataset into Ossie documents (a datasource model per datasource, split models of a model document plus dataset documents), bumped `PAYLOAD_VERSION` to 4 and declared the payload shape frozen; none of it is released. Its exporter logic lives in `slayer/storage/ossie_render.py`, shared by the exporter and the storage writer. The `importers` node (`slayer.osi`) has no arrow to `storage`.
- `slayer/ontology/schemas/` ships three upstream schemas the package needs at runtime; `tests/test_dev2474_document_text.py` pins them byte-equal to the corpus copies, and `--vendor` does not write them.

Principles that bind this change: `semantics.arc42.md` §4 Principle 4 (Ossie superset: an extension never changes the result of an Ossie-valid input; Ossie precedence), §2 Axiom 3 (bidirectional traversal); `python.storage.arc42.md` 3 and 3.1 (versioned persistence; a load never writes); `python.core.arc42.md` 8 (input refuses what it does not read); `python.importers.arc42.md` 1 (importers preserve meaning). No arc42 or model edit is part of this change.

## Goals / Non-Goals

**Goals:**

- One step-direction rule, read by every consumer, that returns the set of directions a relationship steps in.
- Cardinality has one home per relationship: the core `cardinality` key when Ossie can express it, the declaring dataset's `SLAYER` entry when it cannot.
- Every store written by 2.0 or 2.1 keeps loading with the meaning its author declared, except a document that upstream's tightened validator now rejects.
- The native validity check returns upstream's verdicts on the re-vendored corpus.

**Non-Goals:**

- Lifting the sqlglot cap (DEV-2468).
- A vendor-validator hook. Upstream's #838 and #849 change an opt-in `--vendor` CLI flag; SLayer has no such hook, so they arrive only through the harvested documents.
- Rewriting a stored expression that the tightened validator rejects.
- Editing a many-to-many or unset-cardinality relationship by name through `edit_semantic_model`. That tool edits Ossie relationships; these are edited through the dataset tools.
- A repository-wide tripwire on the literal `dialects`. Each reader gets a behavioural test instead.

## Decisions

Each entry gives the decision, the options weighed and who took it.

1. **The old `dialects` key is read on every surface, each in its own way.** Options: read it everywhere as `nonportable_dialects` (stored documents, datasets and payloads upgrade in memory with the upgrade warning and no deprecation, fresh input converts with a deprecation warning, `import-osi` converts with a report entry, both keys together refused), or refuse it in stored documents as `custom_extensions` is refused. Taken: read it everywhere. Released stores hold the key, so refusing it breaks working data. This is the first upgrade of an Ossie core key, and two requirements of `models/semantic-model-documents` gain a carve-out for it. **(user)**
2. **A released entry's one-to-one or one-to-many lifts into the core reading.** Options: a payload version 4 step reads it as the core cardinality, or old entries stay as they are and only new writes use the core key. Taken: lift. The entry existed only because Ossie lacked the key. Strict Layer 3 results for such a document can change (a one-to-one now also steps backwards). **(user)**
3. **Upstream's tightened validity applies at load and at save.** Options: a stored document holding a newly rejected construct is unloadable, or it loads with a warning and is refused at save. Taken: unloadable. No meaning-preserving conversion exists, and a tolerated tier would be an exception list kept by hand. **(user)**
4. **Reserved names are refused only as calls and as custom aggregation names.** Options: fix the existing refusal of a model-scoped metric named `agg` here, or make only `metric` legal. Taken: fix both; Ossie says reserving the function name does not prevent a metric from carrying it. **(user)**
5. **`--vendor` writes the three packaged schema copies.** An extension to the issue, approved. **(user)**
6. **The three BigQuery variance rows use `Approx`.** Approved in the issue on 2026-12-01. **(user)**
7. **Step directions follow Ossie Layer 3 §4 for every reader, native relationships included.** One rule: declaring→target for many-to-one and one-to-one, target→declaring for one-to-many and one-to-one, none for many-to-many, and for an unset cardinality towards each side whose keys are a declared key. **(default)** Ossie decides.
8. **Writes and exports keep the declared direction with the core key.** A one-to-many is no longer flipped. **(default)** Ossie states the key exists so converters keep a source tool's cardinality, and the declared direction is author content.
9. **`METRIC` follows the `AGG` pattern**, including the rename of a stored custom aggregation to `metric_aggregation` with its calls and the "target name taken" fallback. **(default)**
10. **No new key-coverage error.** Upstream's one-side key coverage is a warning; SLayer's relationship-safety finding already reports provability per orientation. **(default)**
11. **The alias-root and vendor-syntax rejections are mirrored natively**, with upstream's message wording. **(default)** `models/semantic-model-documents` requires equal verdicts.
12. **Rewriting rejected constructs on load was dropped.** Only some have a portable spelling, and re-rendering replaces the author's text. **(default)**
13. **No arc42 edit.** "A sole path of declared many-to-one steps" stays true: a step is to-one in its direction of travel. **(default)**
14. **Many-to-many and unset-cardinality relationships leave the core `relationships` list.** Ossie reads a core relationship without a key as many-to-one, and Principle 4 forbids a `SLAYER` entry from changing that reading. They live in the declaring dataset's `SLAYER` entry (a relationship between two models' datasets: decision 24). Keeping them in core was rejected as contradicting the principle. **(default)**
15. **Version-aware fingerprint matching.** Version 1–3 relationship entries match against the four-part fingerprint they were written with; only version 4 entries use the one that covers `cardinality`. **(codex)**
16. **The stored `from` is no longer a step override.** It is kept only so an unchanged relationship keeps its text; steps come from the declaring dataset and the cardinality. **(codex)**
17. **Relationships held in a dataset's `SLAYER` entry join the delete cascade**, and the requirement that an edited relationship lands at the document's top level is narrowed to relationships Ossie can express. Codex also suggested one relationship index covering `edit_semantic_model`; that part is a Non-Goal above. **(codex)**
18. **An ordinary save persists the upgraded form only of the entities it edits; `slayer storage upgrade` rewrites everything the upgrade changes** and recomputes fingerprints. This keeps "saves keep the document's text outside what was edited". **(codex)**
19. **Every `dialects` reader is listed in tasks.md, typed and raw-dict alike.** The suggested grep tripwire is `rejected (codex)`: it tests spelling, not behaviour.
20. **Mirroring vendor validators on embedded models is `rejected (codex)`.** SLayer has no vendor-validator hook and upstream's is an opt-in CLI flag; adding one is a new feature.
21. **Packaged schema copies are written only when vendoring into the default corpus**, and the rollback covers both roots. **(codex)**
22. **Custom granularity names keep refusing reserved names**, so `metric` is refused there as `agg` already is. A granularity is not an Ossie field, metric or column, so Ossie's "can still be named" sentence does not cover it. **(default)**

23. **Base on DEV-2463's branch and ship one migration.** The PR targets `egor/dev-2463-ossie-dataset-surface-storage-shape-what-is`, merged in with every conflict resolved. This change's payload edits fold into DEV-2463's version 4, and the version 1–3 → 4 decode step does both changes' work. `SlayerModel` v33, `SlayerQuery` v21 and `Memory` v16 stay this change's own. **(user)**
24. **Decision 14 holds under the stored format.** Within a model (the datasource model included), a relationship of unset or many-to-many cardinality is held in its declaring dataset's `SLAYER` entry. A relationship between datasets of two models is never Ossie core, so it stays in the `SLAYER` entry of the model holding its `from` dataset whatever its cardinality, as DEV-2463 specifies, and decision 14's concern does not arise there; DEV-2463's tests and per-file goldens that declared such relationships expecting them in core are aligned, and its "A 2.0 store upgrades" scenario is modified (a many-to-one relationship there, plus a scenario for an unset one). Writing the key-proven cardinality to core was rejected: it turns "unset" into a declared cardinality on the first save and breaks "An unset cardinality round-trips". **(user)**
25. **An export writes an unset cardinality as the one its keys prove,** as `importers/osi-export` › Relationships already says, so it imports back declared. Restoring "unset" from an entry over a core relationship would let a `SLAYER` entry change Ossie's reading (decision 14). **(default)**
26. **The format-freeze corpus is regenerated once, in this release's final form** (`tests/fixtures/format_freeze/build.py`, the expression key respelled), overriding its "never regenerate" rule this one time: nothing released holds the earlier freeze. **(user)**
27. **`dataset_refs` is purged, with every other compatibility path for a form only an unreleased branch wrote.** DEV-2538 kept reading it for stores DEV-2463's branch wrote before 30 November; no release and no Ossie version defines it. After the purge it is an unknown key like any other. The search found no other branch-only form: DEV-2532's SQLite revision triggers (D22) apply to released stores too, and DEV-2526's decisions are runtime indexing. **(user)**
28. **Earlier stored forms are one closed list, not per-key exceptions.** `models/stored-upgrade` › Stored documents in an earlier form SLayer wrote upgrade lists every earlier form that changes how a document's Ossie core content reads (an expression's `dialects`, a version 1–3 relationship entry); the requirements that refuse unknown keys or confine migrations to `SLAYER` payloads reference it once. A form is recognised by content because Ossie's `version` did not change. A payload's own version steps (v1 vocabulary, v1–2 field `sql`, v3 without `source_kind`) stay governed by payload versioning and read silently, as before. **(user)**
29. **The spec reconciliation with DEV-2463 keeps DEV-2463's wording.** Each requirement both changes modify (`semantic-model-documents`: "Only Ossie's current document shape is accepted natively", "Ossie's version and SLayer's stored version never collide", "Dataset tools edit a document's datasets through the document"; `stored-format`: "The datasource model holds every dataset not in a named document", "Each Ossie construct is stored as Ossie defines it") takes DEV-2463's text with this change's additions folded in and every DEV-2463 scenario kept. **(user)**
30. **Import-osi reaches the document upgrade through the storage backend** (`StorageBackend.respelled_document`), since `importers` may not import `storage`. **(default)**
31. **A `METRIC(…)` call is refused in `parse_expr`, from the parsed call spans,** not in the parse ladder: `call_spans` parses the whole text, and a refusal inside the ladder would hide the calls the v33 migration must rename. **(default)**
32. **A granularity named `metric` renames through the library-collision upgrade at its own gate** (v33 / v21 / v16), above every earlier gate, as the gate rule requires. **(default)**
33. **The canonical writer respells `x::type` as `CAST(x AS type)`,** keeping the type as written and every other byte, under the same parse-equality guard as the `INTERVAL` rewrite, so a Mode-B `::` saved into a document stays portable `sql` ("Portable SQL SLayer writes is valid OSSIE_SQL_2026"). **(default)**

How the pieces fit:

- **Step rule.** `ossie_from` is replaced by a function returning the step directions of a relationship from its declaring dataset, target, cardinality and key proofs. Layer 3 emits one `_Step` per direction; `ossie_step` and the exporter read the same function. `DatasetRelationship._document_from` stops feeding it.
- **Document model.** `OssieRelationship` gains `cardinality` (PascalCase values, `None` when absent). `OssieExpression`, `ExpressionObject` and `OSIExpression` rename `dialects` to `nonportable_dialects`; the old key is accepted as input and marked deprecated through the existing removal marker. The attribute rename spans many files, so implementation follows the `trmv:rename-move` procedure.
- **Base.** The writer and loader are DEV-2463's (`document_mapping.py`, `semantic_models.py`, `stored_layout.py` workspaces, `ossie_render.py` for export and admission); every rule below applies to flat documents, split models and dataset documents alike. `_decomposed_data` (both load routes) runs the in-memory upgrade before validation; `_folder_index` and `_document_index` warn once per upgraded model; `slayer storage upgrade` persists a model through the backend (`store_upgraded_model`: the folder workspace, else a text patch), refusing on a concurrent change.
- **Writer.** `_core_relationship` writes the declared direction and the key, skips many-to-many and unset (they go to `slayer_relationships`), and leaves a held entity's text alone when the relationship is unchanged. The upgrade path rewrites independently of that change detection.
- **Loader.** `restored_relationship` maps the core key to the native cardinality. Payload decode gains a version 3→4 step for relationship entries (lift or relocate) and for embedded expressions (key rename).
- **Migrations.** `SlayerModel` v32→v33 renames the expression key and a `metric` aggregation; `SlayerQuery` and `Memory` get the matching call rewrite, as `ossie_alignment_migration.py` did for `agg`.
- **Validity.** `parse_ossie_sql` rejects an alias root in every dialect; `portable_construct_problem` gains the token and node checks upstream added.

## Risks / Trade-offs

- [Native query results move: a native one-to-one now steps both ways under Ossie precedence, so a route or anchor that was a sole Ossie path can become one of two] → Tests pin a one-to-one in both orientations under native precedence; goldens that move are re-blessed only after each change is explained by the new rule.
- [Strict Layer 3 results change for a released document with a one-to-one entry, or one routing through a many-to-many or unset relationship] → Called out as breaking in the proposal and the upgrade guide; `models/stored-upgrade` scenarios pin the new readings.
- [A released document holding `::` or another newly rejected construct stops loading] → The error names the document, the expression, the construct and upstream's hint; only that document is affected. Documented in the upgrade guide.
- [The native port must reach upstream's verdicts on sqlglot 30.17.x] → The new checks use token types and node classes expected in 30.17 (`DCOLON`, `L_BRACKET`, `L_BRACE`, `Placeholder`, `Parameter`, `Escape`, `Star`). If one construct cannot be detected under the cap, stop and ask; a cap change belongs to DEV-2468.
- [Upstream moves again before the compliance dispatch] → The dispatch with `corpus: upstream` reads upstream main at run time; a further drift is a new finding, not part of this change.
- [A development store written by DEV-2463's branch before 30 November holds `dataset_refs` and stops loading] → No release wrote it (decision 27); the error names the key.
- [Existing tests pin the retired behaviour] → The tests stage asks for approval file by file for anything beyond a mechanical respelling of the `dialects` key; known pins are listed in tasks.md.

## Migration Plan

- Loads upgrade in memory and never write: the `dialects` key, a `metric` aggregation and its calls, and released relationship entries.
- A load that the upgrade would change warns once per document, naming `slayer storage upgrade`.
- `slayer storage upgrade` persists the new form; an ordinary save persists it only for the entities it edits.
- Users run one migration: DEV-2463's stored-format upgrade and this change's upgrade ship together, and `docs/upgrading/stored-format.md` is the one upgrade page.
- Rollback: a store upgraded by this release holds `nonportable_dialects` and core `cardinality` keys that 2.1 refuses as unknown keys. Users who may roll back should not run `slayer storage upgrade` first; the upgrade guide says so.
