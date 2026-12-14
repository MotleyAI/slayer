## Context

See proposal.md › Why. The branch is cut from the DEV-2635 tip (PR 762, based on DEV-2463 / PR 681) with `origin/main` merged. Causes of the five failures, by reproduction:

- `test_a_document_that_fails_to_load` writes the retired `store/models/<ds>/<name>.yaml`. Under the stored format a dataset document that does not read makes its whole model document unloadable (`models/stored-format` › A model that does not resolve is isolated), so in the fixture, where `returns` sits in the datasource model `shop`, `orders` and `customers` vanish too; `load_stored` (`slayer/graphql/schema.py`) then lists `{dataset: "shop", kind: "dataset"}`, because it maps every `StoredDocumentLoadError` to a dataset entry named `error.name`, whatever its `kind` (`dataset`, `semantic_model`, `relationship`, `metric`). `main` has the same mapping for 2.0 semantic-model documents.
- `test_the_snapshot_answers_no_read_with_an_empty_default`: `StoredSnapshot` does not override `_folder_data_sources`, `_write_pending`, `ignored_entities` (added by DEV-2463 with silent defaults).
- `test_allowed_aggregations_choose_the_functions_of_a_field`, `test_custom_aggregations_follow_the_gates`: `_dataset` (`slayer/storage/semantic_models.py`) constructs a validated `SlayerDataset` from core plus field `SLAYER` entries (which restore `allowed_aggregations`), before `apply_dataset_entry` (`slayer/storage/document_extensions.py`) adds the dataset entry's `aggregations` by an unvalidated `model_copy`: the `allowed_aggregations` check refuses `geomean`, and the final form is never validated.
- `test_the_lookup_is_built_once_per_bind`: not the custom-aggregation cause. The test patches before the store is built; the stored format adds a save-time admission bind (`ossie_render.admission`) and a first-decomposition bind (`restore_metrics`) of `orders`' saved metric. Each bind builds the lookup once (save 1, first execute 2, later executes 1).

Principles: system §3.5 async-first, §3.6 Pydantic only, §3.14 carriers hold / only input is validated (a stored document being loaded is input); storage §3.3.1 a load never writes. No harness edits; no new capability, so no spec-mapping change.

## Goals / Non-Goals

**Goals:** the five tests pass; `_meta` lists every load error by its kind; a stored dataset is validated exactly once, in its loaded form.

**Non-Goals:** revisiting that one unreadable dataset document fails its whole model (`models/stored-format`, DEV-2463's ruling); merging PR 762 / PR 681 and the full-tier run on PR 681 (issue steps 4–6, done by the user after this PR merges); the extra save-time and load-time binds of saved metrics (each builds its lookup once).

## Decisions

1. **How `_meta` lists a failed semantic model document** — options: (A) one `dataset` entry per dataset the model lists, `detail` naming the model, falling back to one `semantic_model` entry when the listed datasets cannot be read; (B) one `semantic_model` entry per failed model. Taken: A — `_meta` explains what is missing from the GraphQL schema, whose unit is the dataset; the existing scenario holds as written; the new kind is needed only for an unreadable model. **(user)**
2. **Relationship and model-scoped metric load errors** — options: list by their kind in this change; or narrow to decision 1 and track the rest in a new issue. Taken: by kind here (relationship: `{dataset: <holder>, member: <relationship name, else its target>, kind: relationship}`; model-scoped metric: `{dataset: null, member: <metric>, kind: metric}`) — same bug class, same mapping function. **(user)**
3. **Align `tests/gql/test_live_schema.py::test_a_document_that_fails_to_load`**: after `_with_returns`, `create_semantic_model(data_source="shop", name="refunds", datasets=["returns"])` (the dataset keeps `returns.dataset.yaml`; `shop` then lists only `customers`, `orders`), then write the broken YAML to `store/semantic_models/shop/returns.dataset.yaml`; assertions unchanged. **(user)**
4. **Align `tests/test_aggregation_eligibility.py::test_the_lookup_is_built_once_per_bind`**: build the store with `build_shop(tmp_path)` and `load_datasets` once before the `monkeypatch.setattr(AggregationEligibility, "of", …)`; then create the engine and run the same dry run; still assert `built == ["orders"]`. **(user)**
5. **Structural fix for the custom-aggregation failure**: the reader assembles the dataset's whole loaded form (core + field entries + dataset entry) and validates it once through a validating construction, never `model_copy(update=…)` for entry content; load-time state (`extension_notes`, `load_warning`, `meta`, stage versions, `semantic_model`) is carried into that construction, not lost. Chosen over relaxing the one check, which would leave every other cross-member validator reading an intermediate form. **(default)**
6. **Snapshot overrides**: `_folder_data_sources` → `[]` (its datasets are held decomposed, as `_document_data_sources` says); `_write_pending` and `_complete_pending` → refuse as writes; `ignored_entities` → refuse as not held (only MCP describe reads it, never a schema build). **(default)**
7. **A semantic model declared by several files** lists the union of the datasets every declaring file lists. **(default)**
8. **The load error carries the facts**: `StoredDocumentLoadError` gains the dataset names a `semantic_model` error's document lists (empty when they cannot be read) and the holding dataset of a `relationship` error, set where each error is raised (`_resolved_documents`, `build_index`, `_admit_dataset`, `_document_index` in `base.py` / `semantic_models.py`) and kept by `AccessFilteredStorage`'s rebuilt errors; GraphQL reads those fields, never `error.name`'s spelling. **(codex)**
9. **`SkipKind`** (`slayer/graphql/names.py`) and the `_MetaSkipped` field descriptions (`slayer/graphql/types.py`) gain `semantic_model`. **(codex)**
10. **Identical `_meta.skipped` entries are listed once** (a quarantined name with two identical spellings, a dataset failure also implied by its model's); order otherwise as today. **(codex)**
11. **One focused test per failure kind** and per new scenario, including the clash union and the invalid-loaded-form case. **(codex)**
12. **PR base** is the DEV-2635 branch (issue merge sequence); merge commits only. **(default)**
13. **`origin/main` (PR #763) merged at task start**, clean. **(default)**

## Risks / Trade-offs

- [Validating the loaded form refuses a hand-edited document that loaded before because its entry content bypassed validation] → that content was never valid; the document now fails to load per `models/document-isolation`, naming the cause. The full tier shows whether any committed fixture relied on it.
- [An access-filtered store rebuilds load errors and drops the new fields] → decision 8 covers `access_filtered.py`; a test over the filtered store pins it.
