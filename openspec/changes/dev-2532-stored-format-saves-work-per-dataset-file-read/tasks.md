## 1. Tests first (pr-tests)

Counting tests spy on the work removed (file or row reads, `parse_document_text`, `semantic_models._dataset`
builds, validity pieces evaluated, dumps), never on timing; each must fail on the base branch unless marked "guard".
Both backends wherever a store is involved. DEV-2526's tests counting `build_index` or keying the index on the whole
folder (its tasks 1.7, 1.8, 1.14) may contradict D3/D16: list each one that does and ask the user to approve
aligning it before changing it.

- [x] 1.1 Saving an existing dataset stored in its own file, relationships unchanged, gives equal counts at 1 and 80
      datasets: one read, one write (its own file), one parse, one decomposition, only its own validity pieces
- [x] 1.2 Adding a dataset gives equal counts at 1 and 80, plus one model-document write and no re-parse of it
- [x] 1.3 `get_dataset` on an unchanged folder reads and parses no file, at 1 and at 80 datasets
- [x] 1.4 Spec "Reads see every outside change": edit, add and delete outside SLayer; racy same-size YAML rewrite
      keeping the mtime; raw-SQL update, insert, delete and `data_source` move on SQLite; a second storage instance's
      write caught under the lock (no lost update); a change between sweep and read; rapid delete and recreate;
      rename (D4, D6, D23)
- [x] 1.5 SQLite migration (D22): a store populated before this change opens, gains revisions for every row and its
      triggers once (re-opening is idempotent), and sees a later raw-SQL change (guard for the backfill)
- [x] 1.6 Validity composition (D19): the composed `ossie_validity_errors` equals the base-branch output, list and
      order, over the format-freeze corpus, the Ossie corpus and seeded mutations (shape, schema plus extension
      errors, reorder-only edits) (guard)
- [x] 1.7 Per-dataset decomposition memo (D3): adding an unrelated dataset decomposes no existing dataset again;
      seeded edit sequences over the corpora give the same `DocumentIndex` as a cache-less build (guard for the
      latter)
- [x] 1.8 2.0 standalone dependency record (D25): a qualified-stage rewrite is redone after its legacy peer is added,
      edited, deleted or renamed, on both backends, an unreadable legacy row included
- [x] 1.9 Cross-model case twins (D26, guard): `Foo` and `foo` claimed by different models (readable, failed,
      standalone, duplicate) load as on the base branch
- [x] 1.10 Shared pieces (guard): after saves, moves, `settle_crossing` and mutation of handed-out datasets, every
      shared piece equals a fresh decomposition
- [x] 1.11 Lazy admission (D9, D24): admission renders only the peers it reads; it equals eager admission over the
      corpus and interacting edits — name collisions, crossing relationships, transitive metric references,
      relocated and model-scoped metrics, query-backed datasets, unloadable peers (guard for the equality)
- [x] 1.12 Read-only peers (D8): a save deep-copies no peer
- [x] 1.13 libyaml dump (D1): equal to PyYAML's across the corpora; a lone surrogate falls back to PyYAML (guard)
- [x] 1.14 Spec "Saving many datasets equals saving them in turn": bulk vs sequential differential over stored texts,
      warnings (sequence and count) and failures — mid-batch validation failure, a dataset relating to a failed one,
      `stop_at_first_failure`, plan failure falling back (D18, D27)
- [x] 1.15 Combined-write failure injection (D18): before the journal (falls back), after it, mid-apply and before its
      deletion (all saved, none replayed, no repeated warning)
- [x] 1.16 Optimistic bulk validation (D21): a peer's fields, an owner or a relationship changed by another writer
      between the call and the lock is validated against
- [x] 1.17 Ingestion of 300 tables: one folder read per datasource, at most n plus a constant file reads, one
      model-document write; same stored texts as the sequential loop
- [x] 1.18 dbt import keeps failing fast (D15): datasets after the first failure are unsaved, printed lines in order;
      Cube import reports one `SAVE_FAILED` issue per failure
- [x] 1.19 Access filtering (D17): a non-bypass `save_datasets` equals its sequential `save_dataset` loop (hidden
      target, hidden relationship, access-tag edit, failure caused only by hidden content); a bypass one and
      `EngineView` reach the inner bulk save
- [x] 1.20 Cache thread safety (D28): concurrent reads and writes through SQLite worker threads give consistent
      results; an older read never overwrites a newer write's record
- [x] 1.21 Stored texts (guard): format-freeze corpus and golden texts byte-identical

## 2. Base

- [x] 2.1 Merge DEV-2526's branch (`origin/egor/dev-2526-cut-the-per-save-cost-of-the-ossie-stored`); if its write-path
      cuts (direct writes of SLayer's own canonical text, journal only where needed, one copy per hand-out, one
      validity computation per save) have not landed, STOP and ask the user; verify the DEV-2526 tests pass

## 3. Freshness (`yaml_storage.py`, `sqlite_storage.py`, `content_fingerprint.py`)

- [x] 3.1 YAML folder snapshot: stat sweep with `stat_key` and the racy-window rule, stable reads of changed files,
      snapshot retry on a change during assembly (D4, D23); verify 1.3 and 1.4 (YAML) pass
- [x] 3.2 SQLite revisions: `revision` column on `documents`, per-datasource counter table, triggers on `documents`,
      `semantic_models` and `models`, idempotent DDL and backfill at open (D5, D22); counter-gated sweep fetching
      changed rows only; verify 1.3, 1.4 (SQLite) and 1.5 pass
- [x] 3.3 Write-through records of our own writes and the repeated sweep under the write lock, lock-guarded with
      generation checks (D6, D28); verify 1.4 (second instance) and 1.20 pass

## 4. Per-file memo chain (`stored_layout.py`, `semantic_models.py`, `folder_documents.py`, `base.py`)

- [x] 4.1 File version → parse → dataset entries and model shell, content keys computed once per file version; the
      parse of our own written text recorded (D1, D3)
- [x] 4.2 `_dataset` memoised on entry content plus the model context it reads; cross-dataset steps over the
      memoised pieces; `DocumentIndex` assembled per folder version; verify 1.7, 1.9 and 1.10 pass
- [x] 4.3 The 2.0 standalone dependency record for the qualified-stage rewrite (D25); verify 1.8 passes
- [x] 4.4 Cached exact and case-folded name→owner map replacing `Workspace.dataset_names` / `owner` resolution
      (D16)

## 5. Validity (`core/ossie_validity.py`, `core/semantic_model.py`, `storage/document_mapping.py`)

- [x] 5.1 Split the schema check and `semantic_errors` into per-dataset, per-relationship, per-model-metric and name
      pieces with an ordered composition (D7, D19); verify 1.6 passes
- [x] 5.2 Per-piece memo; the writer's check evaluates only changed pieces against the memoised baseline; verify 1.1
      and 1.2 pass on their validity counts

## 6. Writes (`base.py`, `stored_layout.py`, `document_mapping.py`, `ossie_render.py`)

- [x] 6.1 Explicit dataset-file patch through the existing reference when membership and model-level content are
      unchanged; the model document written only when its own content changes; inline datasets keep model-file
      writes (D16, D20); verify 1.1 passes
- [x] 6.2 Canonical dump with libyaml's emitter, PyYAML fallback (D1); verify 1.2 and 1.13 pass
- [x] 6.3 Read-only shared peers for `validate_for_save`, `_guard_dependents`, `_check_case_collisions` and admission
      (D8); verify 1.12 passes
- [x] 6.4 Lazy peer graph in admission's renderer (D9, D24); verify 1.11 passes

## 7. Bulk save (`base.py`, `access_filtered.py`, `engine_view.py`)

- [x] 7.1 `StorageBackend.save_datasets` with `DatasetSaveFailure` and `stop_at_first_failure`; base implementation the
      sequential loop (D10, D15)
- [x] 7.2 Stored-format bulk save: per datasource, in-order validation and guards against folder version S plus the
      batch's earlier members, buffered warnings, per-item upgrade passes, one folder write, fallback only when nothing
      was written, version check under the lock (D18, D21, D27); verify 1.14–1.16 pass
- [x] 7.3 `AccessFilteredStorage` (non-bypass: its own sequential loop; bypass: forward) and `EngineView` forwarding
      (D17); verify 1.19 passes

## 8. Callers

- [x] 8.1 Ingestion's `_run_additive_pass` saves through `save_datasets`, mapping failures to `IngestionError`;
      verify 1.17 passes
- [x] 8.2 dbt import (`stop_at_first_failure=True`, raises the first failure) and Cube import (one `SAVE_FAILED` issue
      per failure) through `save_datasets`; verify 1.18 passes

## 9. Docs and gates

- [x] 9.1 `docs/configuration/storage.md`: one sentence on `save_datasets` (a loop by default; stored-format backends
      save in one transaction)
- [x] 9.2 Local test scope (`la-affected-tests`) green; 1.21 passes
- [x] 9.3 `ruff`, `basedpyright` (no new errors vs the baseline), `la-arch-check` green
- [x] 9.4 Record add-one at 1/10/80 and `get_dataset` on both backends, and ingesting 300 tables, in the PR
      description; if an add at 80 exceeds about 2× an add at 1, profile, then STOP and ask the user (D13)
