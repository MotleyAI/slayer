## Why

The stored format keeps one file per dataset, but every save and load still works on the whole datasource model:
it reads every file, re-resolves and re-decomposes the whole model, and checks Ossie validity on the whole
document. Adding one dataset to a datasource of 80 costs 450 ms against 21 ms for one dataset, `get_dataset` grows
from 0.9 ms to 21 ms, and ingesting many tables is quadratic.

## What Changes

- Saves and loads work per stored file: each file's parse, each dataset's decomposition and each piece of the Ossie
  validity check are cached by content, and a model is assembled from those pieces. Saving an existing dataset
  stored in its own file reads and writes only that file; the model document is written only when its own content
  changes.
- Cached state stays current without re-reading: YAML stores sweep file stats, SQLite stores read a per-datasource
  revision that triggers keep. Only changed files are read, and a change made outside SLayer is seen by the next
  read on both backends.
- New `StorageBackend.save_datasets`: saves many datasets as one folder transaction per datasource, with the same
  stored texts, warnings and failures as saving them one by one. Ingestion and the dbt and Cube imports use it.
- The Ossie validity check is split into per-dataset, per-relationship, per-model-metric and name pieces whose
  ordered composition is today's check; its output is unchanged.
- SLayer's own canonical text is dumped with libyaml's emitter where it can encode the text, with identical bytes.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/semantic-model-documents`: reads see every outside change to the stored documents; saving many datasets
  equals saving them in turn.

## Impact

- `slayer/storage/` (`base.py`, `folder_documents.py`, `stored_layout.py`, `semantic_models.py`,
  `document_mapping.py`, `ossie_render.py`, `yaml_storage.py`, `sqlite_storage.py`, `access_filtered.py`,
  `engine_view.py`), `slayer/core/ossie_validity.py`, `slayer/core/semantic_model.py`.
- Callers: `slayer/live_schema/ingestion.py`, `slayer/cli.py` (dbt and Cube imports).
- SQLite schema: a `revision` column on the unreleased `documents` table, a revision table and triggers.
- Docs: `docs/configuration/storage.md`.
