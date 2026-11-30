## Why

The stored format of DEV-2463 (PR #681) costs about 0.1 s per dataset save, against a few milliseconds before, and makes
the unit suite about a fifth slower than `main` (`tests/test_dev1958_golden_sql.py`: 20.9 s on `main`, 82.9 s on the
branch). Three costs dominate a save: the comment-preserving rewrite reloading with ruamel the text the previous save
wrote, a whole-document Ossie validity check per trial edit, and a deep copy of every cached decomposition read.

## What Changes

- Decompositions are shared read-only: the folder index and the writer's dataset reading use the cached decomposition
  without deep-copying it; a consumer that changes a dataset copies it first. The folder-index cache keys on an
  immutable snapshot of the folder state instead of re-serialising it.
- The comment-preserving rewrite keeps the ruamel tree of the text it wrote and reuses it for the next edit of exactly
  that text, skipping the load and the base dump.
- The dataset writer applies every trial edit, checks the result once against the document it was given, and falls
  back to today's entity-by-entity placement only when that check finds a new error.
- Placement no longer depends on edit order within a save: an entity valid in core in the written document is written
  in core (e.g. a field taking the name of a core metric the same save removes), as `models/semantic-model-documents`
  already specifies ("not valid Ossie core in its position"). No spec requirement changes.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None (`skip_specs: true`): no requirement changes; the only placement difference brings the writer in line with the
existing requirement.

## Impact

- `slayer/core/document_text.py` (tree reuse), `slayer/storage/document_mapping.py` (`_Writer`),
  `slayer/storage/semantic_models.py` (`decompose`, `build_index`), `slayer/storage/folder_documents.py` (`Reading`,
  `settle_crossing`, moves), `slayer/storage/base.py` (`_folder_index`, `_write_folder_dataset`).
- No API, surface, dependency or stored-format change. Goldens move only where edit order decided placement.
