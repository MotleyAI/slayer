## Why

DEV-2463 stores each semantic model as a model document plus dataset documents, in the layout of apache/ossie PR 827. Upstream has since changed how a model document references its dataset documents (commit `30410ff3d`, head `724d6f5a9`): a reference is an entry of `datasets`, resolved in that entry's place, and no longer an entry of a separate `dataset_refs` list. The stored format must follow before DEV-2463 merges to `main`, otherwise stores written in the old shape need a second migration, which DEV-2452 rules out.

## What Changes

- **BREAKING (stored format, unreleased):** a stored model document writes each dataset reference `{name, iri}` as an entry of `datasets`, mixed with inline datasets. SLayer never writes `dataset_refs`.
- A reference resolves in its entry's place, so a dataset keeps its position in `datasets` across saves, moves and upgrades. A dataset added or moved into a model is appended.
- A reference holds exactly `name` and `iri`, both required, as upstream's schema defines it.
- A stored model document in the `dataset_refs` shape (written by DEV-2463's branch before this change) still loads, silently, and is written in the new shape by the next save that writes it. A text handed to SLayer with a `dataset_refs` key is refused.
- The access-filtered view, the exporter's verbatim rule and the 2.0 upgrade follow the new shape.
- PR 827's `ossie-split-model-schema.json` and `ossie-dataset-schema.json` are vendored at `724d6f5a9`, and every stored model and dataset document is validated against them.
- The format-freeze corpus is regenerated once, in the new shape.
- Docs: `docs/concepts/semantic-models.md`, `docs/configuration/storage.md`, `docs/upgrading/stored-format.md`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/stored-format`: references are `datasets` entries resolved in place; position is kept; the old shape still reads; stored documents pass PR 827's schemas.
- `models/semantic-model-documents`: the accepted split shape, and the refusal of a text carrying `dataset_refs`.
- `models/stored-upgrade`: an adopted 2.0 document gains reference entries in `datasets`.

## Impact

- Code: `slayer/storage/stored_layout.py`, `folder_documents.py`, `base.py`, `access_filtered.py`, `upgrade.py`; `slayer/osi/exporter.py`.
- Tests: `tests/test_stored_format_*.py`, `tests/_stored_format_fixtures.py`, `tests/test_format_freeze_corpus.py`, `tests/fixtures/format_freeze/` (regenerated), new `tests/fixtures/ossie_pr827/`.
- Docs: the three pages above.
- Base: the PR targets `egor/dev-2463-ossie-dataset-surface-storage-shape-what-is` and merges there before PR #681 merges to `main`.
