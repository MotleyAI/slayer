## 1. Tests first (pr-tests)

Counting tests spy on the work removed (ruamel `YAML.load`, `Decomposition.model_copy(deep=True)`,
`ossie_validity_errors`, `build_index`), never on timing. Each must fail on the base branch unless marked "guard".

- [x] 1.1 Tree reuse: re-editing a text a YAML `edit_text` wrote does no ruamel load; verify it fails on the base branch
- [x] 1.2 Tree reuse miss paths (D15): indent mismatch, JSON text, single use (a second edit of the same text loads),
      eviction, a spliced result (not cached), a merge-bearing tree (not cached), a key dropped then added again —
      each gives output equal to a cache-less edit
- [x] 1.3 Tree reuse differential (D5): seeded edit sequences over the `tests/fixtures/format_freeze` documents and a
      commented document give identical text with reuse and with a fresh load each time
- [x] 1.4 Tree cache thread safety (D8): two threads editing the same cached text differently both get correct results
- [x] 1.5 Shared decompositions: a dataset save deep-copies no decomposition; verify it fails on the base branch
- [x] 1.6 Shared-decomposition guard (D12): after saves, `settle_crossing`, moves and mutation of handed-out datasets,
      the cached decomposition equals a fresh `_decomposed` run
- [x] 1.7 Folder-index key (D13): the index rebuilds after a text change, a deletion, a standalone row and a datasource
      granularity change, and the cache-hit path calls no `Folder.model_dump_json`; verify the latter fails on the base
      branch
- [x] 1.8 One build per folder state (guard, D14): a save across all its phases does one `build_index`; re-reading an
      unchanged state adds none
- [x] 1.9 One validity check per writer run: a clean save of a dataset with several fields, metrics, keys and
      relationships runs `ossie_validity_errors` at most twice per writer run (baseline + result); verify it fails on
      the base branch
- [x] 1.10 Rename case (D1): a save replacing core metric `x` by field `x` writes the field in core; verify it fails on
      the base branch
- [x] 1.11 Fallback (D9): several successful optimistic edits then a relationship that adds an error give the whole
      output of the per-entity writer
- [x] 1.12 Optimistic vs per-entity differential (D11): over the format-freeze corpus and interacting edits (rename, key
      on a just-added field, relationship to a just-added key), the loaded `SlayerDataset` is equal in both modes
- [x] 1.13 Validity baseline cache (D10): concurrent hits return the same `frozenset`; a document checked by one save
      is a cache hit for the next
- [x] 1.14 Peer edit (D16): an index that rewrote a pre-qualification stage rebuilds after its 2.0 standalone peer
      is edited in place (a bare filter name then reads the new field, not the stage alias); a hit on an index that
      rewrote none reads no standalone dataset; verify the former fails on the base branch
- [x] 1.15 One upgrade per save (D17): a save beside a 2.0 standalone peer upgrades that peer once; verify it fails on
      the base branch
- [ ] 1.16 Direct write (D18): a save into SLayer-written text does no ruamel load; over the format-freeze corpus,
      seeded edits and ambiguous scalars its text reads back as the wanted data and differs from the merge path's only
      on lines the edit changed; text another tool wrote still goes through the merge
- [ ] 1.17 Journal (D19): an add records no journal; a move and a delete still do; an add stopped after its dataset
      document loads as the new scenario states
- [ ] 1.18 One copy per hand-out (D21) and one validity computation per save (D22), each counted
- [ ] 1.19 Replay guard (D23): a sample of saves replayed and run for real give equal files, warnings, raised error
      and warned-once set; a test using `monkeypatch` never replays

## 2. Tree reuse (`core/document_text.py`)

- [x] 2.1 Bounded, lock-guarded cache text → (indent guess, tree), filled by `edit_text`'s YAML branch when its result
      is the tree's own dump, taken by the next `edit_text` of that text when the indent guess matches (skip load and
      base dump); JSON branch, `_item_spans` and recursion fallbacks untouched; verify 1.1–1.4 pass

## 3. Shared decompositions (`storage/semantic_models.py`, `storage/folder_documents.py`, `storage/base.py`)

- [x] 3.1 A non-copying read of the cached decomposition for `build_index` and `Reading.datasets`; `decompose` keeps its
      copying contract; verify 1.5 passes
- [x] 3.2 Copy-on-write at every mutation site (`_admit_dataset`, `settle_crossing`, `_restore_relationships`,
      `_write_folder_dataset`, any consumer of `index.datasets` / `stored_metrics` found mutating); verify 1.6 passes
- [x] 3.3 `_folder_index` keyed by an immutable snapshot tuple (D13); verify 1.7 and 1.8 pass
- [x] 3.4 The folder-index cache entry keeps the raw stored dicts of the standalone peers the stage rewrite read; a
      hit re-reads and compares them (D16); verify 1.14 passes

## 4. One validity check per writer run (`storage/document_mapping.py`)

- [x] 4.1 Optimistic `_Writer` mode: trial edits applied unchecked (relationships take their first shape), one check of
      the result against the input document's errors; verify 1.9 and 1.10 pass
- [x] 4.2 Fallback: a fresh `_Writer` from the untouched constructor inputs in per-entity mode when the result adds an
      error; verify 1.11 and 1.12 pass
- [x] 4.3 Bounded, lock-guarded content-keyed `frozenset` cache of validity errors for the baseline; verify 1.13 passes
- [x] 4.4 `save_dataset` runs inside one `one_upgrade_pass()` (D17); verify 1.15 passes

## 6. Write proportional to the change (`core/document_text.py`, `storage/stored_layout.py`, `storage/yaml_storage.py`, `storage/base.py`, `storage/document_mapping.py`)

- [ ] 6.1 Direct canonical write (D18); verify 1.16 passes
- [ ] 6.2 Journal only where ordering cannot make the write safe (D19); verify 1.17 passes
- [ ] 6.3 JSON parse of a resolved model (D20), one copy per hand-out (D21), one validity computation per save
      (D22); verify 1.18 passes

## 7. Replayed saves in tests (`tests/`)

- [ ] 7.1 The replay plugin, registered in `tests/conftest.py`, with the automatic opt-out (D23); verify 1.19 passes
- [ ] 7.2 Measure the share of save time replayed, and of what the opt-out excludes; report it to the user and stop
      for the call on converting opted-out tests

## 5. Gates and measurement

- [ ] 5.1 Local test scope (`la-affected-tests`) green; any golden re-blessed only where edit order decided placement,
      each named in the PR description
- [x] 5.2 `ruff`, `basedpyright` (no new errors vs the baseline), `la-arch-check` green
- [ ] 5.3 Measure CI unit time against `main` on the same files from the `shard-durations-*` artifacts and post it on
      the PR. If the gap exceeds 10%: profile the remaining save cost, then STOP and ask the user before any further
      cut (D3). Archive only after DEV-2463's change is archived (this change MODIFIES its `models/stored-format`).
