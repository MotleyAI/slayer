## 1. Test

- [ ] 1.1 Add one YAML-only test to `tests/test_stored_freshness.py`: patch `yaml_storage.stat_key` so every stamp's
  mtime and ctime are one second behind `content_fingerprint.stat_key`'s, build a `linked_store`, warm it with a
  `get_dataset`, start `counting` (racy window 0), `get_dataset` once more, reset the work, `save_dataset` a new
  dataset related to the last one, then `get_dataset` it. Assert the reads counted are exactly the datasource model
  document and the new dataset document, each once. Verify it fails on the unfixed store (no read is counted).

## 2. Implementation

- [ ] 2.1 In `YAMLStorage._record` (`slayer/storage/yaml_storage.py`), date each written file's `FileVersion` by the
  ctime of its stamp (`read_at_ns=stamp[3]`); drop the `started` parameter and the `started` local in
  `_write_folder`. Verify the test of 1.1 passes.
- [ ] 2.2 Verify the local test scope passes (`la-affected-tests --base main`, which includes
  `tests/test_stored_per_file_cost.py`, `tests/test_stored_freshness.py` and `tests/test_save_datasets.py`), and that
  `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` and `poetry run la-arch-check` are clean.
