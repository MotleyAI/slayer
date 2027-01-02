## Why

`tests/test_stored_per_file_cost.py::test_adding_a_dataset_costs_the_same_at_any_size[yaml]` fails now and then in CI
with `{'reads': 1} != {'reads': 2}` (DEV-2708): after a save, whether the YAML store's next load reads again a file
the save just wrote depends on the phase of the kernel's file-clock tick. The test counts work, so it is flaky with no
change in behaviour.

## What Changes

- The YAML store dates the version of a file it just wrote by the file's own change time, not by the wall clock read
  before the write. The next load then always reads a just-written file again, once, whatever the resolution of the
  file clock.
- One regression test: under a file clock that lags the wall clock, the load after a save reads exactly the files the
  save wrote.
- Behaviour with the production racy window (2 s) is unchanged: a just-written file was already never trusted before
  it was read again.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. `models/semantic-model-documents` already requires a storage to read again the documents "whose change since
then it cannot rule out"; the change makes the YAML store meet that independently of clock resolution. The change
sets `skip_specs: true`.

## Impact

- `slayer/storage/yaml_storage.py`: `YAMLStorage._record` and its caller `_write_folder`.
- `tests/test_stored_freshness.py`: one new test.
- No API, stored-format, documentation or architecture change.
