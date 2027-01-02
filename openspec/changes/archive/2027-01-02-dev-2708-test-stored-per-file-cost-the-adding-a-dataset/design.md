## Context

See proposal.md for the motivation.

`YAMLStorage._write_folder` reads `started = time.time_ns()` before it writes, and `_record` stores each written file
as `FileVersion(text, stamp=stat_key(path), read_at_ns=started)`. `_current_version` trusts a held version iff
`stamp == held.stamp and stamp[3] < held.read_at_ns - content_fingerprint.RACY_NS`, where `stamp[3]` is the file's
`st_ctime_ns`.

- **Symptom**: the load after a save reads 0, 1 or 2 of the two files the save wrote.
- **Structural cause**: the check compares two clocks. `started` is Python's wall clock; the ctime is the kernel's
  file clock, which can lag the wall clock by up to one tick. A file written in the tick of `started` has
  `ctime < started`.
- **Why only tests see it**: the production window `RACY_NS` (2 s) is far wider than a tick, so a just-written file is
  never trusted. The `counting` fixture (`tests/_per_file_fixtures.py`) sets `RACY_NS` to 0, and the tick phase then
  decides.
- **Why it passes locally**: a kernel with fine-grained file timestamps gives `ctime >= started` every time (2 reads).

Probe (file timestamps floored to 4 ms ticks, 40 runs of `_add_cost` per store size): reads of 0, 1 and 2 before the
fix (store of 1: 25, 14, 1 runs; store of 80: 21, 17, 2 runs), 2 reads in all 40 runs with the fix, and 2 reads in
all runs on the real clock before and after. With the fix, `tests/test_stored_per_file_cost.py`,
`tests/test_stored_freshness.py` and `tests/test_save_datasets.py` pass under the coarse clock.

Principles that apply: storage §3.1 (a load never writes) — untouched; system §3.5 (async-first) and §3.6 (Pydantic) —
unaffected. No arc42 or model edit.

## Goals / Non-Goals

**Goals:**

- The load after a save reads again exactly the files the save wrote, on any file-clock resolution and for any
  `RACY_NS >= 0`.
- A regression test that fails every time without the fix.

**Non-Goals:**

- Changing what the store does under the production window.
- Changing the `counting` fixture or any existing test.
- Changing `_stable_read` or `content_fingerprint._current`: they compare the wall clock read before a read with the
  ctime of a file written earlier, which is ordered on every clock.

## Decisions

1. **Fix in the store, not by loosening the test** `(default)`. Options: make the read count independent of timing, or
   compare reads as "at most" per store size (both named in the issue). Taken: the store fix. Loosening gives up the
   exact equality across sizes and leaves every other user of `counting` dependent on the tick; the store fix changes
   nothing under the production window.
2. **A written file's version is dated by the file's change time** `(default)`: `read_at_ns=stamp[3]` in `_record`.
   `ctime < ctime - RACY_NS` is false for every `RACY_NS >= 0`, so the file is read again once by the next load, whose
   read records an ordinary version. `started` and the `started` parameter of `_record` go. Options weighed: dating
   the version by the wall clock after the write — trusts the store's own write at once and weakens the protection
   against an outside rewrite in the same tick; a negative window in the fixture — trusts outside edits in the same
   tick in the freshness tests.
3. **The regression test uses a lagging file clock, not a coarse one** `(default)`. A coarse clock fails only by
   chance per run; a file clock one second behind the wall clock fails every time without the fix.
4. **No spec delta** `(default)`: specified behaviour does not change (`skip_specs: true`).
5. **Codex review of the plan: no findings** `(codex)`.

## Risks / Trade-offs

- [A clock step backwards between a write and the next load] → no worse than today: the written file is untrusted
  either way, and the version the re-read records follows the existing rule.
