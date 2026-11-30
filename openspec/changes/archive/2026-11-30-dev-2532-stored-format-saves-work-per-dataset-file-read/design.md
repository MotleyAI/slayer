## Context

See proposal.md for motivation. Measured on the base branch (YAML, 9-field datasets each with a foreign-key
relationship; add one dataset / `get_dataset`): 21 / 0.9 ms at 1 dataset, 63 / 2.2 ms at 10, 450 / 21 ms at 80. At 80 a
save spends its time on whole-model work: re-decomposing the whole resolved model (a strict YAML re-parse of its JSON
text included), the ruamel rewrite of the model document, whole-document validity (10.5 ms warm), two deep copies of
every peer in `load_datasets`, and every file read on every index lookup. The model document at 80 datasets with
foreign keys is 44 KB: PyYAML dumps it in 25 ms and loads it in 70 ms, libyaml in 6 and 7 ms; libyaml's dump was
byte-identical to PyYAML's on 370 fixture and stored documents and fails on lone surrogates.

**Structural cause.** The whole datasource model is the unit of every cache and every computation, and every cache
is keyed by whole-model text, which every save changes. **Fix:** the stored file is the unit. Each file's parse, each
dataset entry's decomposition and each validity piece are memoised on content; loads and post-save reads assemble a
model from those pieces through one path, and each whole-model function is the composition of its parts, so the two
cannot disagree.

Principles that bind it (no arc42 or LikeC4 edit; new modules are leaves of `python.storage`): storage §3.1 (a load
never writes: every cache is in memory); system §3.5 (async-first), §3.6 (Pydantic, never dataclasses: cache entries
are tuples, frozensets or `BaseModel`s), §3.11 (fail at save time: a write still adds no Ossie validity error);
DEV-2526 D4/D12 copy-on-write (a shared object is never mutated; a consumer changing one copies it first).

Depends on DEV-2526's remaining write-path cuts (direct writes of SLayer's own canonical text, journal only where
needed, one copy per hand-out, one validity computation per save), which land on its branch.

## Goals / Non-Goals

**Goals:**
- A save of a dataset stored in its own file, and an add, cost the same work at 1 and 80 datasets apart from the
  model-document write (counted by tests: file reads, parses, decompositions, validity pieces).
- Ingestion and the dbt and Cube imports linear in the dataset count.
- No correctness change: stored texts, the format-freeze corpus and golden texts byte-identical; validity output
  unchanged in list and order.

**Non-Goals:**
- Datasets stored inline in a model document: editing one still rewrites its model file (D20).
- Quarantining case twins across models (rejected, D26).
- A bulk save for callers with access tags (D17).
- Text splicing of the model document (D1).

## Decisions

Decisions log; tags: `(user)` the user's choice, `(default)` an obvious default, `(codex)` a Codex finding folded in.

- **D1 — Model document on add** (user). Ossie keeps `dataset_refs` and every relationship in the model document,
  so it grows with the datasource. One canonical writer: SLayer's canonical text is dumped with libyaml's emitter,
  with pure PyYAML when libyaml cannot encode the text (lone surrogates) or is absent; the parse of the text we wrote
  is kept, so our own write is never re-parsed. Weighed: splicing appended entries into the model text (constant
  cost, but a second writer that must stay byte-equal to the dump, covering appends only). Taken: one writer.
- **D2 — Bulk save callers** (user). Ingestion and the dbt and Cube imports, each keeping its failure reporting:
  ingestion maps failures to `IngestionError`, the dbt import raises the first failure (D15), the Cube import adds
  one `SAVE_FAILED` issue per failure. Weighed: ingestion only. Taken: every bulk-shaped producer becomes linear.
  Other per-dataset save callers (demo enrichment, cardinality repair, API/MCP/client single saves) stay as they are.
- **D3 — Cache by content** (default). A content-addressed per-file memo chain read by loads and saves alike. Weighed:
  a write-through path patching the cached index after a save, falling back to a rebuild on an outside change (two
  paths that must agree).
- **D4 — YAML freshness** (default). Each read sweeps the folder's stats with `content_fingerprint`'s `stat_key` and
  racy-window rule, and reads only files whose stat changed or is racy.
- **D5 — SQLite freshness** (default). Triggers on `documents`, `semantic_models` and `models` stamp a per-row
  `revision` from a per-datasource counter; a read checks the counter, sweeps `(file_name, revision)` only when it
  moved, and fetches only changed rows. Triggers make a raw-SQL client's changes visible.
- **D6 — Own writes and other writers** (default). A save records the texts and stats or revisions it wrote; inside
  the write lock the sweep runs again, so another process's write is seen.
- **D7 — Validity split** (default). `semantic_errors` and the schema check split into per-dataset,
  per-relationship (keyed by the relationship and both ends' field names), per-model-metric (keyed by the metric and
  the names it reads) and global name-set pieces, memoised per piece; a save evaluates only pieces whose keys changed.
  Weighed: validating a neighbourhood sub-document with the whole-document check (needs a locality argument and a
  separate name check, and is O(n) on hub datasets).
- **D8 — Read-only peers** (default). `validate_for_save`, `_guard_dependents`, `_check_case_collisions` and admission
  read shared peers through a non-copying view, never `load_datasets` hand-outs.
- **D9 — Lazy admission** (default). Admission's renderer renders a peer on first access; cost follows the peers read.
- **D10 — Bulk save semantics** (default). `StorageBackend.save_datasets(datasets, *, failures=None,
  stop_at_first_failure=False) -> list[DatasetSaveFailure]` (`BaseModel`: name, data source, error). The base
  implementation is the sequential loop (custom backends); stored-format backends group by datasource. Results equal
  the sequential loop. Weighed: all-or-nothing (drops ingestion's per-dataset isolation: a regression).
- **D11 — DEV-2526 boundary** (user, issue comment). Its remaining write-path cuts land on its branch;
  implementation merges it first.
- **D12 — `origin/main` not merged** (default). The PR targets DEV-2526's branch; `main`'s new commits are planner
  work (DEV-2524).
- **D13 — Acceptance by counting** (default). Tests count work, never time; the PR records timings (add at 1/10/80
  and `get_dataset`, both backends; ingesting 300 tables). An add at 80 above about 2× an add at 1 → profile, then
  stop and ask before any further cut.
- **D14 — Memory** (default). One current version per file per storage instance; the content memos stay bounded LRUs.
- **D15 — dbt keeps failing fast** (codex). `stop_at_first_failure=True` commits only the datasets before the first
  failure and neither validates nor saves the rest; the dbt import raises that failure, its printed lines in order.
- **D16 — Explicit dataset-file patch** (codex). `Workspace.plan` scans every entry, parses every referenced file and
  rebuilds the reference list, and `Workspace.dataset_names` resolves every model. A save whose model-level content
  and membership are unchanged patches the dataset's own file through its existing reference; a cached exact and
  case-folded name→owner map replaces resolving every model for `known` and ownership.
- **D17 — Bulk save through access filtering** (user). A non-bypass `AccessFilteredStorage.save_datasets` loops over
  its own `save_dataset` (view validation, restored hidden relationships, full-store validation, error translation
  and broken-dependent checks unchanged); a bypass one and `EngineView` forward to the inner bulk save. Weighed:
  transforming each dataset into its merged form and forwarding one batch (linear for tagged callers, but a second
  path that must match the first on hidden content).
- **D18 — Fallback only when nothing was written** (codex). The batch falls back to one-by-one saves only when its
  plan raised or its write failed before the journal was written. With the journal written, the write completes under
  the lock and its datasets are reported as saved, never replayed.
- **D19 — Ordered validity composition** (codex). Not a set union: the composition keeps today's phases (a shape
  problem alone; else schema errors de-duplicated, then extension errors; else extension then semantic errors), each
  rule's traversal order and first-seen de-duplication, so `ossie_validity_errors` returns the same list in the same
  order.
- **D20 — Inline datasets** (codex). A dataset held inline in a model document lives in that file: editing it
  rewrites the model file. The per-file acceptance applies to datasets stored in their own files; no format migration.
- **D21 — Optimistic bulk validation** (codex). Validation is async and cannot run inside SQLite's worker-thread plan.
  A batch validates and guards each dataset in order against folder version S plus the batch's earlier members; under
  the lock the sweep confirms the folder is still at S, else it validates again (bounded retries, then one-by-one
  saves). Stricter than a single save today, which validates outside the lock.
- **D22 — SQLite migration** (codex). Idempotent trigger and column DDL at open; revisions backfilled for existing
  rows; INSERT, UPDATE and DELETE on all three tables; an update changing `data_source` bumps both datasources'
  counters.
- **D23 — Stable YAML reads** (codex). Each changed or racy file is read with a stat check before and after (the
  existing stable-read rule); a membership or file change during assembly retries the snapshot.
- **D24 — Lazy graph is the eager one** (codex). The renderer's peer graph is a mapping with the eager graph's
  insertion order and exact-name and case-folded lookup; every renderer access path is listed in the code and
  covered by the differential test.
- **D25 — 2.0 standalone dependency record** (codex). The qualified-stage rewrite records each legacy peer's
  identity, raw stored content or deletion, and spelling; an add, edit, delete or rename of one invalidates it.
- **D26 — Cross-model case twins** (codex): tests added for `Foo` and `foo` claimed by different models (readable,
  failed, standalone and duplicate claims), keeping today's rule. **Rejected (codex):** quarantining them by
  case-folded name. `build_index` keeps names differing only in case as distinct datasets, a DEV-2463 ruling; changing
  it is out of scope.
- **D27 — Warnings and upgrade passes per item** (codex). A batch buffers each dataset's warnings until its outcome
  is known and gives each dataset its own upgrade pass, as sequential saves do; a fallback never repeats a warning.
- **D28 — Cache locking** (codex). A per-instance `threading` lock guards cache state; snapshots are immutable and
  published only after commit; no lock is held across `await` or I/O; a generation check keeps an older read from
  overwriting a newer write's record.
- **D29 — Spec placement** (default). Two ADDED requirements in `models/semantic-model-documents`.

## Risks / Trade-offs

- [A memo keyed on less context than the computation reads serves a stale piece] → each memo's key is the exact input
  it reads; differential tests against a cache-less run over the corpora and seeded edit sequences.
- [A shared piece mutated by a missed consumer] → copy-on-write at each mutation site; a guard test comparing shared
  pieces to a fresh decomposition after saves, moves and mutation of handed-out datasets.
- [A stat sweep misses a same-size edit in the timestamp granularity] → racy-window re-reads (D4) and stable reads
  (D23).
- [The model document stays linear in the datasource size] → libyaml dump, kept parse (D1); ingestion and imports
  write it once per batch.
- [Bulk save diverges from the sequential loop] → differential tests over stored texts, warnings and failures,
  including injected failures around the journal.

## Migration Plan

SQLite stores gain the revision column, table and triggers at open, idempotently, with existing rows backfilled
(D22). No stored text changes.
