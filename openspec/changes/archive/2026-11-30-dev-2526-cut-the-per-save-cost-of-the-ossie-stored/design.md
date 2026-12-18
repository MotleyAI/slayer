## Context

See proposal.md for motivation. Profile of `tests/test_dev1958_golden_sql.py` on the base branch (cProfile; 2,210 saves,
180 s of the 213 s run):

| Cost | Time |
| -- | -- |
| `edit_text` (`core/document_text.py`) | 76 s: ruamel load 36.6, base dump 16.3, edited dump 18.2 |
| `ossie_validity_errors`, 20,472 calls (`_Writer._try` 15,249) | 31.4 s |
| `decompose`'s `model_copy(deep=True)` of its lru-cached `Decomposition` | 13.8 s (10.5 inside `build_index`) |
| `_folder_index`: 12,386 calls, `build_index` 2,210 | 18 s (12 s builds; ~3 s cache-hit key and folder re-read) |

The issue's "the index is rebuilt about six times per save" does not hold: `_folder_index` already caches per folder
state and builds once per save (the save before changed the folder). The index cost is the deep copy of the cached
decompositions and the cache-hit key (`folder.model_dump_json()`).

Principles that bind the change (no arc42 or LikeC4 edit): storage §3.1 (a load never writes: the caches are in
memory); system §3.5 (async-first: signatures unchanged), §3.6 (Pydantic, never dataclasses: cache entries are tuples,
frozensets or `BaseModel`s), §3.11 (fail at save time: a written document still adds no Ossie validity error); core §3.9
(every write checked: a shared object is never mutated; a consumer that changes one takes a `model_copy`).

## Goals / Non-Goals

**Goals:**
- Each cut has a test counting the work it removes (ruamel loads, deep copies, validity checks), failing without it.
- No correctness change: every save reads back the same `SlayerDataset` as before.

**Non-Goals:**
- Byte-identical stored text where edit order within a save decided core vs `SLAYER` placement (D1).
- Journal and atomic-write fsyncs (left out by the issue, ~7%).
- Any further cut (`_guard_dependents`, the rest of `settle_crossing`) without the user's OK (D3).

## Decisions

Decisions log; tags: `(user)` the user's choice, `(default)` an obvious default, `(codex)` a Codex finding folded in.

- **D1 — One validity check per writer run** (user). `_Writer` applies every trial edit unchecked, then checks the
  result once against the errors of the document it was given; no new error → written, else the fallback (D9) places
  entity by entity as today. Weighed: per-trial checks made incremental by caching validity per document part (exact,
  smaller saving, a new partitioned validity function). Taken: the optimistic check, simpler with the bigger saving; the
  format is unreleased. Known difference: today a field taking the name of a core metric the same save removes goes to
  `SLAYER` (metric removal runs after the field trials); now it lands in core, as `models/semantic-model-documents`
  specifies ("any definition that is not valid Ossie core in its position").
- **D2 — Acceptance relaxed** (user). "Stored texts byte-identical" becomes "no correctness change"; goldens move only
  where edit order decided placement, each named in the PR.
- **D3 — The 10% target** (user). Implement the three cuts and measure CI unit time against `main` on the same files
  (`shard-durations-*` artifacts). If the gap exceeds 10%, profile the remaining save cost, then stop and ask before
  any further cut.
- **D4 — Item 1 retargeted to the measured cost** (default). Decompositions shared read-only: `build_index` and
  `Reading.datasets` read the cached `Decomposition` without a deep copy; a consumer changing a dataset copies it first
  (`_admit_dataset` builds a `model_copy` when pruning relationships; `settle_crossing`, `_restore_relationships` and
  `_write_folder_dataset` copy before changing). Outer collections are built fresh. `decompose` keeps its copying
  contract for every other caller.
- **D5 — Tree reuse guard** (default). `edit_text` caches the edited ruamel tree only when its result is the tree's own
  dump (not a splice), keyed by that text, with the text's indent guess; the next `edit_text` of exactly that text takes
  it when the indent guess matches, skipping the load and the base dump (the base equals the text by construction). No
  comment guard: a differential probe found 0 divergences in 1,500 reuses, 205 on commented text.
  Two hidden-state cases it missed (review): a tree holding a `<<` merge is never kept (ruamel does not refresh merged
  values), and `_apply` clears the comment slot of each mapping key it drops (a key added again on a reused tree took
  the old comment back). The JSON branch,
  `_item_spans` (needs fresh line/column marks) and the recursion fallbacks never use the cache.
- **D6 — Validity baseline** (default). The baseline errors come from a bounded content-keyed cache, so the document
  the previous save checked is a hit.
- **D7 — No spec delta** (default). D1 brings placement in line with the existing requirement; `skip_specs: true`.
- **D8 — Tree cache is thread-safe** (codex). `sqlite_storage` plans writes in `asyncio.to_thread` workers: one lock
  guards lookup, take, insert and eviction; a taken tree belongs to its taker alone.
- **D9 — Fallback is a fresh writer** (codex). The optimistic pass mutates the document, `entry`, `_field_left_core`,
  the lifted metadata and the `slayer_*` lists; the fallback builds a new `_Writer` from the untouched constructor
  inputs in per-entity mode.
- **D10 — Baseline cache values immutable** (codex). It stores `frozenset[str]` under a lock, keyed by `_content_key`.
- **D11 — Optimistic vs per-entity differential** (codex). A test runs both modes over the format-freeze corpus and
  targeted interacting edits (rename, key on a just-added field, relationship to a just-added key): the loaded
  `SlayerDataset` is equal; placement differs only in reviewed order-dependence cases.
- **D12 — Shared-decomposition guard** (codex, narrowed). After saves, `settle_crossing`, moves and mutation of
  handed-out datasets, the cached decomposition equals a fresh `_decomposed` run. Rejected part: mutating everything
  reachable from one index, which pins internals rather than a contract.
- **D13 — Folder-index key is an immutable snapshot** (codex). The key is a tuple of the sorted texts, problems,
  retired and pending state, legacy files, standalone names and the datasource config, never the `Folder` object.
- **D14 — One index build per folder state** (codex). A guard test: a save across all its phases does one
  `build_index`; re-reading an unchanged state adds none.
- **D15 — Tree-reuse miss paths** (codex). Tests for indent mismatch, JSON text, single use, eviction and a spliced
  result: each falls back to a fresh load with identical output.
- **D16 — Index rebuilt when a peer the stage rewrite read changes** (user). Rewriting stages written before
  qualified references reads the 2.0 standalone datasets, whose contents the D13 key does not cover: an in-place edit
  outside SLayer left the cached rewrite stale (reproduced on the base branch). The cache entry keeps the raw stored
  dicts of the standalone datasets the rewrite read; a hit re-reads and compares them, only for an index that
  rewrote a stage.
- **D17 — One upgrade pass per save** (user). A save reads the stored datasets several times before its one write
  (validation, case collisions, the admitter's 2.0 standalone peers), each read a separate load that upgraded every
  2.0 standalone peer again. The whole save runs in one upgrade pass, so each peer is upgraded once per save; every
  read precedes the write, so the stored state the pass memoises does not change within it.
- **D18 — SLayer's own text is written directly** (user). When a stored file's text is its own canonical dump, a save
  writes the new canonical dump instead of the comment-preserving merge; the merge runs only for text something
  else wrote. Text outside the edit is kept by construction.
- **D19 — A journal only where ordering cannot make a write safe** (user). SUPERSEDED: dropped (user); every
  multi-file write keeps its journal. Without one, only a plain add is safe (a move into a new model would leave two
  models listing one dataset document), and a crashed add would leave an orphaned dataset document.
- **D20 — A resolved model parses as JSON** (default). SUPERSEDED: dropped (user). Telling SLayer's JSON from a
  stored JSON document needs its provenance carried through every text-keyed parse and decomposition; DEV-2532's
  per-file saves remove the resolved-model round trip instead.
- **D21 — One copy per hand-out** (default). A handed-out dataset's `_read_as` is the shared cached dataset, which is
  only ever read; the hand-out itself stays a deep copy.
- **D22 — One validity computation per save** (default). A document checked once in a save is not checked again by a
  later step of the same save.
- **D23 — Tests replay identical saves** (user). SUPERSEDED: dropped (user). DEV-2532's dataset-grained saves bring
  CI time near `main` without a test-side cache; revisit only if CI stays well above `main` after it. As planned: a
  test plugin keys each save on the store's files, the saved
  dataset and the save's arguments, and replays a save already run in the process: its files, warnings, raised
  error and the store's warned-once set. A test using the `monkeypatch` fixture, or patching `slayer.*`, never
  replays. A guard test runs a sample of saves both ways and compares all four outputs. Once the opt-out's coverage
  is measured, the user decides whether opted-out tests are converted (CI time over hundreds-of-datasets corner
  cases).
- **Rejected (codex): relationship shapes need their own guard.** The optimistic pass takes the first shape of
  `_relationship_shapes`, the existing preference order; both shapes state the same relationship and the `SLAYER`
  declaration records the declaring side. A first shape invalid in the result fails the final check and the fallback
  searches as today; what remains is D1's order-dependence class.
- **Rejected (codex): ambiguous-key test for the baseline cache.** `_content_key` is canonical JSON; the test would pin
  `json.dumps`.

## Risks / Trade-offs

- [A shared decomposition mutated by a missed consumer corrupts every later read of that text] → copy-on-write at each
  known mutation site; the D12 guard test.
- [A reused tree dumps differently from a fresh load] → D5's guard; D15 and the seeded differential test.
- [Optimistic placement loads differently] → D11's differential test; any error the result adds triggers the fallback.
- [Unbounded memory from cached trees] → bounded caches (trees, validity baselines).
