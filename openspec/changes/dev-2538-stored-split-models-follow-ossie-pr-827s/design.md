## Context

- DEV-2463 (PR #681, open) stores each semantic model as a model document plus dataset documents, following apache/ossie PR 827. Its layout code lives in `slayer/storage/stored_layout.py`; every backend reads a folder and applies the write that module plans.
- PR 827 commit `30410ff3d` (head `724d6f5a9`, still open) moved dataset references from a `dataset_refs` list into `datasets`, resolved in place. `ossie-split-model-schema.json` requires `datasets`, each entry a `Dataset` or a `DatasetReference` (`name` and `iri` required, nothing else allowed). Duplicate dataset names are left to the ordinary unique-name check.
- The old shape was copied from the PR by hand. Nothing checked stored documents against upstream's split-model schema (DEV-2463 decision 14 left that to DEV-2484), so the upstream change went unnoticed.
- The vendored corpus `tests/fixtures/ossie_corpus/` is upstream `main` at `c2980498`. Files listed in its `provenance.yaml` are compared with upstream `main` weekly.
- DEV-2463's OpenSpec change is not archived yet, so its requirements are not in `openspec/specs/`.

Principles that apply: storage 2 (access is a view), storage 3.1 (a load never writes), system 11 (fail at save time), system 6 (Pydantic models). None is strained.

## Goals / Non-Goals

**Goals:**
- Stored model documents in PR 827's current shape, written by one writer.
- A dataset's position in `datasets` kept across saves, moves and upgrades.
- Stores written by DEV-2463's branch before this change keep loading.
- A schema check that catches the next upstream shape change.

**Non-Goals:**
- A `slayer storage upgrade` step, or a load warning, for the `dataset_refs` shape: it never ships in a release.
- Vendoring the rest of PR 827 (`validate.py`, spec text, examples). The upstream-resolver test stays a strict xfail on DEV-2484.
- Importing or exporting a split-model folder.
- Merging `origin/main` into this branch.

## Decisions

Each entry keeps its tag: `(user)` the owner decided, `(default)` taken because it had an obvious default, `(codex)` a Codex plan-review finding folded in.

1. **PR 827's two schemas are vendored now, outside the managed corpus:** `ossie-split-model-schema.json` and `ossie-dataset-schema.json` at `724d6f5a9`, byte-identical, in `tests/fixtures/ossie_pr827/core-spec/` with `tests/fixtures/ossie_pr827/provenance.yaml` naming the PR, the commit and each blob sha. They are not listed in the main corpus `provenance.yaml`. Their `$ref`s to `ossie-schema.json` resolve to the vendored copy. Rejected: vendoring nothing (DEV-2463 decision 14), which leaves the acceptance criterion unchecked until DEV-2484. Owner: "it'll merge into main soon enough". This supersedes DEV-2463 decision 14 for the two schemas only. (user)
2. **A text carrying `dataset_refs` is refused on save,** with a typed error naming the key and the remedy. Reading stored old-shape documents stays tolerant. Rejected: accepting the text and rewriting it, which would make a text save not verbatim and keep a non-Ossie key in accepted input for good. (user)
3. **A reference holds exactly `name` and `iri`, both required.** Upstream's schema decides; SLayer tolerated a missing `name` before. (default)
4. **Old-shape references read after the entries of `datasets`.** It is the order they resolved in before this change. (default)
5. **Old-shape documents load without a warning and get no upgrade step.** The issue rules it: the shape never ships. (default)
6. **A dataset added or moved into a model is appended.** Upstream defines no order beyond the list's own. (default)
7. **Two references to one file, and a dataset name held twice, keep SLayer's typed resolution error naming the files.** Upstream now reports them as duplicate names when validating the resolved document; the document is invalid either way and the file names are worth keeping. (default)
8. **Own OpenSpec change with MODIFIED deltas on DEV-2463's requirements, archived after DEV-2463's change.** The issue states it; `openspec validate --strict` accepts the deltas before the base requirements are in the corpus (probed). (default)
9. **`origin/main` is not merged into this branch.** The PR targets DEV-2463's branch, which this branch started equal to. (default)
10. **The access-filtered view merges onto the current shape.** When a caller replaces a model whose stored document is in the old shape, the hidden references are put back as `datasets` entries at the positions they were read at, never under `dataset_refs`, so the inner save does not refuse the merged document. The text a caller reads of an old-shape document stays as stored, minus what is hidden; saving that text back is refused like any text carrying `dataset_refs` (decision 2). (codex)
11. **`slayer storage upgrade` rewrites an old-shape model document only when it already writes that document** (it adopts 2.0 standalone datasets into it). A store with nothing else to upgrade is reported current and left as it is. (codex)
12. **Order tests assert the rule, not "unchanged":** a move out keeps the others' relative order, a move back appends; order is unchanged only across saves that do not change membership. (codex)
13. **The split-schema check covers documents SLayer writes.** An old-shape stored document resolves but does not pass the split-model schema until a save rewrites it; a test shows both halves. (codex)

## Risks / Trade-offs

- [PR 827's head moves again before it merges] → the vendored schemas are pinned to `724d6f5a9`; re-check the PR's head before merging this PR and before PR #681 merges (task 2.10). The weekly drift job does not watch `tests/fixtures/ossie_pr827/`.
- [A second vendored location] → folded into the main corpus when PR 827 merges and the corpus is re-vendored (DEV-2484); the fixture folder and its provenance file are deleted then.
- [The `dataset_refs` reader stays in a format declared final] → it is one branch of the reader, covered by tests, and never produces new old-shape text.
- [This change cannot be archived before DEV-2463's] → task 3.1 fixes the order.

## Migration Plan

No migration step. Stores in the old shape load as before; each model document moves to the new shape the first time SLayer writes it.
