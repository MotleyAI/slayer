## Context

See proposal.md for the motivation. Current state (plan-time survey, 2026-12-16, on this branch with DEV-2663 merged in):

- **Already ruled.** Issue items 1–7 are settled by DEV-2463, DEV-2538, DEV-2438, DEV-2461, DEV-2432, DEV-2457, DEV-2446, DEV-2436, DEV-2459, DEV-2460 and DEV-2663, all Done except DEV-2663. DEV-2547 decision 3 (user) keeps a released document with a tightened construct such as `::` unloadable.
- **Upstream.**
  - Every stored document declares `version: 0.3.0.dev0`, a schema `const`. Upstream main is still `0.3.0.dev0` ("Schema is mutable"), with no 0.3.0 release.
  - apache/ossie PR 827 is open at `bb216ab`.
  - Upstream main's `ontology/ontology.json` is byte-identical to the vendored one; its root requires `concepts`.
- **Key inventory.** Every key the writers emit in core is defined by the vendored schemas. A probe through both stores, using every attribute, passed the core, split-model and dataset-document schemas. Approximations found:
  - query-backed core `source` is the dataset's name (DEV-2463 decision 11);
  - a filtered field's core holds SLayer's rendering as a dialect entry;
  - payloads write default values (`slayer_extension.py:247-253`, `encode` drops only `None`), and the fingerprint is over that dump (`:57-59`);
  - a relationship entry is written for every unnamed relationship (`document_mapping.py:386-387`);
  - a metric entry is written for every SLayer-authored dataset metric (`document_mapping.py:756,783`);
  - field `time_zone` is written (`document_mapping.py:54`) but missing from the spec's list, which names a field `sql` that no writer emits.
- **Release corpora.**
  - Committed fixtures exist for 0.10.2, 1.8.2 and 2.1.0. None exists for 2.0.0, 2.2.0, 2.3.0 or 1.10.0, and none holds an ontology.
  - The 2.1.0 corpus is never upgraded whole; that run exits 1 only on `casts.casting` (`amount::int`).
  - After `slayer storage upgrade`, reloads are quiet and a second upgrade is a no-op. But re-saving unchanged datasets rewrites text:
    - `cube/orders`: `sum(` becomes `SUM(`;
    - `shop/contractors`: `count(` becomes `COUNT(`;
    - `agg/orders`: a custom aggregation is inlined;
    - `payload/labelled`: the core Snowflake `nonportable_dialects` entry is dropped.
- **Ontologies.** 2.1–2.3 stored ontology documents with root `ontology` and `concept` names (`git show v2.3.0:slayer/ontology/ontology.py:97`). DEV-2667 made them unloadable, and `upgrade_store` has no ontology kind (`slayer/storage/upgrade.py:36`).

## Goals / Non-Goals

**Goals:**
- One rule makes every upgraded store a fixed point of save. Today that is a per-site re-render; the class closes in the writer.
- Payloads written minimally, before any release writes version 4.

**Non-Goals:**
- `ARRAY_AGG`'s meaning and its stored rewrite: DEV-2499.
- Implementing the opt-in Ossie re-stamp: there is no newer Ossie version yet (decision 1).
- Release-written fixtures for 0.4–0.9 and 1.0–1.9 (decision 6).
- The upstream multi-file resolver xfail (DEV-2484).
- Query-time dataset-surface behaviour (DEV-2464).
- Any arc42 or LikeC4 edit (decisions 2 and 7).

## Decisions

1. **Freeze now; re-stamping to a newer Ossie version is opt-in, never required (user).** The rule is specified now (stored-format › A newer Ossie version needs no migration) and implemented when SLayer first adopts a newer Ossie version (user-approved scope cut). Rejected: waiting for the Ossie 0.3.0 release and the PR 827 merge (C). The release would almost certainly change the version string, and PR 827 may change shape, so either would force a second required migration.
2. **"Final" means stable until SLayer follows Ossie 0.4.0, not forever (user).** The specs and docs state that horizon. Rejected (user): an arc42 storage principle 3.3 "Final format", and amending 3.2 to call a newly reserved name a format change. Both overstate the freeze.
3. **Scope of the promise (user, option B).** It covers semantic-model, dataset, ontology and mapping documents with their `SLAYER` payloads. The queries embedded in payloads, and SLayer's own files (datasource configs, memories, priority, embeddings), keep their versioned load-time upgrades. Rejected: A, which freezes embedded queries too; and C, which covers everything.
4. **2.1–2.3 ontologies migrate here (user, option i).** They are a listed earlier form (stored-upgrade); live input in the old shape stays refused (codex). The rewrite is a text edit through `core.document_text`, keeping every other byte, under `upgrade_store`'s compare-and-swap and atomic write (codex). After the upgrade, mappings resolve. A document failing DEV-2667's stricter checks stays unloadable (the DEV-2547 decision 3 precedent).
5. **`ARRAY_AGG` is DEV-2499's (user, question 10 option A; reverses the question 4 answer).** From this release `ARRAY_AGG` has SQL's meaning in every position. DEV-2499 rewrites stored definitions to `collect(x)` in the same release's migration, gated on the datasource config: below 6, since DEV-2663 stamps 5. DEV-2499 must ship in the same release. DEV-2452 specs nothing about `ARRAY_AGG`.
6. **Release-written fixtures for 2.0.0, 2.2.0, 2.3.0 and 1.10.0 (user, option B).** The 2.1.0 corpus is regenerated with an ontology and a mapping. Each corpus is generated by its release (PyPI install or a git worktree at the tag, as the existing `generate.py` scripts do) and records `expected.json`. Rejected: 2.x only (A); one fixture per shape-changing release, back to 0.4.0 (C).
7. **Ontology principle 2 ("kept as written") binds documents in the current shape (user, option a).** A listed earlier form exports in its upgraded shape, as semantic-model documents do. No arc42 edit.
8. **Existing test alignment (user).** In `tests/test_ontology_pre_030_shape.py`:
   - `test_a_stored_old_shape_ontology` now asserts upgraded loading, a resolving mapping and edit-to-current.
   - `test_ontology_use_leaves_it_out_and_the_mapping_unresolved` becomes `test_ontology_use_lists_it_and_resolves_the_mapping`.
   - `test_saving_a_mapping_against_it_is_refused_with_the_reason` becomes `test_saving_a_mapping_against_it_succeeds`.
   - The live-input refusal tests and `test_no_load_rewrites_it` stay.
9. **An unchanged entity is saved as stored (default, structural; codex).**
   - "Unchanged" means the submitted entity equals the domain entity its last load produced, in-memory upgrades included. That loaded entity, and the stored text it came from, are kept per entity by the store.
   - Only `slayer storage upgrade`, the label copy and a 2.0 standalone dataset's layout move write unchanged entities.
   - A move keeps dataset-document text, and a rename is a change. Load-derived dialect entries are never stored, as before.
   - Rejected: making the upgrade write the save's canonical form. That rewrites author text the upgrade does not need to touch ("each part the upgrade does not change kept as written"), and it leaves the writer free to drift again.
10. **The dropped dialect entry is a writer bug (default).** Saving an edited entity keeps every core key the edit does not touch, every `nonportable_dialects` entry included (2.1.0 corpus `payload/labelled.yaml`).
11. **Minimal payloads (default; stored-upgrade "A store written by this release omits unset fields").** No defaults at any depth, no relationship entry holding only defaults, no metric entry that only repeats core.
    - Payload version 4 is changed in place, since it never shipped (the DEV-2663 decision 7 precedent).
    - The fingerprint is version 2, over the minimal form. Version 1 keeps verifying with its own computation, so 2.x fingerprints stay valid (codex).
    - An unchanged fuller payload keeps its bytes (decision 9). An edited entity is written minimally.
12. **The frozen key list matches the writer (default).** It adds field `time_zone`, and field `sql` moves to the read-only payload versions 1 and 2.
13. **An additive payload change gets a new payload version, with older versions read silently (default; the existing stored-format text).** The Ossie `version` follows decision 1.
14. **A filtered field keeps its rendered core dialect entry, and a query-backed dataset's core `source` stays its name (default; the existing shape, DEV-2463 decision 11).**
15. **The executable inventory is the schemas and the validator (default).** The vendored schemas set `additionalProperties: false`, so validating the freeze corpus and every upgraded release corpus checks every key at every position. The written table is posted on DEV-2452.
16. **The freeze corpus is regenerated, with a negative-shape check (codex).** It covers the coverage list in stored-format › The format-freeze corpus loads with no migration, plus a compatibility fixture in the fuller payload shape.
17. **The whole-store test snapshots everything (codex).** Every YAML file and SQLite row, ontologies, mappings and SLayer's own files included, before and after the unchanged re-saves. It also asserts the warnings, mapping resolution and recorded rows.
18. **Codex findings 1–7 folded as listed (user).** Rejected parts:
    - Codex's ontology principle 3 point: that principle governs ontology checks, not storage upgrades.
    - "Release corpora are not reproducible": the corpora are generated by their releases.
    - The `ARRAY_AGG` test list: now DEV-2499's.

**Architecture.**
- Binding principles: storage 3, 3.1 (a load never writes) and 3.2; ontology 1 (the validator is the floor), 2 (read per decision 7) and 3; system 8 (one Mode B reader), 11 and 14.
- The work stays in `core`, `storage` and `ontology`, along existing arrows. No model or arc42 edit; the enforcement bundle confirms it.

## Risks / Trade-offs

- [Keeping the loaded entity and its stored text per entity costs memory on large stores] → It is held only by the store instance that loaded it, beside the caches it already keeps. Measure it against the DEV-2236 per-query read path.
- [Changing payload version 4 in place] → No release wrote it. Fuller payloads keep reading, and their fingerprints verify.
- [Release corpora generated from PyPI installs drift with their dependencies' versions] → Each `generate.py` pins its environment, as the existing ones do (`duckdb==1.5.2`).
- [DEV-2499 slips past the release] → The stores this release upgrades would then need DEV-2499's rewrite later, under a second config bump. The release checklist holds both.

## Migration Plan

- One `slayer storage upgrade` per store, as documented in `docs/upgrading/stored-format.md`.
- Rollback: an upgraded store needs this release or later, as for DEV-2463.
