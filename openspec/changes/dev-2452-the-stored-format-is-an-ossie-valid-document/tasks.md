## 1. Release-written fixtures (pr-tests prerequisite)

- [ ] 1.1 Generate `tests/fixtures/upgrade/v2_0_0`, `v2_2_0`, `v2_3_0` and `v1_10_0` with their releases, by copying `v2_1_0/generate.py` (2.x: git worktree at the tag, asserting payload/model versions (3, 30), (3, 32), (3, 33)) or `v1_8_2/generate.py` (1.10.0: uv venv with `motley-slayer==1.10.0 duckdb==1.5.2`). Each corpus gets YAML and SQLite stores, `expected.json` rows and, for 2.2.0, a datasource with Tier-2 fields. Verify: each `generate.py` docstring names its provenance, and the release's recorded rows equal on both backends.
- [ ] 1.2 Add an ontology and its mapping (the vendored flights example in the old shape) to the 2.1.0, 2.2.0 and 2.3.0 generators, and regenerate `v2_1_0`. Verify: the committed stores hold `ontologies/` and `ontology_mappings/` files or rows in the 2.x shape.
- [ ] 1.3 Remove `*.lock` files and absolute paths from the corpora, as `v2_1_0/generate.py` does. Verify: `git status` shows only corpus files, with no machine path.

## 2. Tests (pr-tests)

- [ ] 2.1 Write the whole-store release test (stored-upgrade › Every released store upgrades into a quiet store that a save leaves unchanged) over the seven corpora × YAML/SQLite. Snapshot every file and row, SLayer's own files included, around upgrade → reload → unchanged re-save of every dataset, model, ontology and mapping → second upgrade. Assert the exit codes (2.1.0: 1, only `casts.casting`), zero upgrade warnings, resolving mappings, byte identity, upstream `validate.py` on every resolved document (skip without `uv`, as `tests/test_stored_format_ossie_validity.py` does) and recorded rows. Verify: it fails on today's code (re-save diffs, ontology unloadable).
- [ ] 2.2 Write the unchanged-entity tests (stored-format › An unchanged entity is saved as stored): unchanged, edited, moved, renamed and derived-dialect entities, the 2.1 released-document scenario, and the edited field keeping its `SNOWFLAKE` entry (the 2.1.0 `payload/labelled.yaml` loss). YAML and SQLite. Verify: the scenarios fail on today's code.
- [ ] 2.3 Write the minimal-payload tests (stored-format › Each Ossie construct is stored as Ossie defines it): no defaults at any depth, no entry for a default-only relationship or a plain dataset metric, field `time_zone` written, a fuller payload reading as minimal with a fingerprint version 1 verifying, fingerprint version 2 equal for the fuller and minimal forms. Verify: they fail on today's code.
- [ ] 2.4 Extend `tests/test_format_freeze_corpus.py`: the coverage list of stored-format › The format-freeze corpus loads with no migration, a negative-shape check over every payload, upstream `validate.py` on every resolved model, ontology and mapping document, and the core-schema check on resolved models. Add a compatibility fixture in the fuller payload shape that re-saves unchanged. Verify: the coverage assertion fails until 3.6 regenerates the corpus.
- [ ] 2.5 Write the ontology upgrade tests: a stored old-shape ontology with comments, ordering and quoting upgrades in memory with one warning; `slayer storage upgrade` writes only the two renames (byte diff); a conflict case; a case failing the current checks staying unloadable, with its mapping unresolved; YAML and JSON texts. Verify: they fail on today's code.
- [ ] 2.6 Align `tests/test_ontology_pre_030_shape.py` exactly as design decision 8 lists (user-approved). Verify: only those three tests change, and the live-input refusals stay.
- [ ] 2.7 Test the part of stored-format › A newer Ossie version needs no migration that runs today: a `0.3.0.dev0` document re-saved unchanged keeps its `version`. The re-stamp itself is untestable until SLayer supports a second Ossie version (design decision 1), so it gets no test or xfail now. Verify: the test is in 2.2's file.

## 3. Implementation (pr-implement)

- [ ] 3.1 The store keeps, per loaded entity, the loaded domain entity and its stored text. The writer keeps the stored text of every entity equal to its loaded form, except under `slayer storage upgrade`, the label copy and a 2.0 standalone dataset's move. Verify: 2.2 passes.
- [ ] 3.2 Fix the edited-entity writer to keep every untouched core key, `nonportable_dialects` included. Verify: the `SNOWFLAKE` scenario of 2.2 passes.
- [ ] 3.3 Minimal payload encoding and fingerprint version 2 in `slayer/core/slayer_extension.py`: version-1 verification kept, default-only relationship and metric entries dropped (`slayer/storage/document_mapping.py`). Verify: 2.3 passes.
- [ ] 3.4 Ontology earlier form: recognise the old shape as a stored earlier form (`slayer/storage/ontology_documents.py`, `slayer/ontology/documents.py`), upgrade it in memory with the warning, and add the ontology kind to `upgrade_store` (`slayer/storage/upgrade.py`) as a `core.document_text` edit under compare-and-swap. Verify: 2.5 and 2.6 pass.
- [ ] 3.5 Make the whole-store release test pass (2.1), fixing what it finds in the upgrade path. Verify: 2.1 passes on all seven corpora × two backends.
- [ ] 3.6 Extend `tests/fixtures/format_freeze/build.py` to the coverage list and regenerate the corpus. Verify: 2.4 passes.
- [ ] 3.7 Update the spec's frozen key list per design decision 12 (already in the delta) and check the code matches it. Verify: 2.3's key-list assertion passes.

## 4. Docs and records (pr-implement)

- [ ] 4.1 `docs/upgrading/stored-format.md`: replace "This is the stored format later releases keep, so a store needs this one migration" with the promise, its horizon (until SLayer follows Ossie 0.4.0) and its scope. Add the 2.1–2.3 ontology upgrade, minimal payloads, and the optional re-stamp rule; check `docs/configuration/storage.md` and `docs/concepts/semantic-models.md` for the same overstatement. Verify: `grep -rn -i "never need\|later releases keep\|final" docs/upgrading docs/configuration docs/concepts` shows no overstated sentence.
- [ ] 4.2 Post on DEV-2452 one comment with the rulings (items 1–9: decisions 1–5 and 13, plus the item 1–7 references) and the key inventory table (design Context, plus the probe summary). Verify: the comment exists, and the issue body is unchanged.
- [ ] 4.3 Release dependency: put "DEV-2499 ships in the same release" in the PR description. Verify: the PR body states it.

## 5. Gates

- [ ] 5.1 The enforcement bundle (`la-arch-check`, `npx likec4 validate`, `la-typecheck`), `ruff`, and the local test scope of `/la:pr`. Verify: all green.
