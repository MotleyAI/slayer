## Why

Users upgrade their stores to the Ossie stored format (DEV-2463, DEV-2663) in the next release. They should not need
another migration before SLayer follows Ossie 0.4.0. Today that is not true:
- re-saving an upgraded store still rewrites its text;
- 2.1–2.3 ontologies stop loading;
- payloads carry default values every later release would have to keep writing;
- no fixture written by 2.0.0, 2.2.0, 2.3.0 or 1.10.0 checks the upgrade.

## What Changes

- **The promise, with its horizon and scope.** A file in the stored format loads with no upgrade step or warning, keeps its meaning, re-saves an unchanged entity byte for byte, and stays valid against the Ossie version it declares, until SLayer follows Ossie 0.4.0.
  - It covers semantic-model, dataset, ontology and mapping documents with their `SLAYER` payloads.
  - The queries embedded in payloads and SLayer's own files (datasource configs, memories, priority, embeddings) keep their versioned load-time upgrades.
  - The specs and `docs/upgrading/stored-format.md` say so.
- **A newer Ossie version needs no migration.** Re-stamping files to it is an opt-in `slayer storage upgrade` step. It is specified here and implemented when SLayer first adopts a newer Ossie version.
- **Minimal `SLAYER` payloads.** No default values, no entry holding only defaults, no metric entry that only repeats core.
  - The fingerprint is computed over the minimal form (fingerprint version 2), and version 1 keeps verifying.
  - The frozen key list gains field `time_zone` and drops field `sql`.
  - Payload version 4 never shipped, so its shape changes in place.
- **An unchanged entity is saved as stored**, so an upgraded store is a fixed point of save. The core `nonportable_dialects` entry a re-save drops today is kept.
- **Ontologies stored by 2.1–2.3 upgrade.** The old shape (root `ontology`, a concept's `concept`) loads in memory as `concepts`/`name` with the upgrade warning, and `slayer storage upgrade` persists it. Live input in the old shape stays refused.
- **Release-written fixtures for 2.0.0, 2.2.0, 2.3.0 and 1.10.0**, and an ontology and mapping in the 2.x fixtures. A whole-store test runs every committed release corpus: upgrade, quiet reload, byte-identical re-save, upstream validator, recorded rows.
- **The format-freeze corpus covers every construct.** It also covers ontologies and mappings, rejects default-only payload content, and runs upstream's validator.
- **`ARRAY_AGG` is redefined by DEV-2499, not here.** DEV-2499 gives it SQL's meaning and rewrites stored definitions to `collect(x)` in the same release's migration, gated on the datasource config version.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/stored-format`: the promise and its scope, minimal payloads and fingerprint version 2, unchanged entities saved as stored, the optional Ossie re-stamp, freeze-corpus coverage.
- `models/stored-upgrade`: every released store upgrades to a quiet store that is stable under save; old-shape ontologies are a listed earlier form; the upgrade command covers ontology documents.
- `ontologies/ontology-documents`: a stored old-shape ontology loads upgraded; live old-shape input stays refused.

## Impact

- **Code:**
  - `slayer/core/slayer_extension.py`: payload encoding and fingerprint.
  - `slayer/storage/document_mapping.py` and `stored_layout.py`: unchanged-entity saves.
  - `slayer/storage/upgrade.py` and `ontology_documents.py`, and `slayer/ontology/documents.py`: the ontology upgrade.
- **Fixtures:** `tests/fixtures/upgrade/` (new v1_10_0, v2_0_0, v2_2_0, v2_3_0; v2_1_0 regenerated) and `tests/fixtures/format_freeze/` (regenerated).
- **Tests:** `tests/test_ontology_pre_030_shape.py`, the stored-tests of which are aligned (user-approved).
- **Docs:** `docs/upgrading/stored-format.md`, `docs/configuration/storage.md` if it restates the promise.
- **Linear:** a comment on DEV-2452 records its rulings and the key inventory.
- **Release:** DEV-2499 ships in the same release, so its stored rewrite is part of the one migration.
