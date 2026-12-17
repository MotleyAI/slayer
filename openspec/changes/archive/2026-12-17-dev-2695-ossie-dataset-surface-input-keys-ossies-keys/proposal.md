## Why

Stored datasets are Ossie documents, but the dataset surfaces still speak SLayer's own keys: the Python model, REST and the CLI refuse `source`, dataset-level `primary_key` / `unique_keys`, `ai_context` and `nonportable_extensions`, and the MCP tools drop them without a word. Keys are per-field flags, which cannot express a composite unique key, so a document's composite `unique_keys` entry is dropped at load and proves nothing.

## What Changes

- The dataset object holds Ossie's keys: `source`, dataset-level `primary_key` and `unique_keys`, and `ai_context` and `nonportable_extensions` on the dataset, its fields, metrics and relationships. Every output prints them.
- **BREAKING (output only)**: `model_dump`, REST `GET /datasets/{name}`, CLI `datasets show` and `inspect` print `source`, `primary_key` and `unique_keys` in place of `sql_table`, `sql` and the per-field `primary_key` / `unique` flags, and `ai_context` / `nonportable_extensions` in place of the `osi_*` entries of `meta`.
- The older spellings convert on input with a deprecation until 3.0: `sql_table`, a dataset's `sql`, the field flags, and the `osi_ai_context`, `osi_nonportable_extensions` and `osi_unique_keys` entries of `meta`. Their Python attributes stay as deprecated twins.
- `source_queries` and SLayer's own `meta` keep their names.
- The MCP dataset tools take the Ossie keys; every MCP tool refuses an argument it does not declare.
- A `SLAYER` entry in a dataset given to a dataset surface is read as in a document.
- Composite keys count wherever a key does: to-one proofs, determination, Ossie precedence, export, ontology checks, enforced keys. Ingestion declares reflected composite unique keys.
- A key is dropped whole, and reported, when a member field is removed.
- The dataset `SLAYER` payload (version 4, not yet released) gains `primary_key` and `unique_keys` for keys core cannot hold; its field members carry no flags.

## Capabilities

### New Capabilities
- `models/dataset-keys`: dataset-level primary and unique keys, composite included; their checks, their consumers, key removal, and ingestion.

### Modified Capabilities
- `compatibility/ossie-vocabulary`: datasets are written with `source` and dataset-level keys; the older spellings convert; dataset tools take the Ossie keys; a given `SLAYER` entry is read.
- `models/semantic-model-documents`: a document's keys load as dataset keys, composite unique keys included; `ai_context` and foreign extensions load as attributes.
- `models/stored-format`: the dataset payload holds the keys core cannot.
- `models/save-validation`: an enforced key may be a composite unique key; wording follows `source`.
- `ontologies/ontology-use`: identifier checks read unique keys of any width.
- `mcp/tool-surface`: an undeclared tool argument is refused.

## Impact

- `slayer/core` (models, vocabulary, relationship walker), `slayer/storage` (document load and mapping, payload, enforced-key check), `slayer/engine` (cardinality, compile, edit paths), `slayer/ir` (stage outputs), `slayer/live_schema` (ingestion, drift), `slayer/ontology`, `slayer/importers`, `slayer/inspect`, `slayer/search`, `slayer/mcp`, `slayer/api`, `slayer/cli`, the facade and Flight catalogs.
- Docs: datasets concept page, semantic models, Ossie import and export, stored format, the MCP / REST / CLI / Python references, the migration guide, example YAMLs and notebooks.
- Principles applied: core P7 (`core` imports no other node), core P8 (input refuses what it does not read), core P9 (every write is checked), system P11 (fail at save time), system P14 (carriers hold), storage P3 (versioned persistence). No arc42 or model edit.
- The new spec `models/dataset-keys` belongs to the `models` group, already mapped in `architecture/index.yaml`.
