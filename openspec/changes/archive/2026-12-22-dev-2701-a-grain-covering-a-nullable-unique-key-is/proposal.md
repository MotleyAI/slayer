## Why

A grain covering a dataset's unique key is taken to determine the dataset's other fields, but SQL lets a `UNIQUE` column hold several NULL rows, so the cell where a key member is NULL can hold several rows with different values. Today that case is silent: on DuckDB and SQLite, `sum(count(people.*, partition_by=[first_name, last_name]))` by `first_name, last_name, city` gives each of two `(Kim, NULL)` people the NULL cell's count with no warning, even under `to_many_handling: error`. The same confusion makes a concept query read a dataset directly through a unique key and count NULL-identifier rows as objects (`count(Runway.*)` 4 instead of 2).

## What Changes

- A dataset's **cell keys** — keys no cell holds two rows of — are its primary key, each key unique by construction, and each unique key whose members all have non-null evidence. A grain pins a dataset only by covering a cell key; a grain covering only other unique keys associates (or is refused under `to_many_handling: error`). To-one proofs, Ossie steps, export cardinality, identifier checks and row identity keep reading every key set. **BREAKING** (results unchanged, warnings and refusals new): a unique key without non-null evidence no longer determines its dataset, so queries that relied on it now warn `associated`, or are refused under `to_many_handling: error`.
- Non-null evidence: a field's new author declaration `not_null`, or the dataset's new database record `enforced_not_null`, which ingestion fills from a reflected `NOT NULL` on unique-key members and drift clears when the live column becomes nullable.
- The association warning and the refusal name each covered unique key that is not a cell key and its members without evidence, as structured fields.
- Column reflection reports nullability (known or unknown) on every dialect.
- A concept query reading a dataset directly through a proving key keeps only rows whose identifier fields without non-null evidence are non-NULL.
- Axiom 5 of `architecture/semantics.arc42.md` defines what members pin a dataset by: its cell keys.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `models/join-cardinality`: a grain determines a dataset only through a cell key.
- `models/dataset-keys`: determination and the concept-query direct read use cell keys and non-null evidence; a field declares `not_null`; removing a field or key drops its `enforced_not_null` entry.
- `models/save-validation`: `enforced_not_null` entries name unique-key members of a table-backed dataset.
- `models/fk-ingestion`: ingestion records the unique-key members the database enforces as `NOT NULL`.
- `models/schema-drift`: drift clears an `enforced_not_null` entry that no longer holds.
- `models/stored-format`: the field payload carries `not_null`, the dataset payload `enforced_not_null`.
- `ontologies/concept-queries`: a direct read through a proving key drops NULL-identifier rows.

## Impact

- Core: `slayer/core/models.py` (`DatasetField.not_null`, `SlayerDataset.enforced_not_null`, a cell-key helper beside `key_sets`), `slayer/core/warnings.py` and the association refusal (structured non-cell-key fields).
- Engine: `slayer/engine/cardinality/relationship_safety.py` (`_entity_seeded` reads cell keys) and the association reason paths.
- SQL: `slayer/sql/dialects/reflection.py` (`ReflectedColumn.nullable`) and every dialect's column reflection.
- Live schema: ingestion and schema drift (`slayer/live_schema/`).
- Storage: the field and dataset `SLAYER` payloads (`slayer/core/slayer_extension.py`, `slayer/storage/`); payload version unchanged.
- Ontology: `slayer/ontology/rewrite.py` direct read.
- Surfaces: Python, REST, MCP, CLI accept `not_null`; `inspect` shows non-null evidence.
- Docs: `docs/concepts/datasets.md`, `ingestion.md`, `schema-drift.md`, `semantic-models.md`, field reference, help topics.
- Architecture: Axiom 5 in `architecture/semantics.arc42.md` (approved wording).
