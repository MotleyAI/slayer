## 1. Tests (pr-tests stage)

- [x] 1.1 Ask approval to align each existing test that pins the retired shape, naming file and change; known so far: `tests/test_dev2243_documents.py::test_a_multi_field_unique_key_is_kept_and_not_a_proof` (pins the drop at load), `tests/test_osi_export_edges.py` (one-field flag from `unique_keys`), `tests/test_dev2475_model_checks.py` ("cannot be declared"), and every test asserting `sql_table`, a dataset `sql`, field flags or `meta["osi_*"]` in serialized output. Tests that only build datasets with the old spellings keep passing through conversion; decide per file whether they become the old-spelling corpus or are respelled.
- [x] 1.2 `models/dataset-keys`: key checks at save; the six executed scenarios on DuckDB and SQLite through `make_exec_engine` (`tests/_dev1739_fixtures.py`); key removal through `edit_dataset`, drift and a full replacement; ingestion of a composite `UNIQUE` on DuckDB and SQLite, re-ingestion, drift of the dropped constraint.
- [x] 1.3 `compatibility/ossie-vocabulary`: serialized shape on `model_dump`, REST `GET`, CLI `datasets show`, `inspect` JSON and markdown, search text; each old spelling on Python, REST, CLI and MCP (converts, one warning, stored in the new keys); both-spellings refusals; the Python twins (read, assign, `.assign`, not serialized); a released store (`tests/fixtures/upgrade/v2_3_0`) converts silently; MCP tool arguments; a given `SLAYER` entry (applied, conflicting, not verifying).
- [x] 1.4 `mcp/tool-surface`: a raw `tools/call` with an unknown argument, for every registered tool. Run it first as a probe: it decides where the check can live (decision 19).
- [x] 1.5 `models/semantic-model-documents` and `models/stored-format`: a document's composite `unique_keys` loads as a key and round-trips; a key over a SLayer-only field lands in the `SLAYER` entry; a version-3 payload's field flags read as keys; the format-freeze corpus still round-trips byte for byte and holds the two new payload keys.
- [x] 1.6 `models/save-validation` and `ontologies/ontology-use`: a composite unique key as an enforced key; identifier checks and the concept-query rewrite against a composite unique key.
- [x] 1.7 Stage outputs: a composite grain is the stage's `primary_key`, a one-field grain a `unique_keys` entry; the existing scenarios of "Stage outputs carry their provable uniqueness" still pass.
- [x] 1.8 A law test: no module under `slayer/` reads or writes `sql_table`, a dataset's `sql`, or a field's `primary_key` / `unique` attribute, outside the one module holding the deprecated twins and conversions.
- [x] 1.9 Tripwire pins in `tests/test_law_removal_tripwire.py` for each new conversion site that is not already covered by the `slayer/core/vocabulary.py` pin.

## 2. The dataset object (`slayer/core`)

- [x] 2.1 `SlayerDataset`: `source`, `primary_key`, `unique_keys`, `ai_context`, `nonportable_extensions`; `DatasetField`, `DatasetMetric`, `DatasetRelationship`: `ai_context`, `nonportable_extensions`. Exactly one of `source` / `source_queries`.
- [x] 2.2 `vocabulary`: the conversions of "Pre-Ossie dataset keys convert with a deprecation", fresh and stored; a prebuilt `DatasetField` carrying a flag hands it to the dataset that takes it.
- [x] 2.3 `sql_table` held until the dialect is known (decision 10); one accessor yields the physical table or query for a dialect, used by every reader.
- [x] 2.4 The deprecated twins as properties with assignment, `.assign` included (decision 15).
- [x] 2.5 One key API (the dataset's key sets) replacing `unique_key_sets`, `is_identifier`'s flag count and every per-field flag read; key checks at validation and save.
- [x] 2.6 A given `SLAYER` entry is read by the document loader's reader (decision 5); mind core P7 when placing it.
- [x] 2.7 Respell every construction site under `slayer/` and `tests/` to the Ossie keys (decision 20), with a throwaway script plus hand fixes; `model_copy(update=...)` sites included.

## 3. Consumers

- [x] 3.1 Cardinality and determination (`core/relationship_walker.py`, `engine/cardinality`, `engine/ossie_l3.py`), row identity (`engine/compile/stages.py`, `engine/joined.py`, `engine/binding.py`), identifier typing.
- [x] 3.2 Stage outputs (`ir/source_bundle.py`), time spine and row-identity fields (`core/time_spine.py`, `sql/naming.py`).
- [x] 3.3 Storage: document load (`storage/semantic_models.py`) and mapping (`storage/document_mapping.py`) pass keys, `ai_context` and extensions straight through; the dataset payload (`core/slayer_extension.py`) per decision 6; `check_enforced_keys`; the legacy `osi_unique_keys` stash is read once and no longer written.
- [x] 3.4 Export (`storage/ossie_render.py`, `osi/exporter.py`), importers (Cube, dbt, Ossie), ontology (`ontology/use.py`, `ontology/rewrite.py`).
- [x] 3.5 Ingestion and drift (`live_schema/ingestion.py`, `live_schema/schema_drift.py`): composite unique keys; key dropped with a vanished member.
- [x] 3.6 Rendering and catalogs: `inspect`, search, facade, Flight, GraphQL, SLayer SQL.
- [x] 3.7 Edit paths: `edit_dataset` key arguments and member removal, the engine's dataset edits, source switches through `source`.
- [x] 3.8 Save refuses a query-backed dataset's declared key that its backing query does not determine (decision 23); MCP `create_dataset(query=...)` passes every dataset argument through.

## 4. Surfaces

- [x] 4.1 MCP: `create_dataset` / `edit_dataset` arguments and descriptions within the description budget (`mcp/tool-surface`); `sql_table` and `sql` as old argument names; the undeclared-argument refusal at the place task 1.4 proved.
- [x] 4.2 REST, CLI and the Python client: nothing surface-specific is expected beyond the model; confirm with the tests of 1.3.
- [x] 4.3 Help topics (`help.datasets` and any topic naming `sql_table` or the field flags).

## 5. Docs

- [x] 5.1 `docs/concepts/datasets.md` (dataset and field tables), `docs/concepts/semantic-models.md`, `docs/concepts/ingestion.md`, `docs/concepts/schema-drift.md`, `docs/osi/osi_import.md`, `docs/osi/osi_export.md`, `docs/upgrading/stored-format.md`.
- [x] 5.2 `docs/reference/mcp.md`, `rest-api.md`, `cli.md`, `python-client.md`, `graphql.md`; `docs/interfaces/pg-facade.md`; `docs/cube/cube_import.md`, `docs/dbt/dbt_import.md`.
- [x] 5.3 `docs/upgrading/2.0.md`: the old dataset spellings, the 2.x change of output keys, and the text at "Ossie keys SLayer does not read yet".
- [x] 5.4 Example YAMLs (`docs/examples/09_lightning_talk/slayer_datasets`) and notebooks respelled; every edited notebook re-run with its outputs saved.

## 6. Gates

- [x] 6.1 Local test scope (`la-affected-tests`), `ruff`, `la-typecheck`, `la-arch-check`, `npx -y likec4@1.47.0 validate architecture`.
- [x] 6.2 `trmv:rename-move` for any pure rename that falls out (decision 11).
- [x] 6.3 Regenerate `tests/fixtures/format_freeze/` (`build.py`, once it holds keys over a SLayer-only field) and `tests/fixtures/per_file_goldens.json` (`python -m tests._per_file_goldens`) on the implemented code.
