## Why

Ossie 0.3.0 changed the semantic-model document in three places since the stack's corpus pin. A dataset `source` may be a structured table reference (apache/ossie PR 704). Fields and metrics may carry `display_name` and `extended_metadata` (PR 287). An `OSSIE_SQL_2026` entry in `nonportable_dialects` is opaque (PR 868). SLayer refuses the first two and still reads the third by the older rule. The multi-file proposal (PR 827, open at `bb216ab`) is stored by both built-in stores, but a model cannot switch layout, and a split folder cannot be imported or exported. All of this changes what is written to disk, so it must land before the stored format is declared final (DEV-2452).

## What Changes

- **Structured table sources.** A dataset `source` may be `{kind: table, identifier: [...]}`. Each part names exactly one stored name. It resolves to the same table as the equivalent all-quoted string, and loads, stores and exports as written. An edit keeps the source's shape. A `kind` SLayer does not support is refused. SLayer's own writers keep writing string sources.
- **Extended metadata.**
  - Fields and metrics accept `display_name` and `extended_metadata`: `group_labels` and `hidden` on both, `desired_direction` on metrics, `default_aggregation` and `default_time_granularity` on fields. Each is stored as core Ossie keys and exported unchanged. None changes a query result.
  - SLayer's display label maps to `display_name`. Ossie `label` (categorization) is kept verbatim and gets no SLayer meaning. **BREAKING** for documents that carry a `label` and no `display_name`: such a `label` is no longer a display label. Documents of a datasource stored before this release keep their labels: the datasource's stored-format upgrade copies them.
  - New first-class attributes, settable on every surface and shown by inspect and search: field `group_labels`, `default_aggregation` and `default_time_granularity`; metric `hidden`, `group_labels`, `desired_direction` and model-scoped `label`.
  - Metric `hidden` hides a metric from listings, as field `hidden` hides a field. It remains queryable.
  - Field `hidden` and the metric label move from the `SLAYER` entry into core keys.
- **Opaque `OSSIE_SQL_2026` entry.**
  - Only the top-level `sql` is portable.
  - An `OSSIE_SQL_2026` entry is a dialect entry like any other. It is kept verbatim and is not checked by the portable rules. It is never respelled or dropped, and it runs only by the translation every readable dialect entry gets.
  - In a non-portable entry, a dataset-metric qualifier that names another dataset or an unknown name is a warning, not an error, as upstream rules.
  - **BREAKING:** saving, through the dataset tools, a field whose only expression is such an entry is refused, as for any other non-native entry. The refusal says to write it in `sql`.
- **Layouts.**
  - New models SLayer creates stay split. Saved or imported text keeps its shape.
  - A per-model `layout: flat | split` switch converts a stored model, the datasource model included, on every surface.
  - `slayer import-osi` resolves and stores split models.
  - `slayer export-osi --layout split` writes one split model document plus one dataset document per dataset.
- **Stored-format corpus.** The unreleased format's freeze corpus is regenerated in the new shape. The vendored PR 827 schemas are re-pinned to `bb216ab`; the bytes are identical.

## Capabilities

### New Capabilities
- `models/extended-metadata`: `display_name` and `extended_metadata` on fields and metrics, their SLayer attributes and surfaces, the listing effect of `hidden`, and the guarantee that no query result changes.

### Modified Capabilities
- `models/semantic-model-documents`: accepted document shape (structured `source`, the new keys), how datasets decompose (`display_name`, Ossie `label`), the translation order for expressions with no runnable form, the native validity check's treatment of non-portable and `OSSIE_SQL_2026` entries, and entities SLayer cannot evaluate yet.
- `models/field-expressions`: which form of a field or metric runs. An `OSSIE_SQL_2026` entry no longer stands in for `sql`.
- `models/table-names`: a structured source reads its parts exactly, and an edit keeps its shape.
- `models/stored-format`: the layout rule and the `layout` switch, the stored form of `source`, `display_name`, `extended_metadata` and `hidden`, and the corpus covering them.
- `models/stored-upgrade`: a datasource stored before this release has its `label`s copied into `display_name`.
- `importers/osi-import`: split models and dataset documents import.
- `importers/osi-export`: split-layout export, and `display_name` in place of `label`.

## Impact

- **Code:**
  - `slayer/core/semantic_model.py`, `slayer/osi/models.py`: document models.
  - `slayer/core/models.py`: `DatasetField`, `DatasetMetric`.
  - `slayer/core/semantic_model.py` `ModelScopedMetric`.
  - `slayer/core/slayer_extension.py`: the payload shape.
  - `slayer/core/field_expression.py`, `slayer/core/portable_sql.py`, `slayer/core/ossie_validity.py`.
  - `slayer/sql/ossie_source.py`, `slayer/sql/ossie_dialects.py`.
  - `slayer/storage/`: `document_mapping`, `semantic_models`, `ossie_render`, `stored_layout`, `folder_documents`, `upgrade`, `migrations`, `model_metric_rules`, `extension_fields`, `agg_field_migration`, `base`, `yaml_storage`, `sqlite_storage`.
  - `slayer/osi/importer.py`, `slayer/osi/exporter.py`.
  - Inspect, search, GraphQL and the facade, for hidden metrics.
  - MCP, REST, CLI and client, for the new attributes and `layout`.
- **APIs:**
  - New optional attributes on fields and metrics.
  - `layout` on create and edit semantic model.
  - `--layout` on `slayer export-osi`; `slayer import-osi` accepts split folders.
- **Stored data:** the `SLAYER` field and metric payloads lose `hidden` and `label`, which was never released. `DatasourceConfig` version 5. The format-freeze corpus is regenerated.
- **Tests:** every DEV-2663 strict expected failure is removed.
- **Docs:** storage, semantic models, datasets, stored-format upgrade, Ossie compliance, and the CLI reference.
