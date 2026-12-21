# Exporting to OSI (Ossie)

SLayer writes one datasource as one current-spec [Ossie](https://github.com/apache/ossie) document (`version: 0.3.0.dev0`, validating against the upstream schema): every stored [semantic model](../concepts/semantic-models.md) of the datasource, its datasource model included (and, on a custom backend without semantic models, every standalone dataset). It's the reverse of [importing Ossie documents](osi_import.md). Everything Ossie can express is exported, and everything else is reported, never silently dropped.

## Quick Start

```bash
slayer export-osi --datasource my_postgres --out shop.osi.yaml
slayer export-osi --datasource my_postgres --datasets orders customers --out shop.osi.json --no-extensions
slayer export-osi --datasource my_postgres --layout split --out shop/
```

The file is JSON when its name ends in `.json` and YAML otherwise. `--layout split` writes the same document as Ossie's multi-file models split it into the folder `--out`: one model document whose `datasets` reference one dataset document per dataset, in order, named by the stored file-name rule. Resolving the folder gives the flat export. A split export is YAML and never overwrites a file: one that exists fails the export, writing nothing. `--layout` defaults to `flat`. `--datasets` exports only the named datasets. The command prints an export report. Export reads the stored datasets through the query engine and sends no query to the database for table-backed or sql-mode datasets.

From Python:

```python
from pathlib import Path

from slayer.osi.exporter import export_osi

result = await export_osi(engine=engine, datasource="my_postgres")
result.document         # the Ossie document as a dict
result.text             # the document as YAML text
print(result.render_report())

await export_osi(engine=engine, datasource="my_postgres", layout="split", out=Path("shop"))
```

## Ontologies and Mappings

```bash
slayer export-osi --ontology Flights --out flights.ontology.yaml
slayer export-osi --mapping flights_mapping --datasource flights --out flights.mapping.yaml
```

Each writes the stored [ontology or mapping](../concepts/ontologies.md) as its stored text, converted to JSON only for a `.json` file. `--ontology` takes no `--datasource` or `--datasets`; `--mapping` needs `--datasource`. An ontology imported with embedded `ontology_mappings` exports without them; each exports as its own mapping. From Python: `await export_ontology(storage=storage, name="Flights")` and `await export_ontology_mapping(storage=storage, data_source="flights", name="flights_mapping")` in `slayer.osi.exporter`.

## One Document per Datasource

**One rule for every dataset.** Each dataset exports its stored Ossie keys exactly as stored. Wherever its `SLAYER` entry changes what its core means (a row filter, a query-backed or `sql`-structured source, a SLayer-only field or metric the export renders into Ossie, or one restoring another definition than core's rendering), that content exports by the rules of [Datasets Without a Stored Form](#datasets-without-a-stored-form) instead.

**A single model exports verbatim.** When the datasource holds exactly one semantic model, none of whose datasets carries such `SLAYER` content, and no `--datasets` subset is given, the output is that document's stored text unchanged, comments included (converted to JSON only for a `.json` file); a split model exports its resolved document. With `--no-extensions` it is the same text with only its `SLAYER` entries removed; other vendors' entries and every other line are kept.

**Otherwise the export is merged.** The document holds every dataset, relationship and model-scoped metric of the datasource, by the one rule; a relationship between two models' datasets is a core relationship. Its `name` and `description` come from the datasource, except that a datasource holding exactly one semantic model exports that model's own `name`, `description`, `ai_context` and other vendors' extensions at the document root. A document-level `SLAYER` entry records each semantic model's `name`, `description`, `ai_context`, extensions and member names, so importing the export into an empty datasource restores each semantic model, the datasource model included; a dataset no recorded model holds goes to the datasource model. When two models hold relationships of the same name, each later one is exported as `<name>_2` (the first free number) and reported, and the entry records its stored name, which a re-import restores. Datasets are ordered by name, and the rest deterministically, so exporting unchanged content twice gives identical documents.

`slayer ossie-roundtrip <in> <out>` imports one document into scratch storage and exports it again, without touching your storage; a valid document none of whose `SLAYER` content changes its core comes back unchanged.

## Datasets Without a Stored Form

| SLayer | Ossie |
|---|---|
| the datasource | the document's `name` and `description` (or the semantic model the datasets were imported from, when they all share one) |
| a table-backed dataset | a dataset whose `source` is its table |
| a sql-mode dataset | a dataset whose `source` is its SQL |
| a dataset with row `filters` on its own fields | a query `source` selecting the rows where every filter holds |
| a query-backed dataset | a query `source` holding its generated SQL, with its variables at their defaults |
| a field reading only its own dataset | a field whose expression reads the source's physical columns (other fields of the dataset expanded) |
| a field with a `filter` | a field `CASE WHEN <filter> THEN <value> END`, masked in every position |
| `primary_key`, `unique_keys` | `primary_key`, `unique_keys`; a key over a field core cannot hold travels in the `SLAYER` entry |
| a relationship | its own relationship in its declared direction, with `cardinality` (`OneToMany` or `OneToOne`; a many-to-one one carries none), also beside another relationship on the same keys |
| a metric whose aggregates all read one dataset | a metric on that dataset |
| a metric whose aggregates read different datasets | a model-scoped metric with `dataset.field` references, and `AGG(dataset.metric)` for each metric it uses |
| display label, Ossie `label`, `description`, `ai_context` | `display_name`, `label`, `description`, `ai_context` |
| `hidden`, `group_labels`, `default_aggregation`, `default_time_granularity`, `desired_direction` | `extended_metadata` |

Field types map to `datatype` as `String`, `Integer`, `Decimal`, `Float`, `Boolean`, `Date`, and `DateTime` or `DateTimeTz`; a `Decimal` is evaluated exactly ([exact decimals](../database-support.md#exact-decimals)). A field's `dimension` is written as the field carries it.

Each aggregate in a metric is evaluated over the rows of the one dataset it reads, which is Ossie's component semantics. So `sum(customers.discount)` on `orders` becomes `SUM(discount)` on `customers` and covers every customer, including customers with no orders. In a dataset-scoped metric, references to other metrics are expanded (`revenue / n` becomes `SUM(amount) / COUNT(*)`); in a model-scoped one, each becomes `AGG` of the referenced metric's exported dataset metric (`revenue / count_distinct(customers.id)` becomes `AGG(orders.revenue) / COUNT(DISTINCT customers.id)`). A stored model-scoped metric exports unchanged; one Ossie does not define (it reads another model-scoped metric) travels only in the `SLAYER` entry. So does a metric over several datasets that counts rows with `*` (`sum(amount) / count(customers.*)`), because a model-scoped `COUNT(*)` names no dataset. Percentiles and medians use the standard `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)` on every database, a discrete percentile `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)`, and `sum_distinct` `SUM(DISTINCT x)`.

## Expressions

Each form of a field's expression exports as itself: its portable `sql` as `sql`, each `nonportable_dialects` entry with its text, and an entry for the datasource's dialect (or a field `sql` not yet converted) under that dialect's token (`POSTGRES`, `DUCKDB`, `TSQL`, …). A path to another field of the dataset is replaced by that field's definition; the result stays portable `sql` only when every replaced part is portable, else it becomes the datasource's entry. Datasource SQL is never written as portable `sql`. A source's expression is written in the datasource's dialect. Metric expressions are always standard portable SQL, except an approximate distinct count or percentile, which has no portable value, and a DISTINCT average, which Ossie does not define: each is written only in the datasource's dialect. A metric holding `ARRAY_AGG`, which `OSSIE_SQL_2026` does not define, is one `ANSI_SQL` entry, never portable `sql` or a datasource entry (the own `ARRAY_AGG` of Snowflake, Spark and Databricks drops NULLs); beside a construct only a datasource entry holds, it stays SLayer-only. A time bucket in a metric exports as `DATE_TRUNC('<UNIT>', CAST(x AS TIMESTAMP))`, cast to `DATE` when the bucket is a date; a Sunday week and `date_add` export through `DATEADD`. A datasource-dialect metric entry is written only when SLayer reads it back and it calls none of SLayer's own functions, so a measure bucketing by a custom granularity travels only in the `SLAYER` extension.

## The SLAYER Extension

Each exported dataset, field, metric and relationship carries one `nonportable_extensions` entry with `vendor_name: SLAYER`. Its `data` is a versioned payload object (version 4, a field's definition under `expression`; versions 1 to 3 still import) of what Ossie has no place for:

- join types, names, cardinalities (an unset one included), `trusted` flags and the dataset that declares each relationship
- metric expressions, home datasets and types
- field types, formats, granularities, allowed aggregations and filters
- dataset sources (table or SQL plus filters, or saved queries plus variables), access tags, custom aggregations, enforced keys, and SLayer-only fields and metrics

SLayer-only fields read joined datasets. A comparison with an instant (`ts <= '2024-04-10'`, a date being its midnight) exports as written. A field or measure holding an Ossie window function exports as written (`RANK() OVER (ORDER BY SUM(amount) DESC)` as a metric), unless its exported text would nest a window inside another or it holds a SLayer-only operand; `first` / `last` never export as `FIRST_VALUE` / `LAST_VALUE`. SLayer-only metrics are transforms (`change_pct`, `cumsum`, …), comparisons with a period or relative token (`ts in '2025-Q1'`, `ts >= 'last month'`), `first`/`last`, windowed or partitioned aggregates, aggregates reading several datasets, and metrics whose route to another dataset is ambiguous. Each payload records a fingerprint of the Ossie content it was written with. On every load SLayer applies the payload only where the Ossie content is unedited; where a third party edited it, the Ossie content wins and `inspect` shows a load warning on the entity. Other vendors' extensions recorded on imported entities and documents are written back unchanged, with or without `--no-extensions`; one whose `data` is not a JSON object is reported and omitted. A YAML export quotes every string a YAML 1.1 or 1.2 loader would read as a number, boolean, null or date.

## Without Extensions

`--no-extensions` writes plain Ossie. Every entity that exists only in the extension is reported as not exported. Exported entities that a plain Ossie reader cannot restore exactly, such as a one-to-one, one-to-many, inner-join or trusted relationship, or a metric exported away from its dataset, are reported as lossy: a plain Ossie relationship imports untrusted. A dataset with access tags is not exported, because re-importing it without its tags would make it public.

## Export Report

Every report entry names its entity, a reason and a workaround. Severity `dropped` means the entity is not exported: a many-to-many relationship, a relationship whose cardinality its keys cannot prove, a dataset filtered on a joined dataset, or anything needing a dataset outside `--datasets`. Severity `info` marks content carried only in the extension (category `extension_only`) or exported lossily (category `lossy`). Connection details, memories and sampled values are never exported.
