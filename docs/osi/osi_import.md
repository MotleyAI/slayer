# Importing Ossie (OSI) Documents

SLayer imports [Ossie / Open Semantic Interchange](https://github.com/apache/ossie) (OSI) semantic-model documents natively: each valid document is stored as written, as a [semantic model](../concepts/semantic-models.md) of the datasource, and its datasets, relationships and metrics are queryable at once. Nothing is converted. Ossie [ontology and mapping documents](../concepts/ontologies.md) import too.

## Quick Start

```bash
slayer import-osi ./osi_configs --datasource my_postgres --storage ./slayer_data
```

This reads every `.yaml`/`.yml`/`.json` file in the path (a single file or a directory). The datasource must be configured, but it need not be reachable: importing a current-shape document never connects to the database. Each document is stored under the document's `name`; importing a document of a name that already exists replaces it.

The command prints each stored document, then a report, then a `stored / refused` tally. It exits non-zero when any file was refused; the other files are still stored.

From Python:

```python
from slayer.osi.importer import import_osi

result = await import_osi(storage=storage, path="./osi_configs", data_source="my_postgres", engine=engine)
result.stored           # names of the stored semantic models
result.ontologies       # names of the stored ontologies
result.mappings         # names of the stored mappings
print(result.render_report())
```

## Document Shapes

**Current documents.** A flat document declaring `version: 0.3.0.dev0` (`version`, `name`, `datasets`, and optionally `description`, `ai_context`, `relationships`, `metrics`, `nonportable_extensions`) is checked for Ossie validity and stored with its text unchanged, comments included.

**Split models.** A split model document (a `datasets` entry that is a reference, `{name, iri}`) imports with the dataset documents it references, given as its file or within its folder. It is resolved as Ossie's multi-file models define it: each `iri` names a file of the model document's own folder, compared exactly; that file is a dataset document (exactly `version`, equal to the model's, and `dataset`, named like the reference); and the resolved document must be valid. Any resolution error refuses the model whole, naming the files involved, and stores none of its files. The model is stored split, each text unchanged under its own file name; a name the datasource's folder already holds for another document is replaced by one the store derives, and the reference's `iri` is rewritten to it. A dataset document no imported model references is reported (`not_imported`) and not imported.

**Earlier flat documents.** A flat document declaring `1.0`, `0.1.0`, `0.1.1` or `0.2.0.dev0` is upgraded as Ossie's migration guidance prescribes (its `version` set to `0.3.0.dev0`, root-level `dialects` and `vendors` removed), then validated and stored. The report lists each change. Any other version is refused.

**Legacy wrapper documents.** A document whose models sit under `semantic_model` (an array or a single object) is split into one flat document per model. A legacy dataset exposed every source column, so the importer introspects each one and declares every source column no field declares as a field, typed from the database; this upgrade alone needs a reachable datasource. A model-level metric's bare reference that exactly one dataset declares is qualified (`SUM(amount)` becomes `SUM(orders.amount)`); an ambiguous one is stored as written and reported as not evaluable. The report lists each split, added field and rewritten metric.

**Legacy `custom_extensions`.** Entries under `custom_extensions`, whose `data` is a JSON string (SLayer 1.8 exports), are read at every level as `nonportable_extensions` entries with the decoded object, after the entity's own entries. The report holds one entry per document.

**Ontology and mapping documents.** An ontology (root `concepts`) is stored once per store, whatever `--datasource` names; a mapping (root `concept_mappings`, `ontology_ref` and `semantic_model_ref`) is stored in `--datasource`. Within one import, ontologies are imported first, semantic models next and mappings last, so a mapping resolves against the documents of the same import whatever the file order; a mapping whose ontology or semantic model was refused in the same import is refused too. Each is checked and stored as described in [Ontologies and mappings](../concepts/ontologies.md).

**Embedded `ontology_mappings`.** An ontology carrying the deprecated `ontology_mappings` is upgraded: each entry's inline semantic model is imported into `--datasource`, each entry becomes a standalone mapping named by the entry's `name`, and the ontology is stored without them. The report holds one `upgraded` entry. When any part is refused, nothing of the document is stored.

## Refused Documents

A document that is not valid Ossie stores nothing and is refused with every reason, each naming its entity:

- YAML or JSON text repeating a mapping key at any depth (each repeat named with its line; repeated `<<` merge directives are allowed), or holding a scalar YAML cannot build, such as `2024-02-30` (these are then the only reasons reported);
- a root mixing the flat and wrapper shapes, or holding none of a semantic-model, ontology or mapping document's root keys;
- an empty `semantic_model`, or a wrapper declaring `0.3.0.dev0` (whose documents are flat);
- a key Ossie does not define, or an unknown version;
- a duplicate name, compared as Ossie compares identifiers (any other non-empty name imports and is read double-quoted);
- a key or relationship naming an undeclared field, mismatched relationship key lengths, or a relationship naming a dataset outside the document;
- a metric reference that breaks Ossie's metric scoping;
- an expression with neither `sql` nor a `nonportable_dialects` entry;
- an extension whose `data` is not a JSON object (a list, a scalar, or an object holding a date, a timestamp, `.inf`/`.nan` or a non-string key at any depth);
- a dataset or model-scoped metric name already used by another document or a standalone dataset of the datasource ([one namespace per datasource](../concepts/semantic-models.md#one-namespace-per-datasource)).

## The Import Report

Each report entry names its document and entity:

| Kind | Meaning |
|---|---|
| `upgraded` | an earlier version upgraded to `0.3.0.dev0` |
| `legacy_extensions` | legacy `custom_extensions` read as `nonportable_extensions` |
| `split` | a legacy wrapper model, or a document of a merged export, stored as its own document |
| `field_added` | a legacy dataset's source column declared as a field |
| `qualified` | a legacy model-level metric's bare reference qualified |
| `not_evaluable` | an entity SLayer [cannot evaluate yet](../concepts/semantic-models.md#what-loads-but-cannot-be-evaluated-yet); it is stored and fails only when a query reads it |
| `replaced` | an existing document of the same name replaced |
| `moved_metric` | a 1.x-imported metric anchored on a dataset is now the document's model-scoped metric |
| `unexpressed` | a field of a replaced 1.x dataset that the document no longer declares; its settings were not carried |
| `standalone` | a dataset of a merged export stored as a standalone dataset |
| `not_checked` | a mapping's expressions whose type is unknown, so not checked against their concepts |
| `validity_warning` | an upstream validator warning: a dialect entry no check reads (an `OSSIE_SQL_2026` entry is opaque), or a dataset-scoped metric qualifier in a non-portable entry |
| `not_imported` | a dataset document no imported semantic model references |

Whether SLayer can evaluate an entity is never checked at import: upstream's TPC-DS example, for instance, is stored whole, and its window-function metrics evaluate. A `FIRST_VALUE` / `LAST_VALUE` window keeps its form: it is never rewritten into SLayer's `first` / `last`, which skip NULL ranking keys.

`CASE` and scalar functions around aggregates (`IFF(SUM(amount) > 0, SUM(amount), 0)`, `ZEROIFNULL(SUM(amount))`) evaluate as written in each result group. `ARRAY_AGG` has SQL's meaning (see [List fields](../concepts/filters.md#list-fields)): NULL inputs are elements and a group with no rows is NULL. A document stored before this meaning keeps `collect(x)`'s for each `ARRAY_AGG(DISTINCT x)` in its entities' `SLAYER` entries, its core text unchanged (`slayer storage upgrade`, or the first write to the datasource's documents, stores them); re-importing the document, or editing that core text elsewhere, drops them.

## Re-importing a 1.x Import

SLayer 1.x converted each document into standalone datasets and attached each model-level metric to an anchor dataset. Importing the same document again replaces those datasets with the native document:

- each anchored metric becomes the document's model-scoped metric, queried by bare name (`revenue_per_customer`, no longer `orders.revenue_per_customer`), and the report lists the move;
- SLayer-only settings added to the replaced datasets (formats, row filters, access tags, custom aggregations, extra metrics) are carried into `SLAYER` entries of the document, and fields' hidden flags into their core `extended_metadata`;
- dataset names are kept, so saved queries, stages and memories referring to them keep resolving.

Until re-imported, 1.x-converted datasets keep loading unchanged.

## Re-importing an Export

A document written by [`slayer export-osi`](osi_export.md) for a datasource holding several documents and standalone datasets records where each came from. Importing it into an empty datasource splits it back into the same documents and standalone datasets.

## After the Import

The stored document behaves as described in [Semantic models](../concepts/semantic-models.md): its datasets expose exactly their declared fields, a field without a `datatype` is typed from the live column at query time, `ai_context` at every level feeds search and `inspect` ([agent context](../concepts/datasets.md#agent-context)), `dimension.is_time` sets each field's [time role](../concepts/datasets.md#the-time-role), other vendors' extensions show in `inspect` and search, and dataset tools edit the document in place. A field reading a column the source lacks is [schema drift](../concepts/schema-drift.md), reported by `slayer validate-datasets`.
