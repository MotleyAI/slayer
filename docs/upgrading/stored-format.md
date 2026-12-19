# Upgrading to the Ossie stored format

From this release, the YAML and SQLite stores keep every dataset as an [Ossie](https://github.com/apache/ossie)
dataset inside an Ossie semantic model.

## What stays stable

Until SLayer follows Ossie 0.4.0, every later release loads a semantic-model, dataset, ontology or mapping document
stored in this format, with its `SLAYER` entries, as current:

- with no upgrade step and no upgrade warning;
- with the same meaning (a later release may only accept what this one refuses);
- re-saving an unchanged entity reproduces its stored text byte for byte.

The queries a `SLAYER` entry embeds, datasource configs, the datasource priority, memories and embeddings are not covered:
they keep their versioned upgrades, which every load applies; a form no 2.x release wrote upgrades with a deprecation
until SLayer 3.0 ([Pre-2.0 stored documents](2.0.md#pre-20-stored-documents)). A later change to this format is a new `SLAYER` payload
version that every later release reads. When SLayer adopts a newer Ossie version, a document declaring the earlier one
still loads as current; only a document a save changes is written in the newer version, and re-stamping the others is
an optional `slayer storage upgrade` step.

## What changes on disk

Each datasource's datasets, relationships and models are Ossie documents in one folder, laid out as Ossie
multi-file models (see [Semantic Models](../concepts/semantic-models.md#the-stored-format)):

```
semantic_models/shop/
  shop.semantic_model.yaml     # the datasource model: lists one dataset document per dataset
  orders.dataset.yaml
  customers.dataset.yaml
  sales.yaml                   # a 2.0 document keeps its file name
```

SQLite holds the same texts in its `documents` table. Datasource configs, the datasource priority, memories and
embeddings keep their storage.

Every Ossie construct is stored as Ossie defines it: `source` as a string or a structured `{kind: table, identifier}`,
dataset-level `primary_key` and `unique_keys` (composite keys included; a key naming a field core cannot hold in the dataset's `SLAYER` entry), `nonportable_extensions` and `ai_context` at
every level, `dimension.is_time`, every `expression.nonportable_dialects` entry, exact datatypes (`Decimal`, `Time`,
`DateTimeTz`), a field's and metric's display label as `display_name` and its `hidden`, `group_labels` and other
presentation attributes in `extended_metadata`, and names as written. SLayer-only content stays in each entity's
`SLAYER` entry, whose payload is now version 4 (a version-3 payload still reads; a field's `hidden` or a metric's label
it holds reads as core and moves there when the entity is next saved).

A `SLAYER` entry holds only what core does not: no key at its default value, and no entry at all for a named relationship
with default settings or a dataset metric core holds entirely. An entry written with default values still reads as its
minimal form.

A save writes only the entities it changes; every other entity keeps its stored text, and an edited entity keeps every
core key the edit does not touch, its `nonportable_dialects` entries included.

## Upgrading a store

```bash
slayer storage upgrade --storage ./slayer_data
```

Per datasource, the upgrade writes each 2.0 standalone dataset as a dataset document of the datasource model, then
removes its `models/<data_source>/<name>.yaml` file or `models` row. On the way, a dataset's `meta` entries
`osi_ai_context`, `osi_nonportable_extensions`, `osi_is_time` and `osi_unique_keys` become its core `ai_context`,
`nonportable_extensions`, `dimension.is_time` and `unique_keys` (an entry core rejects stays in its `SLAYER` entry, with a warning), and its `sql_table` becomes a `source` (each part
SLayer reads exactly, such as a mixed-case table name, quoted). A 2.0 document already named like its datasource
becomes the datasource model and gains a reference to each upgraded dataset at the end of its `datasets`; nothing else
of its text changes.

The upgrade compares each file or row it writes over with what it read; if one changed meanwhile, the datasource is left
as it was, the conflict is reported and the command exits 1, and a later run upgrades it. A dataset the upgrade refuses
stays as it was beside its upgraded siblings. An interrupted upgrade converges when run again.

**Field labels.** Ossie now separates a field's display label (`display_name`) from its `label`, a categorization. In a
datasource whose config was stored before this release (config `version` below 5), each field `label` with no
`display_name` keeps displaying: a load reads it as the display label, and the upgrade, or the first write to the
datasource's documents, copies it into `display_name` (the `label` kept) in every document and stamps the config
`version` 5. The copy runs once per datasource; a document imported after it reads its `label` as a categorization only.
`slayer storage upgrade --dry-run` shows the copy.

Until you upgrade, a store reads as before: each 2.0 standalone dataset loads as a dataset of its datasource model,
with a `stored_upgrade_needed` warning, and a load writes nothing. Saving such a dataset stores it in the new format.

## What you may notice

- **The datasource model is listed.** `semantic-models list`, `list_semantic_models` and `datasets_summary` show a model
  named like each datasource, holding the datasets no other model holds. Edit it like any model, for example to add
  model-scoped metrics over those datasets; it is created by its first dataset and deleted with its last.
- **A document `source` reads by Ossie's identifier rule.** An unquoted part of a table name folds as the database folds
  it. A 2.0 document with `source: public.Orders` on Postgres now reads the table `orders`; write `public."Orders"` to
  read `Orders`. Sources SLayer wrote or ingested are quoted and unaffected.
- **One export rule.** `slayer export-osi` exports every dataset's stored Ossie keys as stored. A document dataset
  carrying a SLayer row filter now exports as a query `source` returning only the rows where the filter holds, where 2.0
  copied its document verbatim.
- **Names are stored as written.** Any name loads and is referenced double-quoted, one starting with `__slayer_`
  included.
- **Keys of non-regular names are quoted.** A result key or stage column of a name that is not a regular identifier
  keeps the name as written: `customers."Full Name"` where SLayer returned `customers.Full_Name`, `orders."1st_max"`
  where it returned `orders.e_1st_max`. A query reading an old key keeps working with a deprecation warning until
  SLayer 3.0; stored queries and memories upgrade without it (a pre-2.0 one with
[its own deprecation](2.0.md#pre-20-stored-documents)).

## Relationship cardinality

An Ossie relationship now declares its `cardinality`: `ManyToOne` (the default when absent), `OneToMany` or `OneToOne`,
measured from `from` to `to`.

- SLayer writes and exports each relationship in its declared direction with this key. A one-to-many relationship is
  no longer flipped, and its `SLAYER` entry no longer carries a cardinality.
- A many-to-many or unset-cardinality relationship of a semantic-model document is held in its declaring dataset's
  `SLAYER` entry, not in the document's `relationships` list.
- A relationship entry written by 2.0 or 2.1 is read as the core key on load, and `slayer storage upgrade` stores it
  that way.

**Strict Layer 3 (`conformance="ossie-l3"`) only:** a one-to-one relationship now steps both ways, so a path that was
the only one can become one of two (`E_AMBIGUOUS_PATH`). A many-to-many or unset-cardinality relationship of a
document gives no step. SLayer's own queries are unaffected.

## The expression key `nonportable_dialects`

Ossie renamed an expression's `dialects` key to `nonportable_dialects`.

```yaml
expression:
  sql: "ROUND(amount, 2)"
  nonportable_dialects:
    - {dialect: POSTGRES, expression: "round(amount::numeric, 2)"}
```

`dialects` still reads as `nonportable_dialects`, with a deprecation warning, until SLayer 3.0; an expression carrying
both is refused. Stored documents and datasets upgrade in memory, and `slayer import-osi` converts the key with one
report entry per document.

## Ontologies stored by 2.1 to 2.3

SLayer 2.1 to 2.3 stored ontologies in the shape before Ossie 0.3.0: a root `ontology` list whose concepts declare their
name in `concept`. Such an ontology loads as the current shape (`concepts`, each concept's `name`) with a
`stored_upgrade_needed` warning, and its mappings resolve. `slayer storage upgrade` rewrites only those two keys, keeping
every other byte; editing the ontology also stores it in the current shape. Saving or importing an ontology in the old
shape is still refused.

## `METRIC` is reserved

`METRIC`, like `AGG`, is a reserved function name: a call `metric(…)` is refused, and so is a new custom aggregation
or custom granularity named `metric`. A stored aggregation named `metric` loads as `metric_aggregation`, with every call
to it renamed; a stored granularity named `metric` loads as `metric_granularity`. A field, a dataset metric or a
model-scoped metric may still be named `metric` or `agg`.

## Portable SQL is checked more strictly

The portable `sql` of a document (`OSSIE_SQL_2026`) no longer accepts vendor syntax. Write the portable form, or move
the text into a dialect entry:

| Refused | Write instead |
|---|---|
| `amount::int` | `CAST(amount AS int)` |
| `ARRAY[1, 2]`, `tags[1]` | `ARRAY(1, 2)`, or a dialect entry for a subscript |
| `{'a': 1}` | `STRUCT(...)`, or a dialect entry |
| `?`, `:name`, `@name` | a literal value |
| `name LIKE 'a!%' ESCAPE '!'` | a dialect entry |
| a bare `*` or `t.*` | a function argument, as in `COUNT(*)` |

An alias at the root of an expression (`amount AS total`, `price quantity`) is refused in every dialect. A stored
document holding one of these does not load until edited; the error names the document, the expression and the fix.
Fields and metrics saved through SLayer are written in the portable form, so `amount::int` is stored as
`CAST(amount AS int)`.

## `ai_context` and the time role

- **`ai_context` is an attribute.** A load no longer copies an entity's `ai_context` into `meta["osi_ai_context"]`; read
  the entity's `ai_context` (a dataset, field, metric or relationship), which holds the same value. A dataset given
  with `meta.osi_ai_context`, or a field with `meta.osi_is_time`, still reads it into `ai_context` / `dimension`;
  `meta.osi_ai_context` converts with a deprecation warning until 3.0.
- **`is_time: false` removes a field from the time axis.** A dataset's axis is a field with the
  [time role](../concepts/datasets.md#the-time-role) and a calendar type. Saving a `default_time_dimension` that names
  a field marked `dimension.is_time: false` is refused, and a dataset stored that way fails when a query needs its
  axis; remove the default or the flag.

## Rolling back

An upgraded store needs this release or later; a 2.0 install does not read the new layout. Keep a copy of the store
before upgrading if you may need to roll back.
