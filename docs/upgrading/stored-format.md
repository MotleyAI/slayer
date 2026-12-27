# Upgrading to the Ossie stored format

From SLayer 2.4, SLayer stores every dataset as an [Ossie](https://github.com/apache/ossie) document, inside a
semantic model. Read this page if you have a store from SLayer 1.x or from 2.0 to 2.3. A new store needs nothing.

Your old store keeps working. One command converts it. Coming from 1.x? Read [Upgrading to 2.0](2.0.md) first.

## What to do

1. **Copy your store.** An earlier release cannot read an upgraded store. See [Rolling back](#rolling-back).
2. **Preview the changes.**

    ```bash
    slayer storage upgrade --storage ./slayer_data --dry-run
    ```

3. **Upgrade.**

    ```bash
    slayer storage upgrade --storage ./slayer_data
    ```

You can wait with the upgrade. Until you run it, SLayer reads the old files as before and changes none of them. It
shows a `stored_upgrade_needed` warning for each old dataset. Saving a dataset stores that one in the new format.

The upgrade is safe to run again:

- If it is interrupted, run it again and it finishes the work.
- If a file changes while it runs, it leaves that datasource as it was, reports it and exits with code 1. Run it again.
- A dataset it cannot upgrade stays as it was. The others are upgraded.

## What changes on disk

Each datasource gets one folder. It holds one model document, and one document for each dataset. See
[Semantic models](../concepts/semantic-models.md#the-stored-format).

```
semantic_models/shop/
  shop.semantic_model.yaml     # the datasource's model: lists its datasets
  orders.dataset.yaml
  customers.dataset.yaml
  sales.yaml                   # a 2.0 document keeps its file name
```

A SQLite store keeps the same documents in its `documents` table. Datasources, the datasource priority, memories and
embeddings stay where they are.

The documents are plain Ossie, so other Ossie tools can read them. Settings that only SLayer has sit in a `SLAYER`
entry under `nonportable_extensions`.

| In a 2.0 store | After the upgrade |
|----------------|-------------------|
| `models/<data_source>/<name>.yaml`, or a row in `models` | A dataset document in the datasource's folder. The old file or row is removed. |
| A document named like its datasource | It becomes the datasource's model, and lists each upgraded dataset. |
| `sql_table: orders` | `source: orders`. A name the database would change, such as a mixed-case one, is quoted. |
| The `meta` entries `osi_ai_context`, `osi_nonportable_extensions`, `osi_is_time`, `osi_unique_keys` | The Ossie keys `ai_context`, `nonportable_extensions`, `dimension.is_time` and `unique_keys`. An entry that Ossie rejects stays in the `SLAYER` entry, with a warning. |
| A field's `label` | Kept, and copied to `display_name`. See [Field labels](#field-labels). |

## What you can rely on

A document stored in this format loads in every later release:

- with no upgrade step and no warning
- with the same meaning. A later release may accept more, never less.

This covers semantic models, datasets, ontologies and mappings, with their `SLAYER` entries. It holds until SLayer
moves to Ossie 0.4.0. After that move your documents still load. SLayer writes a document in the newer version only
when you save it, and `slayer storage upgrade` rewrites the rest if you want that.

A save rewrites only what you changed. Every other entity keeps its text exactly, so a diff shows only your edit.

The promise does not cover datasource configs, the datasource priority, memories, embeddings, or the saved queries
inside a `SLAYER` entry. SLayer still upgrades those when it reads them, as before. One written by 1.x loads with a
deprecation until SLayer 3.0: see [Pre-2.0 stored documents](2.0.md#pre-20-stored-documents).

## What you may notice

- **Each datasource has a model of its own name.** `semantic-models list`, `list_semantic_models` and
  `datasets_summary` show it. It holds the datasets that no other model holds. It appears with the
  datasource's first dataset and goes with its last. You can edit it like any model, for example to add
  model-scoped metrics.
- **Table names follow Ossie's rule.** An unquoted name is read as the database reads it. A 2.0 document with
  `source: public.Orders` on Postgres now reads the table `orders`. Write `public."Orders"` to read `Orders`. Sources
  that SLayer wrote or ingested are quoted already.
- **A dataset with a row filter exports differently.** `slayer export-osi` now writes it as a query `source` that
  returns only the rows the filter keeps. SLayer 2.0 copied the document as it was.
- **Any name works.** A dataset, field, metric or relationship loads whatever its name, even one with `.`, `:` or a
  space, or one that starts with `__slayer_`. Write such a name in double quotes: `customers."Full Name"`.
- **Result keys keep unusual names as written.** A name with a space or a leading digit stays as it is, in quotes.

    | Before | Now |
    |--------|-----|
    | `customers.Full_Name` | `customers."Full Name"` |
    | `orders.e_1st_max` | `orders."1st_max"` |

    The same holds for a stage's column names. A query that reads an old key still works, with a deprecation warning,
    until SLayer 3.0. Saved queries and memories are upgraded with no warning.

### Field labels

Ossie now has two keys. `display_name` is the label people see. `label` is a category.

In a store from before 2.4, your labels keep showing. SLayer copies each field `label` that has no
`display_name` into `display_name`, once per datasource. It does so at the upgrade, or the first time you save
something in that datasource. `slayer storage upgrade --dry-run` shows the copy.

A document you import after that is read as Ossie defines it: its `label` is a category only.

### Relationship cardinality

A relationship now has a `cardinality` key: `ManyToOne`, `OneToMany` or `OneToOne`, read from `from` to `to`.
Without the key it is `ManyToOne`.

- SLayer writes each relationship in the direction you declared. A one-to-many relationship is no longer flipped.
- A many-to-many relationship, or one with no cardinality, is kept in its dataset's `SLAYER` entry. It is not in the
  document's `relationships` list.
- A relationship that 2.0 or 2.1 wrote still loads. The upgrade stores it with the new key.

In strict [Ossie Layer 3](../interfaces/ossie-layer-3.md) mode, which `conformance="ossie"` turns on, a one-to-one
relationship can now be followed both ways. A query that had one path can then have two, and fails with
`E_AMBIGUOUS_PATH`. A many-to-many relationship, or one
with no cardinality, cannot be followed in that mode. SLayer's own queries are not affected.

### `ai_context` is a key of its own

A dataset, field, metric or relationship keeps its `ai_context` under that key. SLayer no longer copies it into
`meta["osi_ai_context"]`. Code that read the `meta` entry reads `ai_context` instead.

Input with `meta.osi_ai_context` still works until SLayer 3.0, with a deprecation warning.

## What you may need to change

### `is_time: false` takes a field off the time axis

A field marked `dimension.is_time: false` does not have the [time role](../concepts/datasets.md#the-time-role), so it
is never the dataset's time axis. If `default_time_dimension` names such a field, saving the dataset is refused. A stored dataset like that fails when a query needs its time axis. Remove the
default or the flag.

### `dialects` is now `nonportable_dialects`

Ossie renamed this key of an expression.

```yaml
expression:
  sql: "ROUND(amount, 2)"
  nonportable_dialects:
    - {dialect: POSTGRES, expression: "round(amount::numeric, 2)"}
```

`dialects` still works until SLayer 3.0, with a deprecation warning. An expression with both keys is refused.
`slayer import-osi` converts the key, and reports it once for each document.

### Ontologies stored by 2.1 to 2.3

These releases stored an ontology as a root `ontology` list, with each concept's name in `concept`. Ossie 0.3.0 uses
`concepts` and `name`.

An old ontology still loads, with a `stored_upgrade_needed` warning, and its mappings still work.
`slayer storage upgrade` rewrites the two keys and nothing else. Editing the ontology does the same. Saving or
importing a new ontology in the old shape is refused.

### `METRIC` is a reserved name

`METRIC`, like `AGG`, is now a function name that SLayer keeps for itself.

- A call `metric(…)` is refused.
- You cannot create a custom aggregation or a custom granularity named `metric`.
- A stored aggregation named `metric` loads as `metric_aggregation`, and SLayer renames every call to it.
- A stored granularity named `metric` loads as `metric_granularity`.
- A field or a metric can still be named `metric` or `agg`.

### Portable SQL is checked more strictly

The portable `sql` of a document no longer accepts one database's own syntax. Write the portable form, or move the
text into a `nonportable_dialects` entry.

| Refused | Write instead |
|---------|---------------|
| `amount::int` | `CAST(amount AS int)` |
| `ARRAY[1, 2]`, `tags[1]` | `ARRAY(1, 2)`, or a dialect entry for a subscript |
| `{'a': 1}` | `STRUCT(...)`, or a dialect entry |
| `?`, `:name`, `@name` | A literal value |
| `name LIKE 'a!%' ESCAPE '!'` | A dialect entry |
| A bare `*` or `t.*` | A function argument, as in `COUNT(*)` |
| An alias at the top of an expression, such as `amount AS total` | The expression without the alias. This is refused in dialect entries too. |

A stored document with one of these does not load until you edit it. The error names the document, the expression and
the fix. Fields and metrics that you save through SLayer are written in the portable form: `amount::int` is stored as
`CAST(amount AS int)`.

## Rolling back

An upgraded store needs SLayer 2.4 or later. SLayer 2.3 and earlier cannot read the new layout. To go back, restore the
copy of the store you made before the upgrade.

A dataset saved from a SLayer SQL statement is read without its query by a release older than the one that keeps the
statement. Before you roll back to one, save its query again as JSON stages alone, leaving `source_statement` out.
