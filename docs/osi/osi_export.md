# Export to Ossie

Export your datasets as an [Ossie](https://github.com/apache/ossie) document, and other tools can read what you built
in SLayer. Ossie, also called OSI, is the open standard for semantic models.

One command writes the datasets of one datasource to one YAML or JSON file. It also reports anything Ossie cannot
hold. To bring the file back, [import it](osi_import.md).

!!! example "How it works"

    ```bash
    slayer export-osi --datasource jaffle_shop --out jaffle_shop.osi.yaml
    ```

    ```text
    Exported 10 datasets to jaffle_shop.osi.yaml

    Export report:
    ## extension_only (1)
      - [info] customers: Field 'loyalty_tier' on 'customers' reads a joined dataset; it travels only in the SLAYER extension.
          workaround: Re-import the document with `slayer import-osi` to restore it; other Ossie tools do not see it.

    ## relationship (1)
      - [dropped] products: Relationship 'promotions' from 'products' to 'promotions' is many-to-many, which Ossie relationships cannot express; not exported.
          workaround: Model the bridge as its own dataset with many-to-one relationships to both sides.
    ```

    The file starts like this:

    ```yaml
    version: '0.3.0.dev0'
    name: jaffle_shop
    description: Jaffle Shop demo (synthetic data via jafgen)
    datasets:
    - name: customers
      source: customers
      fields:
      - name: id
        expression:
          sql: id
        datatype: String
        display_name: Customer ID
      # ... more fields and datasets
    ```

## What the file holds

- **The datasets** of the datasource, with their fields, keys and metrics.
- **The relationships** between them.
- **Model-scoped metrics**: metrics that read more than one dataset.
- **A `SLAYER` entry** on each dataset, field, metric and relationship. It holds what Ossie has no place for, such as
  formats and row filters. Other tools ignore it, and SLayer reads it back on import.

When the datasource holds a single [semantic model](../concepts/semantic-models.md) and nothing SLayer-only changes
its meaning, you get that model's stored text unchanged, comments included. Otherwise SLayer merges all the
datasource's models into one document. Its `SLAYER` entry lets an import split it back into the same models.

## Examples

All but the ontology example run on the bundled demo.

### Some datasets, as JSON

A file name ending in `.json` gives JSON. Relationships to datasets you leave out are dropped and reported.

```bash
slayer export-osi --datasource jaffle_shop --datasets orders customers --out shop.osi.json
```

### Plain Ossie

`--no-extensions` leaves out the `SLAYER` entries. Anything that exists only in them is reported as not exported.

```bash
slayer export-osi --datasource jaffle_shop --no-extensions --out plain.osi.yaml
```

### One file per dataset

`--layout split` writes a folder: one model document, and one document per dataset. It never overwrites a file.

```bash
slayer export-osi --datasource jaffle_shop --layout split --out jaffle_shop/
```

```text
customers.dataset.yaml  items.dataset.yaml  jaffle_shop.semantic_model.yaml  orders.dataset.yaml  ...
```

### An ontology or a mapping

Each exports as its stored text. A mapping needs its `--datasource`.

```bash
slayer export-osi --ontology Flights --out flights.ontology.yaml
slayer export-osi --mapping flights_mapping --datasource flights --out flights.mapping.yaml
```

### Check a round trip

`slayer ossie-roundtrip` imports a document and exports it again, without touching your storage. Compare the two files
to see what SLayer keeps.

```bash
slayer ossie-roundtrip shop.osi.yaml returned.osi.yaml
diff shop.osi.yaml returned.osi.yaml
```

For the document on [Import from Ossie](osi_import.md), `diff` prints nothing: the file comes back unchanged.

## How SLayer maps to Ossie

| SLayer | Ossie |
|--------|-------|
| The datasource's name and description | The document's `name` and `description`. |
| A dataset on a table | A dataset whose `source` is the table. |
| A dataset on a SQL query | A dataset whose `source` is the SQL. |
| A dataset on a saved query | A dataset whose `source` is the generated SQL, with variables at their defaults. |
| A [composite dataset](../concepts/composite-datasets.md) | A dataset with the composite's own fields. Its members and what they expose are in its `SLAYER` entry, so an import brings it back as a composite. |
| A dataset's `filters` | A `source` that selects only the rows that pass. |
| A field | A field whose expression reads the source's columns. |
| A field's `filter` | `CASE WHEN <filter> THEN <value> END`. |
| `primary_key`, `unique_keys` | `primary_key`, `unique_keys`. |
| A relationship | A relationship. A many-to-one relationship has no `cardinality` key. Others get `OneToMany` or `OneToOne`. |
| A metric on one dataset | A metric on that dataset, in standard SQL: `count_distinct(id)` becomes `COUNT(DISTINCT id)`. |
| A metric over several datasets | A model-scoped metric, such as `AGG(orders.revenue) / COUNT(DISTINCT customers.id)`. |
| `label`, `description`, `ai_context` | `display_name`, `description`, `ai_context`. |
| `hidden`, `group_labels`, `desired_direction` and other hints | `extended_metadata`. |

Data types export as `String`, `Integer`, `Decimal`, `Float`, `Boolean`, `Date`, and `DateTime` or `DateTimeTz`. A
`Decimal` stays [exact](../database-support.md#exact-decimals). A list field exports as `Opaque`, with its list type in
the `SLAYER` entry.

## What does not export

The report lists each item with a workaround.

| Item | What happens |
|------|--------------|
| A many-to-many relationship | Dropped. Ossie relationships cannot hold it. |
| A relationship with no cardinality whose keys are not unique on either side | Dropped. |
| A dataset filtered on a joined dataset | Dropped. |
| Anything that needs a dataset left out by `--datasets` | Dropped. |
| A field that reads a joined dataset, a transform such as `cumsum`, `first` or `last` | Kept only in the `SLAYER` entry. Dropped with `--no-extensions`. |
| An inner-join or trusted relationship, with `--no-extensions` | Exported, but imports back as a plain left join. |
| A dataset with access tags, with `--no-extensions` | Dropped, so that it does not become public. |
| A composite dataset, with `--no-extensions` | Exported as a dataset on the SQL of its rows, one column per field of the composite. Its members, bindings and exposure are not exported. |
| A composite dataset with no field of its own, with `--no-extensions` | Dropped. Flatten a member to give it columns. |

Connections, memories and sampled values are never exported.

## Reference

### Command

```text
slayer export-osi --out PATH (--datasource NAME | --ontology NAME) [options]
```

| Flag | What it does |
|------|--------------|
| `--datasource NAME` | The datasource to export. With `--mapping`, the datasource that holds the mapping. |
| `--out PATH` | Required. The file to write: JSON when it ends in `.json`, YAML otherwise. With `--layout split`, a folder. |
| `--datasets NAME ...` | Exports only these datasets. |
| `--layout flat` or `split` | `flat` writes one file. `split` writes one model document plus one per dataset. Default `flat`. |
| `--no-extensions` | Leaves out the `SLAYER` entries, for plain Ossie. |
| `--ontology NAME` | Exports this stored ontology instead. |
| `--mapping NAME` | Exports this stored mapping of `--datasource` instead. |
| `--storage PATH` | The storage folder or `.db` file. Default: `$SLAYER_STORAGE`, then the platform data folder. |
| `--debug` | Shows the full traceback when the command fails. |

`slayer ossie-roundtrip <input> <output>` takes a document to import and a file to write.

### Report

Each line names an entity, what happened and a workaround.

| Severity | What it means |
|----------|---------------|
| `dropped` | Not exported. |
| `info` | Exported, but only in the `SLAYER` entry or not exactly as stored. |

## Worth knowing

- **Other vendors' extensions come back unchanged**, with or without `--no-extensions`.
- **An edit by another tool wins.** If someone changes an entity's Ossie content, SLayer ignores that entity's
  `SLAYER` entry on load. `inspect` shows a warning.
- **The same content exports the same file.** Datasets are sorted by name, so you can diff two exports.
- **A metric over another dataset counts all of that dataset's rows.** `sum(customers.discount)` on `orders`
  exports as `SUM(discount)` on `customers`, so it covers customers with no orders too.

## See also

- [Import from Ossie](osi_import.md): the reverse.
- [Semantic models](../concepts/semantic-models.md): how SLayer stores Ossie documents.
- [CLI reference](../reference/cli.md#slayer-export-osi).
