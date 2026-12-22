# Import from Ossie

If you have [Ossie](https://github.com/apache/ossie) documents from another tool, one command makes their datasets and
metrics ready for your agent to query through MCP. Ossie, also called OSI, is the open standard for semantic models.

SLayer stores each document as written, as a [semantic model](../concepts/semantic-models.md). It does not convert
it, so its text stays as you wrote it, comments included.

!!! example "How it works"

    Here is a small document over the demo's `orders` table:

    ```yaml
    # shop.osi.yaml
    version: "0.3.0.dev0"
    name: shop
    datasets:
      - name: shop_orders
        source: orders
        primary_key: [id]
        fields:
          - name: id
            expression: {sql: id}
          - name: status
            expression: {sql: status}
            datatype: String
          - name: order_total
            expression: {sql: order_total}
            datatype: Decimal
        metrics:
          - name: revenue
            expression: {sql: SUM(order_total)}
    ```

    ```bash
    slayer import-osi shop.osi.yaml --datasource jaffle_shop
    ```

    ```text
    Stored semantic model: shop

    Done: 1 stored, 0 refused
    ```

    Your agent can now query it like any other dataset:

    <!-- doc-check: needs-setup -->
    ```json
    {"dimensions": ["shop_orders.status"], "metrics": ["shop_orders.revenue"]}
    ```

    | shop_orders.status | shop_orders.revenue |
    |--------------------|---------------------|
    | cancelled | 92078.95 |
    | completed | 2725433.72 |
    | refunded | 212185.13 |

## Steps

1. **Configure the datasource.** An Ossie document has no connection. It belongs to the datasource you import it
   into, so that datasource must exist.
2. **Run the import** on a file or a folder. SLayer reads every `.yaml`, `.yml` and `.json` file.
3. **Read the output.** It lists each stored document, then a report, then how many were stored and refused.

Importing a current document never connects to the database. The command exits with an error when any file was
refused, but the other files are still stored.

## What you can import

| Document | What SLayer does |
|----------|------------------|
| A current document, `version: 0.3.0.dev0` | Checks it and stores it unchanged. |
| A split model: a model document whose `datasets` point to dataset documents | Imports it with the dataset documents in its folder, and keeps it split. |
| An earlier version: `1.0`, `0.1.0`, `0.1.1` or `0.2.0.dev0` | Upgrades it to `0.3.0.dev0`, then stores it. |
| A legacy document with models under `semantic_model` | Stores one document per model. This upgrade reads the tables, so the database must be reachable. |
| Legacy `custom_extensions`, from SLayer 1.8 exports | Reads them as `nonportable_extensions`. |
| An ontology, with root `concepts` | Stores it once for the whole store. See [Ontologies](../concepts/ontologies.md). |
| A mapping, with root `concept_mappings` | Stores it in `--datasource`. |
| An ontology with embedded `ontology_mappings` | Stores each entry as its own mapping. |
| A merged export from [`slayer export-osi`](osi_export.md) | Splits it back into the semantic models it came from. |

A mapping can use an ontology or a model from the same import, whatever the order of the files.

## Examples

These run on the bundled demo, after the import above.

### Upgrade an earlier version

The report lists each change.

```text
Stored semantic model: shop_old

Import report:
[upgraded] shop_old: version 0.1.1 upgraded to 0.3.0.dev0

Done: 1 stored, 0 refused
```

### Replace a document

Importing a document with the same `name` replaces the stored one.

```text
Stored semantic model: shop

Import report:
[replaced] shop: semantic model 'shop' replaced

Done: 1 stored, 0 refused
```

### A refused document

A document that is not valid Ossie stores nothing. The report lists every reason.

```text
Import report:
Refused bad.yaml:
  - dataset 'bad_orders', field 'order_total': unknown key 'colour'; Ossie 0.3.0.dev0 does not define it

Done: 0 stored, 1 refused
```

The common reasons:

- a key Ossie does not define, or an unknown `version`
- a name used twice, or a key or relationship that names a field or dataset the document lacks
- an expression with neither `sql` nor a `nonportable_dialects` entry
- an extension whose `data` is not a JSON object
- a YAML or JSON key repeated in the same object
- a dataset or model-scoped metric name that another document of the datasource already uses. See
  [one namespace per datasource](../concepts/semantic-models.md#one-namespace-per-datasource).

## Reference

### Command

```text
slayer import-osi <osi_path> --datasource NAME [--storage PATH]
```

| Argument or flag | What it does |
|------------------|--------------|
| `osi_path` | An Ossie document, or a folder of them. |
| `--datasource NAME` | Required. The configured datasource the documents belong to. |
| `--storage PATH` | The storage folder or `.db` file. Default: `$SLAYER_STORAGE`, then the platform data folder. |
| `--debug` | Shows the full traceback when the command fails. |

### Report

Each report line names its document and entity.

| Kind | What it tells you |
|------|-------------------|
| `upgraded` | An earlier version was upgraded to `0.3.0.dev0`. |
| `legacy_extensions` | Legacy `custom_extensions` were read as `nonportable_extensions`. |
| `split` | A legacy model, or a model of a merged export, was stored as its own document. |
| `datasource_model` | A dataset of a merged export was stored in the datasource's own model. |
| `field_added` | A column of a legacy dataset was added as a field. |
| `qualified` | A legacy model-level metric got its dataset name, as in `SUM(orders.amount)`. |
| `not_evaluable` | SLayer [cannot run this entity yet](../concepts/semantic-models.md#what-loads-but-cannot-be-evaluated-yet). It is stored, and fails only when a query reads it. |
| `replaced` | A stored document with the same name was replaced. |
| `moved_metric` | A metric from a SLayer 1.x import is now a model-scoped metric. |
| `unexpressed` | A field of a replaced 1.x dataset is not in the new document. Its settings were not carried over. |
| `not_checked` | A mapping's expression has an unknown type, so it was not checked against its concept. |
| `validity_warning` | A warning on a valid document, such as an expression in a dialect SLayer does not check. |
| `not_imported` | A dataset document that no imported model points to. |

## Worth knowing

- **A field without a `datatype` gets its type from the database** before the first query that reads it.
- **Re-importing a document from SLayer 1.x replaces its datasets.** Its model-level metrics become model-scoped
  metrics, queried by bare name, such as `revenue_per_customer`. Dataset names stay the same.
- **Your agent sees the document's `ai_context`.** It shows in `inspect` and `search`, next to descriptions.
- **`dimension.is_time` decides whether a field is a time dimension.** Without it, every date or time field is one.
  With `is_time: false`, a date field cannot be the dataset's default time dimension. Queries can still group it by
  period.
- **Any name imports**, such as `Order Status`. Write an unusual name in double quotes in a query:
  `shop_orders."Order Status"`. The result key keeps the quotes.

## See also

- [Semantic models](../concepts/semantic-models.md): how a stored document behaves.
- [Export to Ossie](osi_export.md): the reverse.
- [From OSI to SLayer](../examples/13_osi_import/osi_import.md): the tutorial.
- [CLI reference](../reference/cli.md#slayer-import-osi).
