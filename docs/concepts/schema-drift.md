# Schema drift

Schema drift is a change in your database that your datasets do not know about. A column is dropped or renamed, a
table goes away, or a column changes type. The datasets still reference the old columns, so queries that read them fail.

Your agent checks for drift with the MCP tool `validate_datasets`, and you check with `slayer validate-datasets`.
You get a report: the fields, metrics and datasets that no longer match the database, and what to remove. From the
CLI you can then apply the fix.

!!! example "How it works"

    Say someone renames the `cost` column of the demo's `supplies` table to `unit_cost`:

    ```bash
    slayer validate-datasets --dataset supplies
    ```

    ```text
    EDIT DATASET: supplies (datasource: jaffle_shop)
      drop fields: cost
      drop metrics: total_supply_cost, avg_unit_cost
        - field:cost: Live column 'cost' not found
        - metric:total_supply_cost: Expression 'sum(cost)' references dropped field supplies.'cost'
        - metric:avg_unit_cost: Expression 'avg(cost)' references dropped field supplies.'cost'

    Relationship safety
      [jaffle_shop] supplies → products: Relationship supplies → products is provably to-one; the reverse hop products → supplies fans out.
    ```

    The two metrics are on the list because they read `cost`. The check only reads. Nothing changes until you apply it.

## The parts

- **The report** lists what no longer matches, one entry per dataset.
- **Deletes** are the fields, metrics, relationships, filters or whole datasets to remove.
- **Findings** are problems SLayer reports but does not delete, such as a column whose type changed.
- **Cleanup** applies the deletes. It is the CLI flag `--force-clean`.
- **The query-time check** runs when a query fails. It tells you which dataset drifted.

## Examples

These outputs come from the bundled demo after changes to its database.
[Worked example: schema drift](../examples/schema-drift.md) walks through the whole loop.

### Fix a renamed column

A renamed column shows up as a removed one. Point the field at the new column, and the field and its metrics keep
working:

```yaml
- name: cost
  expression:
    sql: unit_cost
```

### Apply the deletes

Use this when the data is gone. `--force-clean` prints the report, asks to confirm, then edits the datasets. `--yes`
skips the question.

```bash
slayer validate-datasets --datasource jaffle_shop --force-clean --yes
```

```text
...
Applied 1 entry/entries.

✓ no remaining drift
```

### A column that changed type

A changed type is a finding, not a delete. Fix it yourself: set the field's `datatype`, or re-ingest when the report
says so.

```text
RE-TYPE: Field 'supplies.perishable' is stored as String but its live column is BOOLEAN (Boolean); set the field's type to Boolean.
```

### A table that is gone

The whole dataset goes on the list.

```text
DELETE DATASET: tweets (datasource: jaffle_shop)
    - dataset:tweets: Live table 'tweets' not found in datasource 'jaffle_shop'
```

### A query that hits drift

When a query fails, SLayer checks the datasets it read. If drift explains the failure, the error says so:

```text
Error: Schema drift detected on datasets ['supplies']. Run validate_datasets to inspect the 1 pending delete(s). Original error: ...
```

Over REST, the same failure returns HTTP 422 with a `schema_drift` error. It lists the `datasets` and their
`to_delete` entries.

### The report as JSON

`--format json` returns one object with `drift`, `relationship_safety` and `cardinality`.

```bash
slayer validate-datasets --dataset supplies --format json
```

## Pick up new columns

Drift checks only remove what is gone. To add columns that are new in the database, re-run
[ingestion](ingestion.md):

```bash
slayer ingest --datasource jaffle_shop
```

```text
Updated: supplies (+fields: unit_cost)
```

Re-ingesting adds new fields and relationships. It keeps your descriptions, labels and metrics, and it never deletes.
It also prints any drift still pending.

## Reference

### Where to run it

| Interface | Check | Apply |
|-----------|-------|-------|
| CLI | `slayer validate-datasets` | `slayer validate-datasets --force-clean` |
| MCP | `validate_datasets`, with optional `data_source` | Not available. |
| REST | `POST /validate-datasets`, body `{"data_source": ...}` | Not available. |
| [Python](../reference/python-client.md#the-query-engine) | `engine.validate_datasets()` | `engine.apply_drift_deletes()` |

### CLI flags

| Flag | What it does |
|------|--------------|
| `--datasource X` | Checks one datasource. Default: all of them. |
| `--dataset D` | Limits the report, and the cleanup, to one dataset. |
| `--format` | `text` (default) or `json`. `json` cannot be used with `--force-clean`. |
| `--force-clean` | Applies the deletes after asking. Also writes in the types of [untyped fields](#untyped-findings). |
| `-y`, `--yes` | With `--force-clean`, skips the question. |
| `--cardinality` | Also measures each relationship's [cardinality](datasets.md#relationship-cardinality) from the data. It scans whole tables. |
| `--persist-cardinality` | Saves the measured cardinality on each relationship. Implies `--cardinality`. |
| `--storage` | Where the datasets are stored. |
| `--debug` | Shows the full traceback on failure. |

The text report ends with a `Relationship safety` section. It says whether each join can repeat rows.

The command exits with 0 whenever it produces a report, drift or not. It exits with 1 when it cannot do its job: an
unknown datasource or dataset, a datasource it cannot check, or drift left after `--force-clean`. See the
[CLI reference](../reference/cli.md#slayer-validate-datasets) for the full output.

### What SLayer checks

| Dataset source | How it is checked |
|----------------|-------------------|
| A table `source` | Reads the table's columns and types. Checks each field's column, each relationship's key columns and target dataset, and each enforced key. |
| A query `source` | Runs the query with no rows and compares the result columns. If the query fails to run, the whole dataset is listed. |
| A query `source` with [variables](datasets.md#variables-in-dataset-sql) | Runs the query with the dataset's `query_variables` and nothing else. If a variable has no default outside a `{? ?}` block, the query is not run and it is listed as `source_not_checked`. |
| `source_queries` | Not checked directly. It goes on the list when something it reads is removed. |

SLayer compares types in broad groups: numbers, text, booleans and dates. A change inside a group is not drift.

### What a delete takes with it

Removing a field also removes what depends on it:

| Removed | Because |
|---------|---------|
| Fields | Their expression uses the field. |
| Metrics | Their expression uses the field or another removed metric. |
| Relationships | The field is one of their key columns, on either side. |
| [Keys](datasets.md#keys) | The field is one of their members. The whole key goes, listed as `primary_key:<fields>` or `unique_key:<fields>`. |
| Dataset filters | They use the field. They are listed in `remove_filters`. |
| Query-backed datasets | Their query reads the field or the dataset. |

An enforced key that the database no longer enforces is removed too. Its relationships stay.

An [`enforced_not_null`](datasets.md#cell-keys) entry is removed when its column now allows NULL, is gone, or is no
longer in a unique key. It is listed as `enforced_not_null:<field>`. If the database does not say whether a column
allows NULL, the entry stays. A field's own `not_null` is never removed.

### Report entries

| Entry | What it means | Applied by `--force-clean` |
|-------|---------------|----------------------------|
| `tool: edit_dataset` | Parts of a dataset to remove. | Yes. |
| `tool: delete_dataset` | A whole dataset to remove. | Yes. |
| `finding: retype` | A field's column has a new type. `remedy` says how to fix it. | No. |
| `finding: untyped` | A [semantic-model](semantic-models.md) field has no `datatype`. | Yes, it writes the type in. |
| `finding: narrowed_access` | The dataset reads datasets with [access tags](../configuration/storage-in-python.md#access-filtered-storage) its own tags do not cover. | No. |
| `finding: ontology` | A check against an [ontology](ontologies.md). | No. |
| `finding: source_not_checked` | The dataset's query needs a variable that has no default, so it was not run. `detail` says which. | No. |

When a dataset gets both kinds of delete, only the `delete_dataset` entry is listed.

### Delete entry keys

| Key | What it holds |
|-----|---------------|
| `tool` | `edit_dataset` or `delete_dataset`: the MCP tool that makes the change. |
| `dataset_name`, `data_source` | The dataset. |
| `remove` | Lists of `fields`, `metrics`, `aggregations`, `relationships`, `relationship_edges`, `enforced_keys` and `enforced_not_null` to remove. |
| `remove_filters` | Dataset filters to remove. |
| `reasons` | One `{target, reason}` per item, such as `field:cost` or `primary_key:id`. |

`relationships` names each relationship by its target dataset. `relationship_edges` gives each one exactly, as
`{to, name, from_columns, to_columns}`.

### Untyped fields

<a id="untyped-findings"></a>A field in a semantic model can leave out its `datatype`. It still works: SLayer reads
the type from the database when a query runs. The report lists each such field with its `live_type`.

`--force-clean` writes the type into the document and changes nothing else in it. A list column is written as
`datatype: Opaque` with a `SLAYER` entry for the list type. MCP and REST report these fields but do not write them.

## Worth knowing

- **A table SLayer cannot read is never listed as gone.** If SLayer cannot connect or cannot read a table, it lists
  nothing for that dataset.
- **A failed query names drift only if the query reads it.** Drift elsewhere leaves the database's own error.
- **On SQLite, a date field over a text column is not drift.** SQLite stores dates as text.

## See also

- [Worked example: schema drift](../examples/schema-drift.md): break a column, find it, fix it.
- [Datasets](datasets.md): what the report checks.
- [Ingestion](ingestion.md): how to add new columns.
- [CLI reference](../reference/cli.md#slayer-validate-datasets): every flag of `slayer validate-datasets`.
