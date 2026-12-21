# Move a dbt project to SLayer

In this tutorial, you turn a real dbt [MetricFlow](https://docs.getdbt.com/docs/build/about-metricflow) project into
SLayer datasets, then answer two of its questions. At the end, both answers match the project's own reference SQL.

The project is the [ACME Insurance benchmark](https://github.com/dbt-labs/semantic-layer-llm-benchmarking) from
dbt Labs. The [notebook](https://github.com/MotleyAI/slayer/blob/main/docs/examples/11_dbt_metricflow/dbt_metricflow_nb.ipynb) runs every step in Python. Its first run needs network access to
fetch a few MB.

## 1. Get the data

The notebook fetches the dbt project at a fixed commit and loads its CSV files into a local DuckDB file. Everything
lands in a `.cache/` folder next to the notebook.

You should see:

```text
Cloned dbt project @ e4bdee5baeaa and loaded ACME CSVs into DuckDB.
```

## 2. Convert the dbt definitions

The notebook converts the project's `semantic_models` and `metrics`. Each semantic model becomes a dataset, and each
metric becomes a metric on its dataset.

```text
Converted 28 SLayer datasets (0 metrics could not be converted).
```

## 3. Count the claims

!!! note "Illustrative schema"
    The `claim` dataset comes from the ACME project in step 2, not from the demo.

```json
{"population": "claim", "metrics": ["count(claim.*)"]}
```

| claim._count |
|--------------|
| 2 |

The reference SQL, `SELECT COUNT(*) FROM claim`, also returns 2.

## 4. Total loss by claim number

`total_loss_amount` adds two dbt metrics, and each of them has its own filter. The claim number lives on another
dataset, and the relationship from dbt's entities reaches it.

!!! note "Illustrative schema"
    The `claim_amount` dataset comes from the ACME project in step 2, not from the demo.

```json
{
  "population": "claim_amount",
  "metrics": [{"metric": "claim_amount.total_loss_amount", "alias": "LossAmount"}],
  "dimensions": ["claim_amount.claim.company_claim_number"],
  "order": [{"field": "claim_amount.claim.company_claim_number"}]
}
```

| claim_amount.claim.company_claim_number | LossAmount |
|-----------------------------------------|------------|
| 12312701 | 2200.0 |
| 12312702 | 4400.0 |

The benchmark's reference SQL needs four joins to get the same two rows.

## Next

- [Import from dbt](../../dbt/dbt_import.md): what each dbt part becomes, and `slayer import-dbt` for your own
  project.
- [SLayer vs dbt](../../dbt/slayer_vs_dbt.md): how the two compare.
