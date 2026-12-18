## Why

A model-scoped metric that calls an aggregation a dataset declares, such as `doubled_total(orders.amount)`, is refused at load ("reads orders.amount outside an aggregate") and when authored, though query binding evaluates it. The model-metric analyses count only built-in aggregate calls, while query binding also accepts the declared ones, so two notions of "aggregate call" must agree by hand. Nothing checks a metric of either kind against the declarations of the dataset owning the aggregated value at load or save, though every query enforces it.

## What Changes

- A model-scoped metric calling an aggregation a dataset of its document declares loads without a warning, saves through `edit_semantic_model`, and evaluates, also under `conformance="ossie-l3"`. The call is recognised by its written name, whatever sqlglot parses it to, including a name shared with a scalar function, a parameterised call, a `FILTER`ed call and a call nested in a built-in aggregate.
- An authored model-scoped metric calling a declared aggregation is stored only in the document's `SLAYER` extension.
- A dataset-scoped or model-scoped metric calling an aggregation that a dataset of the document declares, but the dataset owning the aggregated value does not (or declares ambiguously by case), loads not evaluable with a warning naming the aggregation and that dataset. A save SLayer authors adding such a metric is refused with the same typed error a query raises.
- A model-scoped metric applying a declared aggregation under `OVER` loads not evaluable with the reason queries give.
- A document no longer fails to load because an expression's text holds `FILTER` over a function sqlglot does not know.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/semantic-model-documents`: "Entities SLayer cannot evaluate yet still load" defines an aggregate to include a declared aggregation's call, adds the metric calling an aggregation its owning dataset does not declare, and adds the scenarios.
- `queries/model-scoped-metrics`: "References inside a model-scoped metric read like a query" makes a declared aggregation's call an aggregate call and stores an authored one in the `SLAYER` extension.

## Impact

- `slayer/storage/model_metric_rules.py`: one aggregate-call predicate and one ownership check; `DocumentScope` and `check_model_metric`.
- `slayer/storage/semantic_models.py`: the model-scoped metric analysis and the dataset-metric pass at load.
- `slayer/storage/base.py`: `validate_for_save` (dataset metrics) and `edit_semantic_model` (model-scoped metrics).
- `slayer/sql/ossie_dialects.py`: the expression digest's normalisation.
- Docs: `docs/concepts/semantic-models.md`, `docs/concepts/datasets.md`.
- Open PR #789 (DEV-2464) touches the same load path; whichever merges second reconciles (see tasks).
