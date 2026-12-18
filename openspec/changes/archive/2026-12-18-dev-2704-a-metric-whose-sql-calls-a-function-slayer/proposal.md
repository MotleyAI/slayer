## Why

A dataset metric whose `sql` calls a function SLayer does not know (`orders.unk = foo(amount)`) loads with no warning and saves through every door, then fails every query that reads it with `UnknownFunctionError`. A model-scoped `foo(orders.amount)` warns and is refused, but for a misleading reason ("outside an aggregate"). System principle 11 (fail at save time) requires such a definition to be refused when saved and warned when loaded.

## What Changes

- A dataset or model-scoped metric whose runnable text calls a function SLayer does not know loads with a warning, `calls foo, which SLayer does not know`. This is the reason the load translation already gives a skipped candidate, from the same reader.
- A query reading such a metric fails with the typed error naming the metric and that reason.
- A save SLayer authors (dataset tools, the engine's and storage's dataset saves, `edit_semantic_model`) refuses an added or changed metric like this with that reason. A whole-document text save keeps accepting the document, which then loads with the warning.
- For a model-scoped metric, the unknown-function reason replaces "outside an aggregate", at load and at save.
- A function call the reader refuses at parse time as unknown (`foo()`) loads with the same reason, replacing "is not an expression SLayer can parse".

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/semantic-model-documents`: "Entities SLayer cannot evaluate yet still load" adds metrics calling a function SLayer does not know.
- `queries/model-scoped-metrics`: "References inside a model-scoped metric read like a query" refuses saving a model-scoped metric calling a function SLayer does not know, with that reason.

## Impact

- `slayer/core` (the unknown-call predicate and its reason, beside the expression reader), `slayer/sql/ossie_dialects.py` (the translation uses it), `slayer/storage/declared_aggregations.py`, `slayer/storage/semantic_models.py`, `slayer/storage/model_metric_rules.py`.
- Load warnings and the corpus import's not-evaluable report can change for documents whose metrics call unknown functions.
- Docs listing not-evaluable entities.
