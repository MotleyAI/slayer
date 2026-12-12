## Why

Unquoted names match regardless of case, so a stage may write `orders.CUSTOMER_ID` for the declared field
`customer_id`. The compiled stage names that output `customer_id`, but the static readers — the SLayer SQL catalog,
stored-reference qualification and legacy reference conversion — name it `CUSTOMER_ID`, so the catalog lists a column
the query does not return. Separately, a saved-metric reference keeps its written leaf: `orders.REVENUE` keys as
`orders.REVENUE`, and `orders.revenue` beside it is a second key, against "Declared spellings are canonical".

## What Changes

- Every static reading of a stage's output names (listing a query-backed dataset's or a SQL subquery's columns,
  qualifying a later stage's references, converting legacy references, inferring a population) names them as the
  compiled schema does: whatever case the references use, and for a stage over another stage of its query list.
- An unaliased saved-metric reference's result key and stage column name carry the metric's declared spelling
  (`orders.REVENUE` → `orders.revenue`, `orders.CUSTOMERS.AOV` → `orders.customers.aov`); case variants share one key.
  **BREAKING** for queries that write a saved metric in another case: their result key changes to the declared
  spelling. Concept-query keys (named as written) are unchanged.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/measure-naming`: static output names equal compiled names whatever case the references use, for a stage
  over another stage of its list, in every place SLayer reads them without compiling.
- `queries/identifier-case`: a saved-metric reference's key carries the declared spelling.
- `queries/saved-measures`: a dotted saved-metric reference's key spells every name as declared.

## Impact

- `slayer/engine/population/stage_reading.py` (the one static stage reader, its resolver over fields and saved
  metrics), `slayer/engine/extensions.py` (the per-entry namer with a required resolver), `slayer/engine/slayer_sql.py`
  and `slayer/lang/{catalog,lower}.py`, `slayer/facade/catalog.py` (`stage_columns` reads among earlier stages),
  `slayer/storage/qualified_references.py`, `slayer/engine/legacy_references.py`, `slayer/engine/bind_inputs.py`
  (saved-metric key and column name).
- `architecture/python.engine.arc42.md` P5 gains an `[enforced: test:…]` tag (text unchanged).
- Tests: the static/compiled names law gains mixed-case and per-reader cases; binder key tests.
