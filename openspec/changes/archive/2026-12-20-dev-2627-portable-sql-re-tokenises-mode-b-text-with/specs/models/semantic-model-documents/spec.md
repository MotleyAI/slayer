## MODIFIED Requirements

### Requirement: Portable SQL SLayer writes is valid OSSIE_SQL_2026
Every `OSSIE_SQL_2026` text SLayer writes — a field or metric expression saved through the dataset tools or `edit_semantic_model`, a model-scoped metric saved through SLayer, a document `slayer import-osi` upgrades from an earlier shape, and every portable `sql` the exporter emits — SHALL pass the native validity check. `INTERVAL` arithmetic SHALL be written as `DATEADD(<unit>, <n>, <expr>)`, a subtraction as a negative `<n>`, and a chain as nested calls, with the same meaning; queries SHALL keep accepting `INTERVAL`. Document text SLayer does not rewrite SHALL be kept byte for byte.

#### Scenario: A saved INTERVAL field is stored as DATEADD
- **WHEN** a dataset tool saves the field `due` with expression `order_date + INTERVAL '7 days'`
- **THEN** the stored expression is `DATEADD(day, 7, order_date)`, a later save without edits stores it unchanged, and `due` returns the same values as before the change

#### Scenario: A model-scoped metric filter with INTERVAL is stored as DATEADD
- **WHEN** `edit_semantic_model` adds the metric `recent` with expression `SUM(orders.amount) FILTER (WHERE orders.ordered_at > CURRENT_DATE - INTERVAL '30 days')`
- **THEN** the document text holds `DATEADD(day, -30, CURRENT_DATE)` in that position and the document passes the native validity check

#### Scenario: A scaled or parenthesised INTERVAL is stored as DATEADD
- **WHEN** a dataset tool saves the fields `due2` with expression `order_date + INTERVAL '1 day' * 2`, `due3` with `order_date + 2 * INTERVAL '1 day'` and `next` with `order_date + (INTERVAL '1 day')`
- **THEN** the stored expressions are `DATEADD(day, 2, order_date)`, `DATEADD(day, 2, order_date)` and `DATEADD(day, 1, order_date)`, a later save without edits stores them unchanged, each returns the same values as before the change, and an export emits them as their portable `sql` and passes the native validity check
