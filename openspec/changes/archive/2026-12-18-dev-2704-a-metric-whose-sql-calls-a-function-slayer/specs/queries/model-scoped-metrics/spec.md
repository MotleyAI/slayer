## MODIFIED Requirements

### Requirement: References inside a model-scoped metric read like a query
Inside a model-scoped metric's expression, a dotted reference `d.f` SHALL be a field anchored at dataset `d` of the same document, resolved by the query reference rules; a bare name SHALL be a model-scoped metric; `AGG(d.m)` SHALL evaluate the dataset metric `d.m`; a call to an aggregation that a dataset of the document declares SHALL be an aggregate call, as in a query, recognised by its written name compared without case. A bare name that is no model-scoped metric, a reference to a source column (including `source.x` unless a dataset is named `source`), a reference to a dataset of another document, and a bare dataset metric reference without `AGG` SHALL be refused when the metric is saved through SLayer, each with a typed error. A model-scoped metric referring to another model-scoped metric, which Ossie does not define, SHALL be stored only in the document's `SLAYER` extension and SHALL NOT appear in the document's core `metrics`. A model-scoped metric SLayer authors whose aggregate reads several datasets or filters on another dataset, or that calls an aggregation a dataset declares, SHALL likewise be stored only in the document's `SLAYER` extension. Saving through SLayer a model-scoped metric calling an aggregation that the dataset owning the aggregated value does not declare, or declares only ambiguously by case, SHALL be refused with the typed error a query reading it raises, naming the aggregation and that dataset. Saving through SLayer a model-scoped metric calling a function SLayer does not know (neither built in, nor a library function, nor an aggregation a dataset of the document declares) SHALL be refused with the typed error a query reading it raises, with the reason `calls <name>, which SLayer does not know`; that refusal SHALL take precedence over every other check of the metric's references and aggregates.

#### Scenario: An unqualified field reference is refused at save
- **WHEN** `edit_semantic_model` adds a model-scoped metric with expression `SUM(amount)`
- **THEN** the save fails with a typed error stating that model-scoped metric references are qualified

#### Scenario: A metric over another metric stays SLayer-only
- **WHEN** `edit_semantic_model` adds the metric `arpu_pct` with expression `revenue_per_customer * 100`
- **THEN** the metric answers by bare name, and the document's core `metrics` do not contain `arpu_pct`

#### Scenario: A metric over a declared aggregation saves and stays SLayer-only
- **WHEN** a document's dataset `orders` declares `doubled_total` (`SUM({value}) * 2`) over the shop seed on SQLite or DuckDB, and `edit_semantic_model` adds the model-scoped metrics `mdt` (`doubled_total(orders.amount)`) and `completed_doubled` (`doubled_total(orders.amount) FILTER (WHERE orders.status = 'completed')`)
- **THEN** both save, `mdt` answers 1300 and `completed_doubled` 300 by bare name, and the document's core `metrics` contain neither

#### Scenario: A metric over an aggregation its dataset does not declare is refused at save
- **WHEN** only dataset `customers` of a document declares `doubled_total`, and `edit_semantic_model` adds the model-scoped metric `mdt` with expression `doubled_total(orders.amount)`
- **THEN** the save fails with a typed error naming `mdt`, `doubled_total` and `orders`, and the stored document is unchanged

#### Scenario: A metric calling a function SLayer does not know is refused at save
- **WHEN** no dataset of a document declares `foo`, and `edit_semantic_model` adds the model-scoped metric `munk` with expression `foo(orders.amount)`, and in a second edit `munk2` with expression `foo(orders.amount) + SUM(amount)`
- **THEN** each save fails with the typed error naming the metric and the reason `calls foo, which SLayer does not know`, not that a field is read outside an aggregate or unqualified, and the stored document is unchanged
