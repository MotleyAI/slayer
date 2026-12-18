# queries/model-scoped-metrics Specification

## Purpose
Defines model-scoped metrics — metrics of a datasource's semantic model rather than of one dataset — how a query names them by bare name, how they evaluate, and how `AGG(dataset.metric)` evaluates a dataset metric in every position.

## Requirements

### Requirement: A bare name resolves as alias, then model-scoped metric
A bare name in a query's metric position SHALL resolve, in order, to a name the same query declares (`queries/references` › A bare name is a metric), then to a model-scoped metric of the query's datasource, then by the legacy conversion of a query that names a population, and otherwise SHALL fail with the unknown-metric error suggesting qualified names. An entry SHALL NOT read the name it declares itself, so an entry aliased as a model-scoped metric's name reads that metric. The same order SHALL apply in binding, population inference and `recommend_population`. Matching SHALL follow `queries/identifier-case`. A model-scoped metric SHALL be usable in every position its expression written out is legal in, per `queries/saved-measures` › Position parity and resolution order: as a metric entry, inside a metric expression (`revenue_per_customer * 100`), in a filter, as an order key, as an aggregation source or argument, and under a transform; where its expression written out is refused, the name SHALL be refused with the same typed error.

#### Scenario: A bare model-scoped metric in a root-less query
- **WHEN** on Appendix B.1 data a query asks for the metric `revenue_per_customer`, defined as `AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)` with `orders.total_revenue = SUM(amount)`
- **THEN** the result is one row with `revenue_per_customer` = 162.5 (650 / 4)

#### Scenario: An alias shadows a model-scoped metric
- **WHEN** a query aliases `sum(orders.amount)` as `revenue_per_customer` and also names `revenue_per_customer`
- **THEN** the bare name resolves to the alias

#### Scenario: A sibling alias shadows a model-scoped metric inside a metric
- **WHEN** on Appendix B.1 data a query aliases `sum(orders.amount)` as `revenue_per_customer` and measures `revenue_per_customer * 2` aliased `twice`
- **THEN** `twice` is 1300, twice the alias's value

#### Scenario: An entry aliased as a model-scoped metric reads the metric
- **WHEN** on Appendix B.1 data a query measures `{"metric": "revenue_per_customer", "alias": "revenue_per_customer"}`
- **THEN** the result is one row with `revenue_per_customer` = 162.5

#### Scenario: Neither alias nor metric
- **WHEN** a query names the bare metric `nope` and no alias or model-scoped metric has that name
- **THEN** the query fails with the unknown-metric error suggesting qualified names

#### Scenario: A model-scoped metric only in a filter
- **WHEN** on Appendix B.1 data a query with dimension `customers.region` and metric `orders.total_revenue` filters on `revenue_per_customer > 200`, and `revenue_per_customer` is not among its metrics
- **THEN** the only row is `WEST` with `orders.total_revenue` = 300

#### Scenario: A model-scoped metric as an aggregation source and an order key
- **WHEN** one query uses `revenue_per_customer` as an order key and inside an aggregation source, and another writes `sum(orders.amount) / count(distinct customers.customer_id)` in its place
- **THEN** each pair gives the same outcome: the same rows and values, or the same typed error

### Requirement: A model-scoped metric evaluates as its expression in place
A model-scoped metric SHALL evaluate exactly as its expression written in its place in the query: each aggregate call SHALL be one component, homed as the same aggregate written in a query (semantics Axiom 2.4); an aggregate reading several datasets or filtering on another dataset, which Ossie rejects, SHALL evaluate as it does in a query, SLayer being a superset of Ossie, and the scalar expression SHALL be evaluated from the component values after they are combined. Its result SHALL be keyed and named by its bare name unless the query aliases it. It SHALL return the same values as the equivalent inline expression in every query, whatever row rule the query follows.

#### Scenario: Inline equality
- **WHEN** one query names `revenue_per_customer` by `customers.region` and another names `sum(orders.amount) / count(distinct customers.customer_id)` by `customers.region` on the same data
- **THEN** both return the same value in every row

#### Scenario: An aggregate reading two datasets evaluates
- **WHEN** a document's model-scoped metric `net` has expression `SUM(orders.amount - customers.discount)` over the to-one relationship `orders → customers`
- **THEN** a query naming `net` returns the same value as the inline `sum(orders.amount - customers.discount)`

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

### Requirement: Model-scoped metric names and definitions are checked at save
Saving a model-scoped metric through SLayer SHALL be refused, with a typed error naming the metric, when its name collides with a reserved word, a library function name or a dataset name of the datasource, or when its definition is circular through other model-scoped metrics. The reserved function names `agg` and `metric` are not library function names: a model-scoped metric SHALL be allowed either name, as Ossie allows a metric to be named `agg` or `metric`.

#### Scenario: A circular definition is refused
- **WHEN** model-scoped metrics `a` (`b + 1`) and `b` (`a + 1`) are saved together
- **THEN** the save fails with a typed error naming the cycle

#### Scenario: A name equal to a library function is refused
- **WHEN** a model-scoped metric named `sum` is saved
- **THEN** the save fails with a typed error naming `sum`

#### Scenario: A reserved function name is a legal metric name
- **WHEN** model-scoped metrics named `agg` and `metric`, each with expression `SUM(orders.amount)`, are saved
- **THEN** both save, and a query naming `agg` and `metric` returns each one's value

### Requirement: AGG evaluates a dataset metric as one component
`AGG(d.m)` SHALL evaluate the dataset metric `m` of dataset `d` as one component homed on `d`, returning the same values as the metric reference `d.m`. It SHALL be accepted in model-scoped metrics, in query expressions, and in stored dataset metrics, where its argument follows that definition's own reference rules (`AGG(m)` for a metric of the same dataset, `AGG(path.m)` across to-one relationships); in a query expression it SHALL be accepted in every position the reference `d.m` is (`queries/saved-measures` › Position parity and resolution order). Its argument SHALL be a single reference to a dataset metric; `AGG` of a field, `AGG` of a model-scoped metric and `AGG` of any other expression SHALL each be refused with a typed error, at save for a stored definition and before SQL generation for a query. `AGG(d.m) FILTER (WHERE c)` SHALL evaluate as `d.m FILTER (WHERE c)` (`aggregations/functional-form` › FILTER applies to every aggregate-valued term), checked at save for a stored definition; Ossie does not define it, so a definition using it SHALL be stored only in its entity's `SLAYER` extension when it belongs to a document. In a stored dataset metric, `AGG(source.x)` (`source` in any case) SHALL be Ossie's evaluation of a measure of the dataset's source, never a relationship path or a dataset named `source`, and SHALL follow `compatibility/measure-relation-sources`. A stored dataset metric using any other `AGG` form, which Ossie does not define in that position, SHALL be stored only in its entity's `SLAYER` extension when it belongs to a document.

#### Scenario: AGG in a query equals the metric reference
- **WHEN** a query asks for `AGG(orders.total_revenue)` and another for `orders.total_revenue`, both by `customers.region`
- **THEN** both return the same values

#### Scenario: AGG of a field is refused
- **WHEN** a query asks for `AGG(orders.amount)` where `amount` is a field
- **THEN** the query fails with a typed error stating that AGG takes a dataset metric

#### Scenario: AGG with FILTER evaluates the filtered metric
- **WHEN** a model-scoped metric `paid_revenue` with expression `AGG(orders.total_revenue) FILTER (WHERE orders.status = 'paid')` is saved to a semantic model document, and a query by `customers.region` asks for `paid_revenue`
- **THEN** the save succeeds, the document holds `paid_revenue` only in its `SLAYER` extension, and the query returns the values of `orders.total_revenue FILTER (WHERE orders.status = 'paid')`

#### Scenario: AGG with FILTER is refused
- **WHEN** a model-scoped metric `AGG(orders.total_revenue) FILTER (WHERE orders.amount > avg(orders.amount))` is saved
- **THEN** the save fails with the typed error naming the `FILTER` clause, its condition reading an aggregate

#### Scenario: AGG(source.x) in a dataset metric is never a path
- **WHEN** dataset `orders` of a DuckDB datasource has a to-one relationship named `source` to a dataset with metric `revenue`, and a dataset tool adds to `orders` the metric `r` with expression `AGG(source.revenue)`
- **THEN** the save fails with the typed error for a definition SLayer cannot evaluate, naming `r` and stating that it evaluates a measure of its source

#### Scenario: AGG in a filter, an order key and an aggregation source
- **WHEN** a query by `customers.region` uses `AGG(orders.total_revenue)` in a filter, as an order key and as an aggregation source, and another uses `sum(orders.amount)` in its place
- **THEN** each pair gives the same outcome: the same rows and values, or the same typed error

### Requirement: Inspect and summaries show model-scoped metrics
`inspect` SHALL accept a bare model-scoped metric name with `entity_type="metric"` and show its expression, description, `ai_context`, owning document and any load warning; `datasets_summary` SHALL list a datasource's model-scoped metrics.

#### Scenario: Inspecting by bare name
- **WHEN** `inspect(reference="revenue_per_customer", entity_type="metric")` is called
- **THEN** the response shows the metric's expression and its document `sales`
