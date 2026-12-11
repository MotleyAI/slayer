## MODIFIED Requirements

### Requirement: Model-scoped metrics are judged by their components
Each aggregate call of a model-scoped metric SHALL be a component homed on the one dataset its arguments read, an `AGG(D.m)` call a component homed on `D`, and the metric's datasets its components' homes; this analysis SHALL cover every model-scoped metric of the model, those of `SLAYER` entries included. A component's `FILTER` SHALL be its own clause together with every `FILTER` enclosing it (`aggregations/functional-form` › FILTER applies to every aggregate-valued term), an `AGG(D.m)` call's included. Under `ossie-l3` a query naming a model-scoped metric SHALL raise `E_UNAGGREGATED_FINER_GRAIN_REFERENCE` when its expression reads a field outside every aggregate, `E_DEFERRED_WINDOWED_METRIC` when it contains a window function, and `E_AMBIGUOUS_MEASURE_GRAIN` when an aggregate's arguments read several datasets or none, or a component's `FILTER` reads another dataset than its home — never the native error a query reading the metric would otherwise raise. A windowed field and a dataset-scoped windowed metric SHALL be evaluated under `ossie-l3` as under `slayer`.

#### Scenario: The model-scoped restrictions
- **WHEN** `amount_less_order`, `running_revenue`, `order_less_return` and `row_count` of the retail model are each queried under `ossie-l3`
- **THEN** they raise `E_UNAGGREGATED_FINER_GRAIN_REFERENCE`, `E_DEFERRED_WINDOWED_METRIC`, `E_AMBIGUOUS_MEASURE_GRAIN` and `E_AMBIGUOUS_MEASURE_GRAIN`

#### Scenario: Components aggregate their own datasets
- **WHEN** `{"metrics": ["revenue_per_customer"]}` runs under `ossie-l3` on the retail model
- **THEN** it returns 162.5 (650 / 4), the customer count including the customer without orders

#### Scenario: A dataset-scoped windowed metric answers under strict
- **WHEN** dataset `orders` of the retail model gains the metric `revenue_rank` with expression `RANK() OVER (ORDER BY SUM(amount) DESC)`, and `{"dimensions": ["orders.customer_id"], "metrics": ["orders.revenue_rank"]}` runs under `ossie-l3` and under `slayer`
- **THEN** both return the same rows, and `{"metrics": ["running_revenue"]}` still raises `E_DEFERRED_WINDOWED_METRIC` under `ossie-l3` while answering under `slayer`

#### Scenario: A filtered AGG is judged by its component's dataset
- **WHEN** the retail model gains the model-scoped metrics `paid` with expression `AGG(orders.total_revenue) FILTER (WHERE orders.status = 'paid')` and `east` with expression `AGG(orders.total_revenue) FILTER (WHERE customers.region = 'EAST')`, and each is queried under `ossie-l3` and under `slayer`
- **THEN** `paid` returns the same rows under both, and `east` raises `E_AMBIGUOUS_MEASURE_GRAIN` under `ossie-l3` while answering under `slayer`

#### Scenario: An enclosing FILTER is judged per component
- **WHEN** the retail model gains the model-scoped metric `per_customer_paid` with expression `(AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)) FILTER (WHERE orders.status = 'paid')` and it is queried under `ossie-l3`
- **THEN** it raises `E_AMBIGUOUS_MEASURE_GRAIN`, the customer count's `FILTER` reading `orders`
