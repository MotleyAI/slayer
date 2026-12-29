## MODIFIED Requirements

### Requirement: Errors are Ossie's, in Ossie's order
Under `ossie` a query meeting the condition of one or more rows below SHALL raise the code of the first such row, judging each row across the whole query: 1 `E_INVALID_QUERY` (Requirement: Only Ossie's query shape is admitted); 2 `E_DEFERRED_MULTIPLE_FILTERS`, two or more entries in `filters`; 3 `E_EMPTY_AGGREGATION_QUERY`, neither dimensions nor metrics, absent and empty lists alike; 4 `E_NAME_NOT_FOUND`, a dimension, metric or filter reference that resolves to nothing in the model; 5 `E_METRIC_IN_DIMENSIONS`, a dimension naming a metric; 6 `E_FIELD_IN_METRICS`, a metric entry naming a field; 7 `E_AGGREGATE_IN_WHERE`, a filter with an aggregate or a metric reference; 8 `E_WINDOW_IN_WHERE`, a filter with a window function; 9 `E_CROSS_DATASET_FILTER`, a filter reading fields of more than one dataset; 10 `E_UNAGGREGATED_FINER_GRAIN_REFERENCE`, 11 `E_DEFERRED_WINDOWED_METRIC` and 12 `E_AMBIGUOUS_MEASURE_GRAIN` (Requirement: Model-scoped metrics are judged by their components); 13 `E_NO_PATH`, 14 `E_PARTIAL_DIMENSION_REACHABILITY`, 15 `E_NO_ANCHOR`, 16 `E_UNSUPPORTED_FILTER_PATH` and 17 `E_AMBIGUOUS_PATH` (Requirement: Paths decide reachability and ambiguity); 18 `E_UNSUPPORTED_QUERY` (Requirement: Unsupported queries are declined). **The filter** SHALL be the one entry of `filters`, when the query has one. `E_NAME_COLLISION` SHALL be no row of this table: it is an error of the JSON result binding, raised only for a query that raises none of these codes (Requirement: The JSON result binding). A reference SHALL resolve only as `dataset.field`, `dataset.metric` or a bare model-scoped metric name of the model, names matching as everywhere else (`queries/identifier-case`); a path of three or more segments and a bare field name resolve to nothing. The model SHALL be identified after rows 1 to 3. Its datasource SHALL be the query's `data_source`, else the datasource the native resolution picks, an ambiguous pick raising the native error. **The model** SHALL then be the one model document of that datasource (a semantic model, or the datasource model, `models/stored-format`) that holds every dataset the references name and every bare model-scoped metric they name, among those that exist. When those are held by several model documents, of one datasource or of several, the query SHALL raise `E_NAME_NOT_FOUND` naming each such model, before any other row 4 to 18 is judged. A reference naming a dataset or metric no model holds SHALL resolve to nothing in the model. Every `E_NAME_NOT_FOUND` error SHALL name the model, or models, by their names, never by their datasource's name unless it is the datasource model's.

#### Scenario: Malformed before unknown names
- **WHEN** `{"dimensions": ["customers.no_such_field"], "limit": 10}` runs under `ossie`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: Multiple filters before unknown names
- **WHEN** `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filters": ["customers.no_such_field = 1", "orders.amount > 100"]}` runs under `ossie`, as upstream's case `e28_order_multiple_filters_before_name` does
- **THEN** it fails with `E_DEFERRED_MULTIPLE_FILTERS`

#### Scenario: Unknown names before filter errors
- **WHEN** `{"dimensions": ["customers.no_such_field"], "filters": ["orders.amount > 100 AND customers.region = 'EAST'"]}` runs under `ossie`
- **THEN** it fails with `E_NAME_NOT_FOUND`

#### Scenario: Unknown names before a window in the filter
- **WHEN** `{"dimensions": ["orders.no_such_field"], "filters": ["ROW_NUMBER() OVER (ORDER BY orders.amount) = 1"]}` runs under `ossie`
- **THEN** it fails with `E_NAME_NOT_FOUND`; with `orders.order_id` in place of the unknown dimension it fails with `E_WINDOW_IN_WHERE`

#### Scenario: Each code on its own
- **WHEN** each of upstream's error cases `e03` to `e19`, `e22` to `e25` and `e27` runs under `ossie` on its fixture
- **THEN** it raises the code its expected error names

#### Scenario: Later rows yield to earlier ones
- **WHEN** a query meets two conditions among two filters and no dimension or metric, an aggregate in the filter and a cross-dataset filter, a dimension no metric reaches and one only some reach, or a filter path the anchor does not reach and an ambiguous path
- **THEN** it raises the earlier row's code of each pair: `E_DEFERRED_MULTIPLE_FILTERS`, `E_AGGREGATE_IN_WHERE`, `E_NO_PATH`, `E_UNSUPPORTED_FILTER_PATH`

#### Scenario: An unknown name names the model, not the datasource
- **WHEN** the retail model document `retail_model` is stored in the datasource `wide_table`, and `{"metrics": ["orders.no_such_metric"]}` runs under `ossie`
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the model `retail_model`

#### Scenario: A datasource model is named after its datasource
- **WHEN** datasets stored on their own in the datasource `shop` (so held by its datasource model) are read by a strict query naming an unknown field of one of them
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the model `shop`

#### Scenario: References in two models of one datasource
- **WHEN** the datasource holds the documents `sales` (with `orders`) and `support` (with `tickets`), and `{"metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs under `ossie`, then under `slayer`
- **THEN** under `ossie` it fails with `E_NAME_NOT_FOUND` naming the models `sales` and `support`, and under `slayer` it answers

#### Scenario: References in two datasources
- **WHEN** `orders` is held only by the model `sales` of datasource `a` and `tickets` only by the model `support` of datasource `b`, and `{"metrics": ["orders.total_revenue", "tickets.ticket_count"]}` runs under `ossie` with no `data_source`, so no single datasource holds both datasets
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the models `sales` and `support`, not with the native population-inference error

#### Scenario: A moved dataset belongs to its new model
- **WHEN** `orders` is moved from the datasource model `shop` into the semantic model `sales`, and a strict query names an unknown field of `orders`
- **THEN** it fails with `E_NAME_NOT_FOUND` naming the model `sales`

### Requirement: The strict binding reads the model as an Ossie model
The model SHALL be the identified model document with everything it holds, SLayer-only content included: its datasets, of any source, with their fields and dataset metrics, the relationships between its datasets and their join types, which the model requests explicitly through its `SLAYER` extensions (Ossie §9), and its model-scoped metrics. A relationship between a dataset of the model and a dataset of another model SHALL give no step. An admitted query SHALL be answered over the model alone: no dataset, relationship or model-scoped metric of another model is read. A field SHALL belong to the dataset declaring it; a dataset-scoped metric SHALL be one component homed on its dataset, whatever its expression. An **Ossie step** SHALL cross a relationship in each direction its declared cardinality keeps to-one (Ossie Layer 3 §4): from the declaring dataset to its target for a many-to-one or one-to-one relationship, and from the target to the declaring dataset for a one-to-many or one-to-one relationship. A semantic-model document's relationship is declared on its `from` with the cardinality of its `cardinality` key, `ManyToOne` when absent; its `SLAYER` entry declares neither (an entry written by an earlier release upgrades per `models/stored-upgrade`). A relationship of undetermined cardinality SHALL step towards each side whose declared keys are that side's primary key or a unique key, otherwise it SHALL give no step. A many-to-many relationship and a relationship of a dataset to itself SHALL give no step. A **path** SHALL be a sequence of Ossie steps with no repeated dataset; the path from a dataset to itself SHALL be empty.

#### Scenario: A one-to-many relationship is a backward step
- **WHEN** standalone `customers` declares a one-to-many relationship to `orders` and `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs under `ossie`
- **THEN** it answers, `orders` reaching `customers` by one step

#### Scenario: A many-to-many relationship gives no path
- **WHEN** the only relationship between `orders` and `customers` is many-to-many and the same query runs under `ossie`
- **THEN** it fails with `E_NO_PATH`

#### Scenario: A document relationship keeps its direction
- **WHEN** a document's `customers_to_visits` (from `customers` to `visits`) declares `cardinality: OneToMany`, and `{"dimensions": ["customers.region"], "metrics": ["visits.visit_count"]}` and then `{"dimensions": ["visits.visit_id"], "metrics": ["customers.customer_count"]}` run under `ossie`
- **THEN** the first answers, `visits` reaching `customers` by one step, and the second fails with `E_NO_PATH`, as upstream's cases `a22` and `e26` require

#### Scenario: A one-to-one relationship steps both ways
- **WHEN** a document's `orders_to_invoices` (from `orders` to `invoices`) declares `cardinality: OneToOne`, and one query reads a metric of `orders` by a field of `invoices` and another a metric of `invoices` by a field of `orders`, under `ossie`
- **THEN** both answer by one step

#### Scenario: A one-to-one step can make a path ambiguous
- **WHEN** `orders` reaches `customers` by a many-to-one relationship and also through `invoices`, by a one-to-one relationship declared from `invoices` to `orders` and a many-to-one relationship from `invoices` to `customers`
- **THEN** a strict query reading a metric of `orders` by a field of `customers` fails with `E_AMBIGUOUS_PATH`

#### Scenario: SLayer-only content is honoured
- **WHEN** `orders` declares a SLayer-only field `customer_region` defined as `customers.region` and a SLayer-only dataset metric `revenue_share` defined with a transform, and `{"dimensions": ["orders.customer_region"], "metrics": ["orders.revenue_share"]}` runs under `ossie`
- **THEN** `customer_region` is a field of `orders`, `revenue_share` one component homed on `orders`, and the query answers as it does under `slayer`, keyed `customer_region`, `revenue_share`

#### Scenario: Another model's dataset is on no path
- **WHEN** model `sales` holds `orders` and `customers`, model `crm` holds `accounts`, the only relationships are many-to-one from `orders` to `accounts` and from `accounts` to `customers`, and a strict query reads a metric of `orders` by a field of `customers`, then the same query runs under `slayer`
- **THEN** under `ossie` it fails with `E_NO_PATH`, and under `slayer` it answers through `accounts`

#### Scenario: Another model's route leaves a strict query unchanged
- **WHEN** model `sales` holds `orders`, `bridges` and `customers`, the many-to-one relationships from `orders` to `bridges` and from `bridges` to `customers`, model `crm` holds `accounts`, with many-to-one relationships from `orders` to `accounts` and from `accounts` to `customers`, and `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs under `ossie`
- **THEN** it answers through `bridges`, as it does without `crm`, and no message names `crm` or its relationships
