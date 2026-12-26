## MODIFIED Requirements

### Requirement: A named computed dimension keys by its name
A computed dimension with a user-chosen `name` SHALL surface under that name — result key `<name>` in a single query, column `<name>` in any downstream stage or when its query backs a model — whatever its expression, including a bare joined path of any length. A computed dimension without a user-chosen name whose expression is a bare joined path SHALL behave exactly as the plain dotted dimension: result key `<anchor>.<canonical route>.<field>` (`queries/references`), downstream column `<canonical path, __-joined>__<field>`. Every dimension entry SHALL project its own column, including two entries over the same joined path. A query's planned result keys SHALL equal, in projection order, the result keys its rendered SQL returns. A user-chosen name MAY equal a field name of any dataset under every conformance: fields are always qualified and names are bare, so the two never meet. A dimension entry's `alias` SHALL be a user-chosen name whatever it spells — its reference's own route and leaf joined by `_` (`orders_id` on `orders.id`, `customers_region_id` on `customers.region_id`) and a root-relative reference's own leaf included — and SHALL behave in every other respect as any other alias on the same reference. A name equal to its reference's parts joined by `_` SHALL NOT be a user-chosen name when it is the `name` of the deprecated `{expression, name}` dimension spelling, or the alias of a dimension in a query, query-backed dataset or memory stored before this change, unless that query's population is a joined relation, under which such an alias already named its column: such an entry SHALL behave exactly as the unaliased reference, a stored one SHALL load and run without warnings, and a save SHALL store it without the alias.

#### Scenario: Named one-hop path in a single query
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id", "alias": "region_id"}` and measure `{"metric": "sum(amount)", "alias": "revenue"}`
- **THEN** the result columns are `region_id` and `revenue`, with rows `(1, 160)` and `(2, 50)`

#### Scenario: Named one-hop path crosses a stage
- **WHEN** stage `cr` over `orders` declares dimensions `{"field": "customers.region_id", "alias": "region_id"}` and `customer_id` and measure `{"metric": "sum(amount)", "alias": "revenue"}`, and the next stage over `cr` selects dimensions `region_id`, `customer_id`, `revenue`
- **THEN** the query executes, with rows `(1, 1, 90)`, `(1, 2, 70)`, `(2, 3, 50)`

#### Scenario: Named two-hop path crosses a stage
- **WHEN** stage `cr` over `orders` declares dimension `{"field": "customers.regions.name", "alias": "region_name"}` and measure `revenue = sum(amount)`, and the next stage over `cr` selects dimensions `region_name`, `revenue`
- **THEN** the query executes, with rows `(RegN, 160)` and `(RegS, 50)`

#### Scenario: A downstream stage aggregates by a named joined dimension
- **WHEN** stage `cr` over `orders` declares dimensions `{"field": "customers.region_id", "alias": "rid"}` and `customer_id` and measure `revenue = sum(amount)`, and the next stage over `cr` selects dimension `rid` and measure `sum(revenue)` named `tot`
- **THEN** the query executes, with rows `(1, 160)` and `(2, 50)`

#### Scenario: A query-backed model exposes a named joined dimension
- **WHEN** a saved query-backed model `cr` over `orders` declares dimension `{"field": "customers.region_id", "alias": "region_id"}` and measure `revenue = sum(amount)`, and `cr` is queried with dimensions `region_id` and `revenue`
- **THEN** the query executes, with rows `(1, 160)` and `(2, 50)`

#### Scenario: Unnamed computed path equals the plain dimension
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id"}` and measure `revenue = sum(amount)`, alone and as stage `cr` read downstream by dimension `customers__region_id`
- **THEN** the single query's result key is `customers.region_id`, and the two-stage query executes with rows `(1, 160)` and `(2, 50)`

#### Scenario: Plain and named entries over one path each project a column
- **WHEN** `orders` is queried with dimensions `customers.region_id`, `status`, `{"field": "customers.region_id", "alias": "rid"}` and measure `revenue = sum(amount)`, alone and as stage `cr` read downstream by `customers__region_id`, `status`, `rid`
- **THEN** the single query's result columns are `customers.region_id`, `orders.status`, `rid`, `revenue` in that order with `rid` equal to `customers.region_id` on every row, and the two-stage query executes with both columns

#### Scenario: Ordering and filtering by the name
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id", "alias": "rid"}`, measure `revenue = sum(amount)`, and either order `rid` descending or filter `rid = 1`
- **THEN** the rows are keyed `rid` and come back as `(2, 50), (1, 160)` or `(1, 160)` respectively

#### Scenario: Plain dotted dimension and local rename unchanged
- **WHEN** stage `cr` over `orders` declares dimension `customers.region_id` read downstream as `customers__region_id`, or declares `{"field": "customer_id", "alias": "cust"}` read downstream as `cust`
- **THEN** both queries execute with their existing names and values

#### Scenario: A name colliding with a host column is still rejected
- **WHEN** `orders` (which has a field `region`) is queried with dimension `{"field": "customers.regions.name", "alias": "region"}` and measure `revenue = sum(amount)`, under either conformance
- **THEN** it is no longer rejected: the query executes, keyed `region`, with rows `(RegN, 160)` and `(RegS, 50)`; the name is a result key, and `orders.region` still names the field

#### Scenario: A dataset-prefixed alias names its column
- **WHEN** `orders` is queried with dimension `{"field": "orders.id", "alias": "orders_id"}`, or `{"field": "orders.amount", "alias": "orders_amount"}`, grouped and with `distinct_dimension_values: false`
- **THEN** the result column is `orders_id`, respectively `orders_amount`, with the field's values

#### Scenario: A dataset-prefixed alias crosses a stage
- **WHEN** stage `s` over `orders` declares dimension `{"field": "orders.id", "alias": "orders_id"}` with `distinct_dimension_values: false`, and the next stage over `s` selects dimension `s.orders_id`, or instead `s.id`
- **THEN** the first query executes with one row per order id; the second fails with an unknown-reference error listing `orders_id` among `s`'s fields

#### Scenario: A root-relative leaf alias names its column
- **WHEN** `orders` is queried with dimension `{"field": "id", "alias": "id"}`
- **THEN** the result column is `id`

#### Scenario: A joined route's own name as alias
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id", "alias": "customers_region_id"}` and measure `revenue = sum(amount)`, alone and as stage `cr` read downstream by dimension `cr.customers_region_id` and measure `sum(cr.revenue)`
- **THEN** the single query's result columns are `customers_region_id` and `revenue`, with rows `(1, 160)` and `(2, 50)`, and the two-stage query executes with the same rows

#### Scenario: The listed columns equal the compiled ones
- **WHEN** a query-backed dataset's query declares dimension `{"field": "orders.id", "alias": "orders_id"}`, and its columns are listed without compiling the query and then read by a query over the dataset
- **THEN** the listed column is `orders_id`, and the query over the dataset reads it under that name

#### Scenario: Such an alias behaves as any other alias
- **WHEN** a query on `orders` declares dimension `{"field": "customers.region_id", "alias": "customers_region_id"}`, or the root-relative `{"field": "customer_id", "alias": "customer_id"}`, and the same query is run with each alias replaced by `x`
- **THEN** both queries infer the same population, return the same rows and raise the same errors under every `to_many_handling` mode, differing only in the column's name

#### Scenario: Refining a saved query that holds such an alias
- **WHEN** a saved query with dimension `{"field": "orders.id", "alias": "orders_id"}` is refined with that same entry, with `{"field": "orders.id", "alias": "oid"}`, or with `orders.id`
- **THEN** each refinement merges and executes exactly as it does on a saved query whose alias is `pk`, refined with `pk` in place of `orders_id`

#### Scenario: The deprecated spelling keeps its meaning
- **WHEN** `orders` is queried with dimension `{"expression": "orders.id", "name": "orders_id"}`, or `{"expression": "orders.id", "name": "oid"}`
- **THEN** the first is keyed `orders.id` and the second `oid`, each with a `deprecated_input` warning naming `expression`

#### Scenario: Stored content keeps its meaning
- **WHEN** a saved query, a query-backed dataset (whatever version it was stored at), a memory's query and an Ossie document's SLayer source queries, each stored before this change, have stage `s` declaring `{"field": "orders.id", "alias": "orders_id"}` and a later stage reading `s.id`
- **THEN** each loads and runs without warnings, keyed as before this change, and saving it stores the dimension as `orders.id` without its alias

#### Scenario: A stored alias under a joined population keeps naming its column
- **WHEN** a saved query stored before this change, whose population is the joined relation `orders` as `o` left-joined to `customers` as `c`, declares dimension `{"field": "o.id", "alias": "o_id"}` and measure `count(*)`
- **THEN** it loads and runs without warnings, keyed `o_id`, and saving it keeps the alias

#### Scenario: A stored no-op alias stays one when its field is respelled
- **WHEN** a query-backed dataset stored before derived names were renamed has a stage over `s1` declaring dimension `{"field": "s1.sum_amount_1_2", "alias": "s1_sum_amount_1_2"}`, where `sum_amount_1_2` is `s1`'s old derived name for its metric `sum(orders.amount - 1) * 2`
- **THEN** it loads without warnings, and the dimension is stored as `s1.amount_1_sum_2` without an alias

#### Scenario: SLayer SQL aliases are unchanged
- **WHEN** the SLayer SQL statement `SELECT orders.id AS orders_id FROM orders GROUP BY 1` runs
- **THEN** its result column is `orders_id`
