## MODIFIED Requirements

### Requirement: Ad hoc aggregation under aggregate
The `aggregate` field SHALL hold the field `count`, the number of rows (`COUNT(*)`), typed `Long`, and one field per aggregation function offered for the dataset, named by the function. A function SHALL be offered when at least one field allows it, and SHALL hold one field per non-hidden field that allows it, named by the field. A function SHALL hold a field exactly when the engine runs that aggregation of that field: the built-in and custom aggregations its `allowed_aggregations` lists when it has them, and otherwise the built-ins its data type allows (every built-in when it has no data type) and the dataset's custom aggregations. For a sole primary key, the engine runs only `count_distinct`, `count_distinct_approx`, `min`, `max` and `collect`, and no custom aggregation. The per-field `count` that the engine also allows on a primary key SHALL NOT be offered, because `count` is the row count. The schema SHALL take this rule from the check the engine applies when it runs the query. A function that has parameters SHALL be offered with them as arguments, as "Aggregation functions take their parameters as arguments" says, whether or not the dataset sets them; a function with a field parameter that has no default SHALL NOT be offered when no field of the dataset can be its value. `first` and `last` SHALL be offered only when the dataset has a default time dimension. `collect` SHALL be offered in the output only, typed as a list of the field's type, and SHALL be absent from the `where` and `orderBy` inputs. A dataset aggregation whose name equals a built-in aggregation's name, compared without case, SHALL be that built-in, offered once under the built-in's name, except one named `count` in any case, which SHALL be skipped and listed in `_meta` with the reason `reserved name`, and its save SHALL warn as `models/save-validation` says. Each function field SHALL be typed from the type of the value the query returns for that aggregation of that field (its projection cast), not from a declared or inferred data type; an aggregation the engine computes as a floating-point number SHALL be `Float`, also over a `Decimal` field. The type SHALL be planned with each parameter at its default, and with a stand-in for a parameter that has none: `0.5` for a percentile's `p`, `0` for any other number parameter, and the first value of its enum for a field parameter. A stand-in SHALL be used only to plan the type and SHALL NOT reach a query that a request runs. A stand-in SHALL come from the dataset alone, so the types that "A rebuild repeats only what changed" keeps for a dataset stay valid for as long as that requirement says. Selecting a function's field SHALL mean that aggregation of that field, with the arguments of the function field, at the relationship path the `aggregate` field is nested in.

#### Scenario: Functions follow each field's type
- **WHEN** a client introspects the `aggregate` field of `orders`
- **THEN** it has `count`, `sum`, `avg`, `min`, `max` and `count_distinct`, among others; `sum` has `amount` and no `status`; `min` has `amount`, `status` and `ordered_at`; `count_distinct` has `customer_id` and `status`

#### Scenario: A primary key only counts and bounds
- **WHEN** a client introspects the `aggregate` field of `customers`
- **THEN** `count_distinct`, `min` and `max` have `id`, and `sum` and `avg` do not

#### Scenario: A primary key takes no custom aggregation
- **WHEN** `customers` defines the custom aggregation `geomean` with no parameter
- **THEN** no function under `aggregate` of `customers` has the field `id` except `count_distinct`, `count_distinct_approx`, `min`, `max` and `collect`, and selecting `geomean { id }` is refused at validation as an unknown field

#### Scenario: A built-in name in another case
- **WHEN** `orders` defines the aggregation `Sum` with the expression `MAX({value})`
- **THEN** `aggregate` of `orders` has `sum` and no `Sum`, and `sum { amount }` equals `POST /query`'s `sum(amount)`

#### Scenario: A dataset aggregation named count
- **WHEN** `orders` defines the aggregation `Count` with its own expression
- **THEN** `aggregate` of `orders` has one `count`, the row count, and `_meta` lists `Count` as skipped with the reason `reserved name`

#### Scenario: Aggregation types follow the engine's result
- **WHEN** a client introspects `sum`, `max` and `avg` under `aggregate` of `orders`, whose field `amount` is a `Decimal`
- **THEN** the `amount` fields under `sum` and `max` are typed `Decimal` and the one under `avg` is typed `Float`, and their values equal those of `POST /query`

#### Scenario: A metric declared Decimal and computed as a float
- **WHEN** on DuckDB `orders` has the saved metrics `exact_rev = sum(amount)` and `mean_rev = avg(amount)`, each with the data type `Decimal`
- **THEN** both fields are typed `Decimal`, `mean_rev` being its float value cast to a decimal (`queries/exact-decimals`), and each value equals that of `POST /query`

#### Scenario: A field that lists its allowed aggregations
- **WHEN** the field `amount` of `orders` sets `allowed_aggregations` to `max` and the custom aggregation `geomean`
- **THEN** under `aggregate` of `orders` only `max` and `geomean` hold `amount`, and both run

#### Scenario: Custom aggregation without a parameter
- **WHEN** `orders` defines the aggregation `geomean` with no parameter
- **THEN** `aggregate` of `orders` has `geomean` with the fields it allows, and the `geomean` field has no arguments

#### Scenario: Custom aggregation with a defaulted parameter
- **WHEN** `orders` defines the aggregation `trimmed_mean` whose parameter `p` defaults to `0.1`
- **THEN** `aggregate` of `orders` has `trimmed_mean` with the fields it allows and the optional argument `p`, and selecting it with no argument uses `p = 0.1`

#### Scenario: Built-in with a parameter the dataset sets
- **WHEN** `orders` defines `weighted_avg` with its `weight` set to `amount`
- **THEN** `aggregate` of `orders` has `weighted_avg` with the fields it allows and an optional argument `weight`; without that definition it has `weighted_avg` with a non-null argument `weight`

#### Scenario: collect in the output only
- **WHEN** a client introspects `aggregate` of `orders` and the `aggregate` entries of its `where` and `orderBy` inputs
- **THEN** the output has `collect` with `status` typed as a list of `String`, and neither input has `collect`

#### Scenario: Not offered
- **WHEN** a dataset has only `String` fields, and defines no `weighted_avg`, `corr`, `covar_samp` or `covar_pop`
- **THEN** its `aggregate` has none of them, because no field can be the value of their field parameter, and no per-field `count` field

#### Scenario: Built-ins with a parameter are offered
- **WHEN** `orders` defines no `percentile`, `percentile_disc`, `percentile_approx`, `corr`, `covar_samp` or `covar_pop`
- **THEN** `aggregate` of `orders` has each of them with a non-null argument (`p`, or `other`) and the fields it allows

#### Scenario: A required parameter is planned with a stand-in
- **WHEN** `orders` defines no `percentile_disc`, and a client introspects `percentile_disc` under `aggregate` of `orders`
- **THEN** its `amount` field has the type that `POST /query` returns for `percentile_disc(orders.amount, p=0.5)`

#### Scenario: first and last need a default time dimension
- **WHEN** `orders` has no default time dimension, and then `ordered_at` is made its default time dimension
- **THEN** `aggregate` of `orders` has no `first` or `last` before, and has both after
