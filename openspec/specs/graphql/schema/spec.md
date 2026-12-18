# graphql/schema Specification

## Purpose
Defines the GraphQL schema that `slayer serve` generates from the stored models: which datasources, datasets, dimensions, metrics, aggregations and relationships it exposes, under which names and types, and how it follows changes to the models.

## Requirements

### Requirement: One object type and one aggregate type per dataset
The GraphQL schema SHALL be generated from the stored models. The query root SHALL have one field per datasource that has at least one exposed dataset, named by the datasource's GraphQL name (see "Names GraphQL cannot expose are skipped and announced"); each datasource field SHALL resolve to a namespace type with one root field per exposed dataset of that datasource, named by the dataset's GraphQL name. An exposed dataset is a non-hidden dataset that this capability does not skip. Each dataset SHALL have an object type and an aggregate type. The object type SHALL have one field per non-hidden field of that dataset (a dimension), one field per saved metric of that dataset, the field `aggregate`, and one field per addressable relationship to a non-hidden dataset, named by the relationship's canonical token. A relationship SHALL be addressable when the engine names it from that dataset by a canonical token, reverse hops included; a path through a hidden dataset SHALL NOT be offered. A relationship whose target is its own dataset SHALL NOT be offered, because selecting it from its own root visits the dataset twice, which `graphql/requests` "Paths that revisit a dataset are refused" refuses, and `_meta` SHALL list it as skipped with the reason `not a simple path`. The aggregate type SHALL have the same saved-metric fields, `aggregate` and relationship fields, and no dimension fields. The schema SHALL generate no other metric fields. A dataset root field SHALL return a nullable list of the dataset's object type. A dataset whose query, or one of whose saved metrics, uses a query variable SHALL be exposed, and a client SHALL pass the variable's value as "A root field takes the dataset's query variables" says. A dataset SHALL be skipped and listed in `_meta` with the reason `needs a variable` only when a query variable that its SQL or one of its filters uses has no default and a name that starts with `__`, because GraphQL cannot name that variable and no query on the dataset is right without its value. A saved metric that uses such a variable SHALL be skipped as a member: it SHALL be absent from every type of its dataset, `where` and `orderBy` included, and `_meta` SHALL list it with the kind `metric` and the reason `needs a variable`, while its dataset stays exposed, because only a query that reads that metric needs the value. A field whose own SQL or filter, or the definition of a field it reads, uses such a variable SHALL be skipped the same way, with the kind `field`, and SHALL get no save warning, as a dataset skip for `needs a variable` caused by its SQL or a filter gets none. A variable that starts with `__slayer_` skips its dataset first, as "Names GraphQL cannot expose are skipped and announced" says. A saved metric that needs a time dimension (a cumulative or `time_shift` metric) SHALL be offered, and its description SHALL end with a note that it needs a selected time granularity, placed as "The schema carries the model's descriptions" says. A root field that selects such a metric without a time granularity SHALL fail with `BAD_QUERY`, as `POST /query` refuses the same query. The names of member fields (dimensions, saved metrics, relationships and aggregation functions) SHALL be the models' names, unchanged.

Scenario data for this capability: datasource `shop` with datasets `orders(id Integer, amount Decimal, status String, ordered_at DateTime, customer_id Integer)` and `customers(id Integer primary key, region String, signed_up Date)`, a relationship `customers` on `orders` from `customer_id` to `customers.id`, and a saved metric `revenue = sum(amount)` on `orders`.

#### Scenario: Root, namespace and object fields
- **WHEN** a client introspects the schema of the scenario data
- **THEN** the query root has the field `shop`; its type has the fields `orders` and `customers`, each a list; the `orders` object type has exactly `id`, `amount`, `status`, `ordered_at`, `customer_id`, `revenue`, `aggregate` and the relationship field `customers`

#### Scenario: Aggregate type has no dimensions
- **WHEN** a client introspects the aggregate type of `orders`
- **THEN** it has exactly `revenue`, `aggregate` and the relationship field `customers`

#### Scenario: Hidden datasets and fields are absent
- **WHEN** the dataset `customers` is hidden, and the field `status` of `orders` is hidden
- **THEN** the `shop` namespace type has no field `customers`, the `orders` object type has no relationship field `customers`, and `status` is absent from the `orders` object type, its `where` and `orderBy` inputs and every function under `aggregate`

#### Scenario: A metric that needs a variable
- **WHEN** `orders` has the saved metric `above`, whose filter uses the query variable `threshold` with no default
- **THEN** the schema has the `orders` root field with the metric field `above`, the root field has a nullable `variables` argument whose input has the nullable field `threshold`, and `_meta` does not list `orders` as skipped

#### Scenario: A metric with a variable GraphQL cannot name
- **WHEN** `orders` has the saved metric `above`, whose filter uses the query variable `__threshold` with no default
- **THEN** the `shop` namespace type has the field `orders`, `above` is absent from the `orders` object type, its aggregate type and its `where` and `orderBy` inputs, and `_meta` lists `above` of `orders` with the kind `metric` and the reason `needs a variable`

#### Scenario: A dataset that needs a variable
- **WHEN** the dataset `big_orders` of `shop` has SQL that uses the query variable `min_amount` with no default
- **THEN** the `shop` namespace type has the field `big_orders`, whose `variables` argument is required and has the non-null field `min_amount`

#### Scenario: A variable GraphQL cannot name
- **WHEN** the dataset `big_orders` of `shop` has SQL that uses the query variable `__min` with no default
- **THEN** the `shop` namespace type has no field `big_orders`, and `_meta` lists `big_orders` as skipped with the reason `needs a variable`

#### Scenario: A metric that needs a time dimension
- **WHEN** `orders` has the saved metric `running = cumsum(revenue)` with no label or description, and a client selects `orders { status running }`
- **THEN** the `running` field's description is the note that it needs a selected time granularity, and the root field is `null` with a `BAD_QUERY` error, as `POST /query` refuses the same query

#### Scenario: A relationship to its own dataset
- **WHEN** `customers` has the relationship `referrer` from `referrer_id` to `customers.id`
- **THEN** the `customers` object type has no field `referrer`, and `_meta` lists it as skipped with the reason `not a simple path`

#### Scenario: Same members as the SQL interface
- **WHEN** the schema and the SQL-interface catalog are built from the same models
- **THEN** each dataset's object type has a dimension field for each field and a metric field for each measure the catalog lists for that relation, with the same names, and no other dimension or metric fields, except the names `_meta` lists as skipped

#### Scenario: A field that needs a variable GraphQL cannot name
- **WHEN** the dataset `orders` of `shop` has the field `scaled` with SQL `amount * {__k}`, the field `scaled_plus` with SQL `scaled + 1`, and no default for `__k`
- **THEN** the `shop` namespace type has the field `orders`, the `orders` object type, `where` and `orderBy` have no `scaled` and no `scaled_plus`, and `_meta` lists both as skipped with the kind `field` and the reason `needs a variable`

### Requirement: Nullability is fixed
A dataset root field SHALL be typed as a nullable list of non-null objects (`[shop_orders!]`). The namespace fields, `_meta` and its lists, `aggregate`, each function object under it, each time object and each relationship field SHALL be non-null. Every dimension field that is not a time object, every saved-metric field, `count`, each field under a function, each granularity field and `value` SHALL be nullable, and `collect` and an `Array` field SHALL be nullable lists of nullable values. A time dimension whose value is null SHALL be an object whose `value` and granularity fields are null. A to-one relationship with no matching row SHALL be an object whose fields are null.

#### Scenario: Nullability by introspection
- **WHEN** a client introspects the schema of the scenario data
- **THEN** the `shop` field is non-null, the `orders` field is `[shop_orders!]`, the `aggregate`, `aggregate.sum`, `ordered_at` and `customers` fields of `orders` are non-null, and `id`, `revenue`, `aggregate.count` and `aggregate.sum.amount` are nullable

#### Scenario: A time dimension with no value
- **WHEN** an order has no `ordered_at` and a client selects `orders { id ordered_at { value month } }`
- **THEN** that order's `ordered_at` is `{"value": null, "month": null}`

### Requirement: The schema shows only what the app's storage shows
The schema, `_meta` and the save warnings of `models/save-validation` SHALL be built from the storage the app was created with. On an access-filtered storage, no type, field, description or `_meta` entry SHALL name a datasource or dataset that the storage does not show. Hiding a dataset or member SHALL remove it from the schema and SHALL NOT change what `POST /query` can read.

#### Scenario: Access-filtered storage
- **WHEN** the app is created on an access-filtered storage that does not show `customers`
- **THEN** the schema has no `customers` root field and no `customers` relationship field on `orders`, and no `_meta` entry names `customers`

#### Scenario: Hidden is not access control
- **WHEN** `customers` is hidden and a client posts a `POST /query` body on `customers`
- **THEN** `POST /query` returns its rows, and GraphQL has no `customers` root field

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

### Requirement: Relationship fields follow the join direction
A relationship field SHALL lead to the target dataset's object type when the hop is provably to-one, and to the target's aggregate type otherwise. Every relationship field of an aggregate type SHALL lead to an aggregate type. A relationship field SHALL be non-null and SHALL hold one object, never a list. The depth of nesting SHALL be bounded only by the validation rules, not by the schema.

#### Scenario: To-one leads to the object type
- **WHEN** a client introspects `orders.customers` in the scenario data
- **THEN** its type is the `customers` object type, with `region` and `signed_up`

#### Scenario: To-many leads to the aggregate type
- **WHEN** a client introspects `customers.orders` in the scenario data
- **THEN** its type is the `orders` aggregate type, and selecting `customers { region orders { revenue aggregate { count } } }` returns one object per region with that region's revenue and order count

#### Scenario: Below an aggregate stays aggregate
- **WHEN** a client introspects `customers.orders.customers`
- **THEN** its type is the `customers` aggregate type

#### Scenario: A four-hop path
- **WHEN** a model has a simple relationship path of four hops from a dataset
- **THEN** the schema lets a client nest all four relationship fields from that dataset's root field

### Requirement: Field types follow the model's data types
Each dimension field SHALL be typed from its data type: `String` as `String`, `Integer` as `Long`, `Decimal` as `Decimal`, `Float` as `Float`, `Boolean` as `Boolean`, `Date` as `Date`, `Time` as `LocalTime`, `DateTime` as `DateTime`, `DateTimeTz` as `DateTimeTz`, `Array` as a list of its element type typed the same way (`[String]` for an `Array` of `String`) and as `[Value]` when the element type is unknown, and `Opaque`, an unknown type or no data type as `Value`. A metric or aggregation field SHALL be typed the same way from the type of the value the query returns (its projection cast), not from a declared or inferred data type, and as `Value` when the query gives none. A value computed as a float SHALL be `Float` even when the metric declares `Decimal`. `Long` SHALL serialize as a JSON number, `Decimal` as a string holding the exact digits, `Date`, `LocalTime`, `DateTime` and `DateTimeTz` as ISO 8601 strings, and `Value` as the value's JSON form. A `DateTime` value SHALL carry no offset. A `DateTimeTz` value SHALL be written as `POST /query` writes it: with the offset the database returns when its root field has no `timeZone`, and as the zone's wall clock with no offset when it has one (`graphql/requests` "A root field takes a time zone"), and a granularity field of a `DateTimeTz` dimension SHALL be `DateTime`, written as `POST /query` writes it. Result values SHALL be written by functions of the value codec module that writes the REST response. `Decimal` SHALL write a float the database returned in positional notation, never with an exponent; the date and time scalars SHALL write ISO 8601 text with a `T` between date and time, whatever text the driver returned; each custom scalar SHALL refuse a value it cannot represent. `Date` SHALL write a timestamp at midnight with no offset as its date, and SHALL refuse every other timestamp. A non-finite number (NaN, Infinity, -Infinity) in a `Float`, `Decimal` or `Value` position SHALL be `null` with no error, as `POST /query` writes it. An `Array` field SHALL have no `orderBy` entry. The scalars `Date` and `LocalTime` SHALL set `specifiedByURL` to `https://www.rfc-editor.org/rfc/rfc3339#section-5.6`, `DateTimeTz` SHALL set it to the same address, and `DateTime` SHALL set it to `https://www.iso.org/iso-8601-date-and-time-format.html`; `Long`, `Decimal` and `Value` SHALL state their format in their description.

#### Scenario: A DateTimeTz value under a zone
- **WHEN** a client selects `orders(timeZone: "Asia/Tokyo") { paid_at { value } }` and the instant of one order is `2025-01-31T23:30:00+00:00`
- **THEN** its `value` is `2025-02-01T08:30:00`, with no offset, as `POST /query` returns it with the same zone

#### Scenario: Decimal keeps its digits
- **WHEN** a query returns the `Decimal` value `12345678901234567.89` for the field `amount`
- **THEN** the response holds the string `"12345678901234567.89"` for that field

#### Scenario: Scalars name their format
- **WHEN** a client introspects the scalars `Date`, `LocalTime`, `DateTime`, `DateTimeTz` and `Decimal`
- **THEN** `Date`, `LocalTime` and `DateTimeTz` have the RFC 3339 `specifiedByURL`, `DateTime` has the ISO 8601 one, and `Decimal` has no `specifiedByURL` and a description that says it is a string of exact digits

#### Scenario: A field with no data type
- **WHEN** `orders` has a field `note` with no data type
- **THEN** the `note` field is typed `Value`, and its `where` entry is a `ValueFilter`

#### Scenario: Long and timestamps
- **WHEN** a query on SQLite returns `id` 9007199254740993 and `ordered_at` 2025-01-01 03:30
- **THEN** the response holds the JSON number `9007199254740993` and the string `"2025-01-01T03:30:00"`

#### Scenario: A float in a Decimal position
- **WHEN** the database returns the float `1.2345678901234568e16` for the `Decimal` field `amount`
- **THEN** the response holds the string `"12345678901234568"`

#### Scenario: Non-finite values are null
- **WHEN** the `Float` field `ratio` holds NaN in one row and Infinity in another
- **THEN** both `ratio` values are `null`, the response has no error, and `POST /query` writes the same rows with `null`

#### Scenario: Zoned and zone-less timestamps
- **WHEN** `orders` has `ordered_at` of type `DateTime` and `paid_at` of type `DateTimeTz`
- **THEN** `ordered_at.value` is typed `DateTime` and written with no offset, and `paid_at.value` is typed `DateTimeTz` and written as `POST /query` writes it, with the offset the database returns

#### Scenario: An Array field
- **WHEN** on DuckDB `orders` has the field `tags` of type `Array` of `String`
- **THEN** `tags` is typed `[String]`, selecting `orders { id tags }` returns each order's list, the `orderBy` input has no `tags` entry, and the `tags` filter is `StringListFilter` with only `eq`, `ne` and `isNull`

### Requirement: Filter inputs offer the operators of their type
Each filter input SHALL offer exactly these operators: `StringFilter` and `ValueFilter` offer `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`, `isNull`, `like`, `notLike` and `ilike`; the filters of `Long`, `Decimal`, `Float`, `Date`, `LocalTime`, `DateTime` and `DateTimeTz` offer `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn` and `isNull`; `BooleanFilter` offers `eq`, `ne` and `isNull`; and the filter of an `Array` field offers `eq`, `ne` and `isNull`. The filter of an `Array` field SHALL be `<Element>ListFilter`, named by its element scalar (`StringListFilter`), and `ValueListFilter` when the element type is unknown; its `eq` and `ne` SHALL take a list of the element scalar and SHALL compare as `POST /query` compares two lists (`models/list-columns`). Each operator SHALL have the meaning given in `graphql/requests` "Filters bind every value as a variable".

#### Scenario: Operators by type
- **WHEN** a client introspects `StringFilter`, `LongFilter` and `BooleanFilter`
- **THEN** `StringFilter` has `like`, `notLike` and `ilike`; `LongFilter` has `gt` and no `like`; `BooleanFilter` has `eq`, `ne` and `isNull` only

### Requirement: Scalar inputs and how they are read
A `Decimal` operand SHALL be a string or a number holding a decimal number: an optional sign, ASCII digits, an optional fraction and an optional exponent. A number, in the document or in `variables`, SHALL be read from its source text, so no digit is lost. A `Long` operand SHALL be an integer from -9,223,372,036,854,775,808 to 9,223,372,036,854,775,807. A `Value` operand SHALL be a string, a number, a boolean, or a list of them; an object or an enum literal SHALL be refused with `INVALID_QUERY`. A `Date`, `LocalTime`, `DateTime` or `DateTimeTz` operand SHALL be a string. GraphQL SHALL accept any string for these scalars and SHALL NOT read or check its text. It SHALL pass the text to the filter as a query variable, and the operand SHALL be compared as the same filter in `POST /query` compares the same text. An operand that `POST /query` refuses SHALL be answered as `graphql/requests` "Filters bind every value as a variable" states: the root field is `null` with a `BAD_QUERY` error at its path. A value that a `Date`, `LocalTime`, `DateTime` or `DateTimeTz` field returns, or that a granularity field of a time dimension returns, SHALL be compared as `POST /query` compares the same text when a client sends it back as an operand. So, as in `POST /query`, a `DateTimeTz` value sent back to `eq`, `ne`, `lt`, `lte`, `gt` or `gte` is refused, because a time literal takes no offset. On a database that stores timestamps as text, `in` and `notIn` compare the text as the database stores it, which can differ from the ISO text GraphQL writes.

#### Scenario: A Decimal number keeps its digits
- **WHEN** a client filters `amount: {eq: 12345678901234567.89}` as a document literal, and again through a JSON number variable, on a database with exact decimals that has an order with that amount
- **THEN** both return that order

#### Scenario: Time operands compare as POST /query compares them
- **WHEN** `SLAYER_NOW` is `2025-04-15T12:00:00` and a client filters `ordered_at: {value: {eq: $v}}` with `v` set to `"2025-03"`, `"2025"`, `"last 3 years"`, `"today"` and `"2025-03-01T00:00:00"`
- **THEN** each returns the rows that `POST /query` returns with the filter `ordered_at = '<v>'` for the same `v`

#### Scenario: A malformed time operand
- **WHEN** a client filters `ordered_at: {value: {eq: $v}}` with `v` set to `"2025-13-45"`, `""` and `"last 3 fortnights"` on a datasource with no `fortnight` granularity, and also filters the `Date` field `customers.signed_up` with `"2025-03-01T10:00:00"`
- **THEN** each request passes validation, and each root field gets the answer `POST /query` gives the same filter with the same text bound as a variable: the same rows, or `null` with a `BAD_QUERY` error at its path when `POST /query` refuses it

#### Scenario: A value received compares as POST /query compares it
- **WHEN** `orders` also has `opens_at` of type `Time` and, on DuckDB, `paid_at` of type `DateTimeTz`, and a client reads `ordered_at.value`, `ordered_at.month`, `opens_at`, `customers.signed_up.value` and `paid_at.value` of one order from a response, filters each with `eq` set to the value it read, and sends the same filter with the same text to `POST /query`
- **THEN** each GraphQL filter returns the rows that `POST /query` returns, except that the root field filtered on `paid_at` is `null` with a `BAD_QUERY` error, as `POST /query` refuses the same text

#### Scenario: A Value operand that is an object or an enum literal
- **WHEN** `note` has no data type and a filter is `{note: {eq: {a: 1}}}`, and another is `{note: {eq: open}}`
- **THEN** each request is refused with `INVALID_QUERY` and no query runs

#### Scenario: A Long out of range
- **WHEN** a client filters `id: {eq: 99999999999999999999}`
- **THEN** the request is refused at validation with `INVALID_QUERY`

#### Scenario: An offset on a time operand
- **WHEN** `orders` also has `paid_at` of type `DateTimeTz`, and a client filters `paid_at: {value: {gte: "2025-01-01T05:30:00+05:00"}}`, and the same operand on the `DateTime` field `ordered_at`
- **THEN** both requests pass validation, and each root field gets the answer `POST /query` gives the filters `paid_at >= '2025-01-01T05:30:00+05:00'` and `ordered_at >= '2025-01-01T05:30:00+05:00'`: the same rows, or `null` with a `BAD_QUERY` error at its path when `POST /query` refuses the filter

#### Scenario: A DateTimeTz operand without an offset
- **WHEN** a client filters `paid_at: {value: {gte: "2025-01-01 00:00:00"}}`
- **THEN** it returns the rows that `POST /query` returns with the filter `paid_at >= '2025-01-01 00:00:00'`

#### Scenario: A DateTimeTz period operand
- **WHEN** a client filters `paid_at: {value: {eq: "2025-03"}}`, then `paid_at: {value: {gte: "last month"}}` with `SLAYER_NOW` set to `2025-04-15T12:00:00`
- **THEN** each returns the rows that `POST /query` returns with the filters `paid_at = '2025-03'` and `paid_at >= 'last month'`

### Requirement: Time dimensions are objects with granularities
A dimension of type `Date`, `DateTime` or `DateTimeTz` SHALL be an object field with `value` (the dimension itself) and one field per granularity it supports: `day`, `week`, `week_sunday`, `month`, `quarter` and `year` for every such dimension; `hour`, `minute` and `second` for `DateTime` and `DateTimeTz`; and each custom granularity of its datasource whose base the dimension supports, named by the granularity. A dimension with a stamped granularity SHALL offer only its stamped granularity and the granularities it nests into (`month` gives `month`, `quarter` and `year`). A custom granularity SHALL follow the member name rule of "Names GraphQL cannot expose are skipped and announced", and one named `value` SHALL be skipped and listed in `_meta`. A custom granularity named like a built-in one is offered under the name the datasource gives it when it loads, as `POST /query` names it. A granularity field SHALL return the value truncated to that granularity, as `POST /query` returns that time dimension. Its scalar SHALL be the scalar of `value`, except that every granularity field of a `DateTimeTz` dimension SHALL be `DateTime`, because `POST /query` returns a truncated instant as a wall-clock value with no offset. A dimension of type `Time` SHALL be a plain `LocalTime` field.

#### Scenario: Month bucket
- **WHEN** a client selects `ordered_at { month }` with `revenue` on `orders`
- **THEN** the result has one object per calendar month, each with `ordered_at.month` the first instant of the month and `revenue` that month's sum

#### Scenario: A date has no hour
- **WHEN** a client introspects the type of `customers.signed_up`
- **THEN** it has `value`, `day`, `week`, `week_sunday`, `month`, `quarter` and `year`, and no `hour`, `minute` or `second`

#### Scenario: A stamped granularity
- **WHEN** `orders` has the `Date` field `m` with the stamped granularity `month`
- **THEN** the type of `m` has exactly `value`, `month`, `quarter` and `year`

#### Scenario: A custom granularity
- **WHEN** the datasource `shop` defines the custom granularity `fiscal_year` over dates
- **THEN** `ordered_at` and `signed_up` have a `fiscal_year` field, and `orders { ordered_at { fiscal_year } revenue }` equals `POST /query` with the time dimension `ordered_at` at `fiscal_year`

#### Scenario: A custom granularity named value
- **WHEN** the datasource `shop` defines a custom granularity named `value`
- **THEN** no time object has a second `value` field, and `_meta` lists the granularity as skipped

#### Scenario: A custom granularity named like a built-in
- **WHEN** the datasource `shop` defines a custom granularity named `month`
- **THEN** each time object has the built-in `month` field and the field `month_granularity`, the name loading the datasource gives the custom granularity and the name `POST /query` uses for it, and `_meta` lists no granularity

#### Scenario: A bucket of a zoned timestamp
- **WHEN** on DuckDB `orders` has `paid_at` of type `DateTimeTz` and a client selects `orders { paid_at { month } }`
- **THEN** `month` is typed `DateTime` and its text equals what `POST /query` returns for the time dimension `paid_at` at `month`, with no offset

#### Scenario: A Time dimension
- **WHEN** `orders` has the field `opens_at` of type `Time`
- **THEN** `opens_at` is a `LocalTime` field, not an object

### Requirement: Names GraphQL cannot expose are skipped and announced
A datasource or dataset name that is not a valid GraphQL name SHALL be adjusted: each character outside `[A-Za-z0-9_]` becomes `_`, and a leading digit gets a `_` prefix; a name that then starts with `__` SHALL be skipped. When an adjusted name equals a name that needs no adjusting in the same type, the unadjusted one SHALL keep it and the adjusted one SHALL be skipped; when two adjusted names collide, both SHALL be skipped, so the result does not depend on storage order. A field, saved metric, relationship or custom aggregation SHALL be skipped, never renamed, when its name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship SHALL also be skipped when its name is exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`, or collides with an earlier name in the same type, where dimensions come first, then saved metrics, then relationships. Names SHALL be compared with exact case. A skipped member SHALL be absent from every type of its dataset, `where` and `orderBy` included. One failing name SHALL never fail the schema. Every generated type name SHALL be checked by the same rule; a dataset whose type name would not be a valid GraphQL name, or would start with `__`, SHALL be skipped and listed in `_meta` with the reason `invalid name`, and a built schema SHALL NOT be used unless it passes GraphQL's own schema validation. Only datasources with at least one exposed dataset, and only exposed datasets, SHALL take part in the name comparison, and `_meta` SHALL list an adjusted name only when that name is in the schema. A relationship that the engine cannot address by a canonical token, such as two unnamed relationships between the same two datasets, SHALL be listed in `_meta` with the reason and the advice to name it. A datasource whose GraphQL name is `_meta` SHALL be skipped and listed in `_meta` as a reserved name. The query root SHALL have a field `_meta` that lists every adjusted name with its original and every skipped name with its actual cause, in the shape and with the reasons that "`_meta` has a fixed shape" gives. The canonical token of a relationship SHALL be the name the rule checks, with one exception: a token that is the name of the dataset on the relationship's far side, which is the token of a relationship with no name of its own, SHALL be replaced by that dataset's GraphQL name. The relationship field SHALL take that name, in the output types and in `where` and `orderBy`, and a query through it SHALL read the relationship by its token. A relationship whose own name is not a valid GraphQL name SHALL stay skipped. A dataset with a query variable whose name starts with `__slayer_`, declared or referenced in its SQL, with or without a default, SHALL be skipped and listed in `_meta` with the reason `reserved name`, before the check for a variable the caller must supply. A schema build SHALL log each skipped name that the previous build did not skip, once, at warning level, with its datasource, the dataset when there is one, and the reason. The rule SHALL be the same one that decides the save warning ("A save warns about names GraphQL cannot expose").

#### Scenario: Adjusted datasource name
- **WHEN** a datasource is named `sales-eu`
- **THEN** its query-root field is `sales_eu`, and `_meta` lists `sales-eu` as adjusted to `sales_eu`

#### Scenario: Adjusted name collides
- **WHEN** datasources `sales-eu`, `sales_eu`, `eu-west` and `eu west` exist
- **THEN** the query root has `sales_eu` for the datasource `sales_eu`, and no field for `sales-eu`, `eu-west` or `eu west`; `_meta` lists the three as skipped for the collision, and the server log has one warning for each

#### Scenario: Reserved field name
- **WHEN** `orders` has fields named `not` and `aggregate`
- **THEN** the `orders` object type, `where` and `orderBy` have no member field for either, `aggregate` is the aggregation field and `not` the filter combinator, `_meta` lists both as skipped as reserved names, and the server log has one warning for each

#### Scenario: Names compare with exact case
- **WHEN** `orders` has a field named `Not`
- **THEN** the `orders` object type has the field `Not`

#### Scenario: Leading double underscore
- **WHEN** `orders` defines the custom aggregation `__geo` with no parameter
- **THEN** `aggregate` of `orders` has no `__geo` field, and `_meta` lists it as skipped

#### Scenario: Colliding relationship skipped
- **WHEN** a dataset has a field named `customers` and a relationship named `customers`
- **THEN** the object type has the field `customers` from the field, the relationship field is absent, and `_meta` lists it as skipped for the collision

#### Scenario: A type name that would start with a double underscore
- **WHEN** datasources `shop` and `_` each have a dataset `customers`
- **THEN** `{ __typename }` and `shop { customers { region } }` are answered, and `_meta` lists `_`'s `customers` as skipped with the reason `invalid name`, because its type name would start with `__`

#### Scenario: A datasource with nothing to show
- **WHEN** the datasource `a_b` has only the hidden dataset `secret`, and the datasource `a-b` has the dataset `orders`
- **THEN** the query root has the field `a_b` for the datasource `a-b`, `_meta` lists `a-b` as adjusted to `a_b`, and no `_meta` entry names `secret`

#### Scenario: Relationships that cannot be addressed
- **WHEN** dataset `x` has an unnamed relationship to `y` through `y_id`, and `y` has an unnamed relationship to `x` through `x_id`
- **THEN** neither object type has a relationship field for the other, and `_meta` lists both with a reason that advises naming them

#### Scenario: A datasource named _meta
- **WHEN** the datasource `_meta` has the dataset `orders`
- **THEN** the query root field `_meta` is the schema's `_meta`, and it lists the datasource `_meta` as skipped with the reason `reserved name`

#### Scenario: A skipped name is logged once
- **WHEN** `orders` has a field named `not`, the schema is built, and a later save of `customers` makes the server build it again
- **THEN** the server log has one warning for the field `not`, from the first build

#### Scenario: A relationship to a dataset with an adjusted name
- **WHEN** datasource `shop` has the datasets `orders` and `order-items`, and `order-items` has an unnamed relationship to `orders`
- **THEN** the type of `order-items` (`shop_order_items`) has the field `orders`, the type of `orders` has the reverse field `order_items`, `orders { order_items { aggregate { count } } }` returns what `POST /query` returns for the path `order-items`, and `_meta` lists no relationship as skipped

#### Scenario: A named relationship with an invalid name
- **WHEN** `orders` has a relationship named `line-items` to `order-items`
- **THEN** the type of `orders` has no field for it, and `_meta` lists the relationship `line-items` as skipped with the reason `invalid name`

#### Scenario: A stored dataset with a reserved variable
- **WHEN** a dataset stored before the save refusal existed has the query variable `__slayer_w0` with a default
- **THEN** the schema has no root field for it, `_meta` lists it as skipped with the reason `reserved name`, and `POST /query` on it runs as before

### Requirement: Type names do not depend on order
Each dataset's types SHALL be named from exact names: the datasource's GraphQL name, an underscore and the dataset's GraphQL name form the stem, which names the object type; every other type of the dataset SHALL add a fixed suffix after an underscore, and a type made for one aggregation function or one time dimension SHALL also carry that function's or dimension's exact name after an underscore (`shop_orders`, `shop_orders_Aggregate`, `shop_orders_Aggregate_sum`, `shop_orders_Time_ordered_at`). A namespace type SHALL be `Namespace_` and the datasource's GraphQL name. The fixed types SHALL be `Query`, `_Meta`, `_MetaAdjusted`, `_MetaSkipped`, `SortDirection`, the scalars `Long`, `Decimal`, `Date`, `LocalTime`, `DateTime`, `DateTimeTz` and `Value`, the `<Scalar>Filter` and `<Element>ListFilter` inputs, and GraphQL's own types. Every type name SHALL be a valid GraphQL name. No type name SHALL be numbered to tell it from another. When two datasets, in one datasource or in two, would still produce the same type name, all of them SHALL be skipped, logged and listed in `_meta` with the other dataset's datasource and name, and the save that causes it SHALL warn as `models/save-validation` says. A dataset whose type name equals a namespace type name or a fixed type name SHALL be treated the same way: the dataset SHALL be skipped, logged and listed in `_meta` with the type it meets, and the namespace or fixed type SHALL keep its name. Adding a member or a dataset SHALL never change the name of a type that exists.

#### Scenario: Names that differ only by underscores or case
- **WHEN** `orders` defines the custom aggregations `foo_bar` and `fooBar` and has the time dimensions `ordered_at` and `orderedAt`, and datasource `shop` also has datasets `order_items` and `orderItems`
- **THEN** `aggregate` of `orders` has both `foo_bar` and `fooBar`, both time dimensions are fields, the two datasets have the object types `shop_order_items` and `shop_orderItems`, and no type name is numbered to tell it from another

#### Scenario: Adding a member keeps type names
- **WHEN** a custom aggregation is added to `orders` and saved while the server runs
- **THEN** every type name that existed before still exists, for the same function or dimension

#### Scenario: Datasources that differ by an underscore or a leading digit
- **WHEN** datasources `shop`, `_shop` and `1shop` each have a dataset `orders`
- **THEN** the query root has `shop`, `_shop` and `_1shop`, their object types are `shop_orders`, `_shop_orders` and `_1shop_orders`, and every root field answers

#### Scenario: Datasets whose type names coincide
- **WHEN** datasource `shop` has datasets `orders` and `orders_Aggregate`
- **THEN** neither dataset has a root field, and `_meta` lists both as skipped because their type names coincide

#### Scenario: Datasets in two datasources whose type names coincide
- **WHEN** datasource `sales` has datasets `eu_orders` and `customers`, and datasource `sales_eu` has datasets `orders` and `returns`
- **THEN** neither `sales.eu_orders` nor `sales_eu.orders` has a root field, `_meta` lists each with the other, and `sales.customers` and `sales_eu.returns` answer

#### Scenario: A dataset type name that meets a namespace type
- **WHEN** datasource `shop` has the dataset `orders`, and datasource `Namespace` has the dataset `shop`
- **THEN** the query root has `shop` with its type `Namespace_shop` and the root field `orders`, `Namespace.shop` has no root field, and `_meta` lists it as skipped because its type name meets the namespace type `Namespace_shop`

### Requirement: The schema carries the model's descriptions
The schema SHALL carry the description of each dataset on its object type, its aggregate type and its root field; of each field, saved metric and relationship on its field; of each custom aggregation on its function field under `aggregate`; and of each field on its field under each function. When a field or saved metric has a `label` and a description, the GraphQL description SHALL be the label, a blank line, then the description; when it has only one of them, that one. The note of a saved metric that needs a time dimension SHALL follow the label and description after a blank line, and SHALL be the whole description when the metric has neither. Any other member with neither SHALL have no description. The built-in parts SHALL also carry descriptions: the `where`, `orderBy`, `limit`, `offset` and `timeZone` arguments, each filter operator and `and`, `or` and `not`, `aggregate`, `count`, each built-in function field, a time field's `value` and granularity fields, the sort directions, and `_meta` with its fields. A built-in aggregation whose parameters the dataset sets, and to which the dataset gives no description of its own, SHALL carry the built-in's description followed by a sentence that names each parameter and the expression it is set to.

#### Scenario: Dataset and field descriptions
- **WHEN** `orders` has the description `One row per order` and its field `amount` has the label `Order amount` and the description `Net of discounts`
- **THEN** introspection gives the `orders` object type, its aggregate type and the `orders` root field the description `One row per order`, and the `amount` field, on the object type and under `sum`, the description `Order amount`, a blank line, `Net of discounts`

#### Scenario: Metric and custom aggregation descriptions
- **WHEN** the saved metric `revenue` has the description `Gross revenue` and the custom aggregation `geomean` has the description `Geometric mean`
- **THEN** the `revenue` field has the description `Gross revenue` and the `geomean` field under `aggregate` has `Geometric mean`

#### Scenario: A built-in with a parameter the dataset sets names it
- **WHEN** `orders` defines `weighted_avg` with its `weight` set to `customer_id` and no description
- **THEN** the description of `weighted_avg` under `aggregate` is the built-in's description followed by a sentence naming `weight` and `customer_id`

#### Scenario: Built-in parts are described
- **WHEN** a client introspects the `orders` root field, its `where` input, `aggregate` and the `_meta` field
- **THEN** `where`, `orderBy`, `limit`, `offset`, `gt`, `in`, `and`, `aggregate`, `count`, `sum` and `_meta` each have a non-empty description

#### Scenario: No description
- **WHEN** the field `status` has no label and no description
- **THEN** the `status` field has no description

#### Scenario: Relationship description
- **WHEN** the relationship `customers` of `orders` has the description `The buyer`
- **THEN** the `customers` field of the `orders` object type and of its aggregate type has the description `The buyer`

#### Scenario: The time note follows the description
- **WHEN** the saved metric `running = cumsum(revenue)` has the description `Running revenue`
- **THEN** the `running` field's description is `Running revenue`, a blank line, then the note that it needs a selected time granularity

### Requirement: The schema follows the stored models
The first schema SHALL be built when the app starts, in the background; a failed build SHALL NOT fail startup. After a dataset or datasource is saved, changed or deleted, the first request that finds a storage fingerprint different from the one of the last schema SHALL start a build from the stored models as they are then, without a restart. That request, and every request that arrives while the build runs, SHALL be answered with the last schema built; every request that arrives after the build has finished SHALL be answered with the new one. Until a first schema exists, a request that arrives while a build runs SHALL wait for that build; a request that arrives when no build runs SHALL start one and wait for it when the fingerprint has changed or the rebuild back-off has passed, and SHALL otherwise be answered at once as `graphql/requests` says for a missing schema. When the build a request waits for fails, that request SHALL also be answered as `graphql/requests` says for a missing schema. A schema SHALL be built successfully at most once per storage fingerprint, with the fingerprint read before and after the models are loaded and the schema kept for it only when the two readings match. A build whose readings differ SHALL serve its schema, SHALL NOT record it for either fingerprint, and the next request SHALL start a new build. After a failed build, the build SHALL be tried again when the fingerprint changes or, at the latest, after the rebuild back-off. A storage that reports no fingerprint, or whose fingerprint read raises an error, SHALL be treated as a storage with an unknown fingerprint and SHALL be built again at most once per rebuild back-off. When a build fails, the server SHALL keep answering with the last schema it built, and SHALL log the failure once per run of failed builds: the first failure after a successful build, or after startup, is logged, and the next one is logged only after a build has succeeded. A stored datasource document, dataset, semantic model document, relationship or model-scoped metric that fails to load SHALL be skipped, logged and listed in `_meta` with the reason `failed to load`, and the rest of the schema SHALL be built. Each SHALL be listed by its kind: a dataset as that dataset; a semantic model document as each dataset it lists, over every file that declares it, or as the model itself with the kind `semantic_model` when the datasets it lists cannot be read; a relationship as that relationship of the dataset declaring it; a model-scoped metric as that metric, with no dataset. Identical entries SHALL be listed once. A dataset whose types fail to build SHALL be skipped, logged and listed in `_meta` with the reason `failed to build`, and the rest of the schema SHALL be built. A root field whose dataset or member does not exist when its query runs SHALL fail with `BAD_QUERY` naming the field. The answer to an introspection operation that defines no variables SHALL be computed at most once per schema, document and `operationName`; the server SHALL keep at most 32 such answers per schema and drop the least recently used one first. An introspection operation that defines variables SHALL be answered without this cache. `_meta.schemaHash` SHALL change when the printed schema changes and SHALL stay the same while it does not.

#### Scenario: A saved field appears
- **WHEN** a field is added to `orders` and saved while the server runs, a request then arrives, and the build it starts finishes
- **THEN** the next introspection shows the field on the `orders` object type

#### Scenario: A deleted dataset disappears
- **WHEN** `customers` is deleted while the server runs, a request then arrives, and the build it starts finishes
- **THEN** a request that selects `shop { customers { aggregate { count } } }` fails validation as an unknown field

#### Scenario: A failed build keeps the last schema
- **WHEN** the schema was built once, a model changes, and reading the stored models then fails
- **THEN** the request is answered with the last schema built, and the server log has the failure

#### Scenario: A first failed build is retried
- **WHEN** the first build fails once because the stored models cannot be read, and the storage then recovers without any model change
- **THEN** requests before the back-off ends answer HTTP 503 with `Retry-After`, and the first request after it is answered with a schema

#### Scenario: Requests during a rebuild
- **WHEN** a build runs after a save, and a request arrives before it finishes
- **THEN** the request is answered with the last schema built, without waiting for the build

#### Scenario: A storage with no fingerprint
- **WHEN** the storage reports no fingerprint and 100 requests arrive within one back-off
- **THEN** the schema is built at most once in that interval

#### Scenario: Built at startup
- **WHEN** `slayer serve` starts on readable storage, and again on storage whose models cannot be read
- **THEN** in the first case, once startup has finished and the startup build has completed, the first request is answered without starting a build; in the second the server starts and answers `POST /query`

#### Scenario: A request waits for the first build, which fails
- **WHEN** no schema was ever built, the first build is running, a request arrives, and that build then fails
- **THEN** the request waits for the build and then answers HTTP 503 with an `INTERNAL` error and `Retry-After`

#### Scenario: A fingerprint read that raises
- **WHEN** the schema was built once and the storage's fingerprint read then raises an error on every call while 100 requests arrive within one back-off
- **THEN** every request is answered with the last schema built, and the schema is built at most once in that interval

#### Scenario: A dataset whose types fail to build
- **WHEN** building the types of the dataset `returns` of `shop` raises an error, and `orders` and `customers` build
- **THEN** `shop` has the root fields `orders` and `customers`, `_meta` lists `returns` as skipped with the reason `failed to build`, and the server log has the failure

#### Scenario: A document that fails to load
- **WHEN** the stored document of the dataset `returns` of `shop` cannot be loaded, and `orders` and `customers` load
- **THEN** `shop` has the root fields `orders` and `customers`, and `_meta` lists `returns` as skipped with the reason `failed to load`

#### Scenario: The datasource model fails to load
- **WHEN** the dataset document of `returns` of `shop` cannot be read, and the datasource model `shop` lists `customers`, `orders` and `returns`
- **THEN** the schema has no `shop` namespace, and `_meta` lists each of `customers`, `orders` and `returns` as a skipped dataset with the reason `failed to load` and a `detail` naming the semantic model `shop`

#### Scenario: A semantic model document whose text does not read
- **WHEN** the semantic model document `refunds` of `shop` is not YAML, and `orders` and `customers` load
- **THEN** `shop` has the root fields `orders` and `customers`, and `_meta` lists `{"datasource": "shop", "dataset": null, "member": "refunds", "kind": "semantic_model", "reason": "failed to load"}`

#### Scenario: A semantic model declared by two files
- **WHEN** two files of `shop` declare the semantic model `refunds`, one listing `returns` and the other `credits`
- **THEN** `_meta` lists both `returns` and `credits` as skipped datasets with the reason `failed to load`

#### Scenario: A relationship that fails to load
- **WHEN** `orders` declares a relationship to `customers`, and `customers` fails to load because two semantic models declare it
- **THEN** `_meta` lists the relationship `customers` of `orders` with the kind `relationship` and the reason `failed to load`, lists `customers` as a skipped dataset, and `orders` keeps its other members

#### Scenario: A model-scoped metric that fails to load
- **WHEN** a model-scoped metric `margin` of `shop` reads a field no dataset of `shop` declares
- **THEN** `_meta` lists `{"datasource": "shop", "dataset": null, "member": "margin", "kind": "metric", "reason": "failed to load"}`

#### Scenario: An introspection operation with variables is not cached
- **WHEN** a client sends `query($n: String!) { __type(name: $n) { name } }` with `n` set to `shop_orders`, then to `shop_customers`
- **THEN** the first answer names `shop_orders` and the second names `shop_customers`

#### Scenario: The schema hash follows the schema
- **WHEN** a field is added to `orders` and the build finishes, and later a save leaves the printed schema the same
- **THEN** `_meta.schemaHash` differs after the first save and is unchanged after the second

### Requirement: `_meta` has a fixed shape
The query root field `_meta` SHALL have the type `_Meta` with the fields `schemaHash: String!`, `adjusted: [_MetaAdjusted!]!` and `skipped: [_MetaSkipped!]!`. `schemaHash` SHALL be the lowercase hexadecimal SHA-256 of the schema printed by graphql-core's `print_schema`, encoded as UTF-8. `_MetaAdjusted` SHALL have `datasource: String!`, the datasource's name in the model, `dataset: String`, the dataset's name in the model or null for a datasource, `original: String!`, the name in the model that was adjusted, and `name: String!`, its name in the schema. `_MetaSkipped` SHALL have `datasource: String!`, `dataset: String`, null for a datasource, a semantic model or a model-scoped metric, `member: String`, the semantic model's name for the kind `semantic_model` and null for a dataset or a datasource, `kind: String!`, one of `datasource`, `dataset`, `semantic_model`, `field`, `metric`, `relationship`, `aggregation` and `granularity`, `reason: String!`, and `detail: String`. `reason` SHALL be one of `invalid name`, `reserved name`, `collision`, `coinciding type names`, `needs a variable`, `not a simple path`, `unaddressable relationship`, `failed to load` and `failed to build`. `detail` SHALL name the rival for `collision` and `coinciding type names`, name the saved metric for `needs a variable` when a metric causes it, give the advice to name the relationships for `unaddressable relationship`, name the semantic model for `failed to load` when a dataset is skipped because its semantic model document fails to load, and be null when the reason needs no more words. Every name in `_meta` SHALL be the name in the model, except `_MetaAdjusted.name`.

#### Scenario: The shape of _meta
- **WHEN** a client introspects `_Meta`, `_MetaAdjusted` and `_MetaSkipped`
- **THEN** they have exactly the fields and types this requirement lists

#### Scenario: A collision names its rival
- **WHEN** `orders` has a field `customers` and a relationship `customers`, and a client selects `_meta { skipped { dataset member kind reason detail } }`
- **THEN** one entry is `{"dataset": "orders", "member": "customers", "kind": "relationship", "reason": "collision", "detail": ...}` whose `detail` names the field `customers`

#### Scenario: A dataset skipped with its semantic model names the model
- **WHEN** the semantic model document `refunds` of `shop`, listing `returns`, fails to load, and a client selects `_meta { skipped { dataset kind reason detail } }`
- **THEN** one entry is `{"dataset": "returns", "kind": "dataset", "reason": "failed to load", "detail": ...}` whose `detail` names the semantic model `refunds`

#### Scenario: The hash is the SHA-256 of the printed schema
- **WHEN** a test reads `_meta.schemaHash` and prints the schema the server serves with `print_schema`
- **THEN** the hash is the lowercase hexadecimal SHA-256 of that text

### Requirement: A save warns about names GraphQL cannot expose
In a process that serves GraphQL, saving a dataset SHALL succeed and SHALL return one warning for each name that the GraphQL API skips in that dataset, and for each name in another dataset that the save causes the GraphQL API to skip, by the rules of "Names GraphQL cannot expose are skipped and announced", "Type names do not depend on order" and "Aggregation functions take their parameters as arguments", decided by the same function the schema build uses, with the parameters of each aggregation read for the dialect of its dataset's datasource, over every dataset that the app's storage shows: a field, saved metric, relationship (by its canonical token, reverse hops included) or custom aggregation whose name is not a valid GraphQL name or starts with `__`; a field, saved metric or relationship named exactly `aggregate`, `and`, `or`, `not`, `null`, `true` or `false`; a name that collides with an earlier one in the same type; an aggregation with a parameter that has no default and a name that is not a valid GraphQL name or starts with `__`, which leaves the aggregation out; a relationship the engine cannot address; a relationship whose target is its own dataset; a saved metric whose query uses a variable that has no default and whose name starts with `__`, which leaves that metric out; a custom aggregation named `count` in any case; and a dataset that is skipped because its name or its type names collide. A saved metric whose query uses any other variable SHALL get no warning, because a GraphQL client passes the value. Skips caused by datasource names or custom granularities SHALL NOT be warned at a dataset save; the server log and `_meta` list them. A hidden dataset SHALL get no warning for its own members. Each warning SHALL name the dataset, the member when there is one, its kind and the reason, and SHALL say that only the GraphQL API leaves it out. The warning SHALL be returned on the save responses of REST and of the MCP server mounted in the same app, through the save-warning providers of `models/save-validation`. A save in a process that does not serve GraphQL, such as standalone `slayer mcp`, the CLI, or an engine an application builds itself, SHALL return no such warning; an application SHALL be able to register the same warning on an engine of its own. The warning for a saved metric that needs a variable GraphQL cannot name SHALL name every such metric of the dataset. A field with the name of a parameter of a function that allows it SHALL get no warning, because the GraphQL API leaves it out of two inputs of that function only, and `_meta` lists it. The warning for an aggregation with a parameter GraphQL cannot name SHALL name the parameter. A save SHALL decide the rules that read one dataset's members only for the saved dataset and for the datasets with a relationship to or from it; for every other dataset it SHALL use what it decided while that dataset was last unchanged. The name SHALL keep working on every other surface.

#### Scenario: Reserved field name at save
- **WHEN** a dataset with a field named `not` is saved over REST
- **THEN** the save succeeds and its response carries one warning naming the dataset, the field `not`, the reason "reserved name" and the GraphQL API, and a `POST /query` on that field runs as before

#### Scenario: Invalid name
- **WHEN** a dataset with a field named `order total`, a custom aggregation named `__geo` and a custom aggregation named `__trim` with a defaulted parameter is saved
- **THEN** the save succeeds with one warning for each

#### Scenario: Collision within a type
- **WHEN** a dataset with a field named `customers` and a relationship named `customers` is saved
- **THEN** the save warns about the relationship `customers` for the collision

#### Scenario: Exact case
- **WHEN** a dataset with a field named `Not` is saved
- **THEN** the save carries no such warning

#### Scenario: A save that makes another dataset's name collide
- **WHEN** `customers` has a field `orders`, and `orders` is saved with a relationship `customers` from `customer_id` to `customers.id`
- **THEN** the save of `orders` warns that the relationship field `orders` on `customers` (the reverse hop) is skipped for the collision

#### Scenario: A metric that needs a variable at save
- **WHEN** a dataset with the saved metric `above`, whose filter uses the query variable `threshold` with no default, is saved
- **THEN** the save succeeds with no GraphQL name warning

#### Scenario: A metric with a variable GraphQL cannot name
- **WHEN** a dataset with the saved metric `above`, whose filter uses the query variable `__threshold` with no default, is saved
- **THEN** the save succeeds with one warning naming the metric `above` with the reason `needs a variable`, saying that GraphQL cannot pass the variable and leaves the metric out

#### Scenario: A field with the name of a parameter at save
- **WHEN** a dataset with the numeric field `weight` is saved over REST
- **THEN** the save succeeds with no GraphQL name warning, and `_meta` lists the field `weight` as "A field with the name of a parameter" says

#### Scenario: An aggregation with a parameter GraphQL cannot name at save
- **WHEN** a dataset with the aggregation `plus`, whose expression is `sum({value}) + {__x}` and which gives `__x` no default, is saved over REST
- **THEN** the save succeeds with one warning naming the aggregation `plus`, the reason "invalid name" and the parameter `__x`

#### Scenario: A relationship to its own dataset at save
- **WHEN** `customers` is saved with the relationship `referrer` from `referrer_id` to `customers.id`
- **THEN** the save warns that the relationship `referrer` is left out of the GraphQL API because it leads back to its own dataset

#### Scenario: A hidden dataset
- **WHEN** a hidden dataset with a field named `not` is saved
- **THEN** the save carries no GraphQL name warning

#### Scenario: Coinciding type names
- **WHEN** datasource `sales_eu` has the dataset `orders`, and the dataset `eu_orders` is saved in datasource `sales`
- **THEN** the save warns that both datasets are skipped because their type names coincide, naming both

#### Scenario: A custom aggregation named count at save
- **WHEN** a dataset with the aggregation `count` and its own expression is saved
- **THEN** the save succeeds with one warning naming the aggregation `count` and the reason "reserved name"

#### Scenario: Relationships that cannot be addressed at save
- **WHEN** dataset `y` has an unnamed relationship to `x`, and `x` is saved with an unnamed relationship to `y`
- **THEN** the save warns about the pair and advises naming the relationships

#### Scenario: Saved over the mounted MCP server
- **WHEN** a dataset with a field named `not` is saved through the MCP server mounted in a `slayer serve` app
- **THEN** the save's response carries the warning naming the field `not` and the GraphQL API

#### Scenario: Standalone MCP
- **WHEN** the same dataset is saved through a standalone MCP server, which serves no GraphQL
- **THEN** the save succeeds with no GraphQL name warning

#### Scenario: A bare engine
- **WHEN** the same dataset is saved through an engine built in Python with no provider registered
- **THEN** the save succeeds with no GraphQL name warning

#### Scenario: An application registers the warning
- **WHEN** an application registers the GraphQL name warning on its own engine and saves the same dataset through it
- **THEN** the save carries the warning

#### Scenario: Two metrics that need a variable
- **WHEN** a dataset with the saved metrics `above` and `below`, each using a query variable with no default whose name starts with `__`, is saved over REST
- **THEN** the warning with the reason `needs a variable` names `above` and `below`, in model order

#### Scenario: An unrelated dataset is not decided again
- **WHEN** datasource `shop` holds `orders`, `customers` (related to `orders`) and `products` (related to neither), all saved before, and `orders` is saved again
- **THEN** the save reads the members of `orders` and `customers` to decide their names, and does not read the members of `products`

### Requirement: A schema build does not block requests
While a schema is built, the server SHALL answer other requests. The stored datasources and datasets SHALL be read first; naming, typing each saved metric and aggregation, building the types and GraphQL's own schema validation SHALL then run without holding the server's event loop. A schema built this way SHALL equal the schema the same models give when built in one piece.

#### Scenario: A slow build does not stall the server
- **WHEN** typing one dataset is made to take 300 milliseconds of processor time, and the schema is built while a second task wakes every 10 milliseconds on the server's event loop
- **THEN** no two wake-ups of that task are more than 100 milliseconds apart

#### Scenario: The same schema
- **WHEN** the shop models are built into a schema
- **THEN** the printed schema equals the one the same models gave before this requirement

#### Scenario: Typing runs off the event loop
- **WHEN** a schema is built
- **THEN** every request to the engine for a returned type is made on a thread other than the event loop's

### Requirement: A rebuild repeats only what changed
The type of the value each saved metric and aggregation returns SHALL be kept per dataset, for as long as the dataset, the datasets connected to it by relationships, and its datasource's database type are unchanged; a rebuild SHALL ask the engine again only for a dataset for which one of them changed. A build that finds the stored datasets, the datasources' database types and custom granularities, the datasource priority and the documents that fail to load all equal to those of the schema it serves SHALL keep that schema and its cached introspection answers, and SHALL record the new storage fingerprint for it, so a write that changes no model, such as a saved memory or an embedding, builds no schema. The saved metrics that need a time dimension SHALL be typed apart from the others, with the dataset's default time dimension at a granularity, so that they do not make the engine type the dataset's other members one by one. Such a metric of a dataset with no default time dimension SHALL be typed `Value`, and the server SHALL log that once while the dataset and the datasets connected to it are unchanged, not at every build.

#### Scenario: An unrelated save
- **WHEN** the schema of `orders` and `customers` is built, and an unrelated dataset `products` is then saved and the schema rebuilt
- **THEN** the rebuild asks the engine for returned types of `products` only

#### Scenario: A saved memory
- **WHEN** the schema is built, a memory is saved, and a request arrives
- **THEN** no returned type is asked for, the served schema is the same object as before, and a cached introspection answer is still served from the cache

#### Scenario: A metric that needs a time dimension
- **WHEN** `orders`, which has a default time dimension, gains the saved metric `running` (`cumsum(revenue)`) and the schema is built
- **THEN** the engine is asked once for the other members of `orders` and once for `running`, and `running` has the type of the value its query returns

#### Scenario: A time metric with no time dimension
- **WHEN** a dataset with no default time dimension has the saved metric `running`, and the schema is built twice with no model change between
- **THEN** `running` is `Value`, and the server log has one line about it

### Requirement: The introspection answer cache is bounded in bytes
The cached introspection answers of one schema SHALL take at most the configured number of bytes, counted as the encoded answers, as well as at most 32 answers. The server SHALL drop the least recently used answer first, and SHALL NOT cache an answer larger than the maximum. The default SHALL be 67,108,864 bytes, set by `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES`, a positive integer no larger than 2,147,483,647; an invalid value SHALL fail the server at startup with a message naming the variable. A cached answer SHALL be sent as it was first encoded.

#### Scenario: Answers past the byte maximum
- **WHEN** the maximum is set to twice the size of one answer plus one byte, and three introspection documents that differ only in whitespace are sent in turn
- **THEN** the cache holds the second and third answers, and the first is computed again when it is next asked for

#### Scenario: An answer larger than the maximum
- **WHEN** the maximum is smaller than one introspection answer
- **THEN** the answer is sent and not cached

#### Scenario: A setting that is not a positive integer
- **WHEN** the server starts with `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES=-1`
- **THEN** startup fails with a message naming `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES`

### Requirement: A schema that fails validation loses only the datasets at fault
When a built schema fails GraphQL's own schema validation, the server SHALL find, for each validation error, the dataset whose type the error names, SHALL build the schema once more without those datasets, and SHALL list each of them in `_meta` with the reason `failed to build` and log it. When an error names no dataset's type, or the second schema fails validation too, the build SHALL fail as "The schema follows the stored models" says for a failed build.

#### Scenario: One dataset's type fails validation
- **WHEN** the types built for `orders` make GraphQL's schema validation fail, and the types of `customers` do not
- **THEN** the served schema has `customers` and no `orders`, and `_meta` lists `orders` as skipped with the reason `failed to build`

#### Scenario: An error that names no dataset
- **WHEN** GraphQL's schema validation fails with an error that names no dataset's type
- **THEN** the build fails, and the last schema built keeps serving

### Requirement: Aggregation functions take their parameters as arguments
Each function field under `aggregate` SHALL take one GraphQL argument per parameter of its aggregation, named by the parameter. A parameter that the dataset gives a default SHALL be a nullable argument, and a parameter with no default SHALL be a non-null argument. This SHALL hold for a custom aggregation and for a built-in, whose default is the one that a dataset aggregation of the built-in's name sets. The arguments SHALL be in a fixed order: for a built-in its parameter order, and for a custom aggregation its declared parameters, then the other placeholders of its expression in the order they first appear. `value` and `window` SHALL NOT be arguments, and a function with no parameters SHALL have no arguments. In the `where` and `orderBy` inputs, the input object of each function SHALL have one key per parameter, next to its field keys, with the name, type and nullability of the argument. A selection or an input that names no argument and no parameter key SHALL mean the aggregation with the dataset's defaults, so every document that is valid without arguments keeps its meaning. The parameters of an aggregation SHALL be the names the engine accepts as arguments of that aggregation on the dialect of the dataset's datasource, read by the engine and not by GraphQL: a placeholder the engine does not read, such as one inside an SQL comment, is no parameter, and a placeholder written with spaces inside its braces is one. A parameter whose name is not a valid GraphQL name, or starts with `__`, SHALL NOT be an argument or a parameter key. When the dataset gives such a parameter a default, the default SHALL always apply. When it gives none, the function SHALL NOT be offered for that dataset, and `_meta` SHALL list it as skipped with the kind `aggregation`, the reason `invalid name` and a `detail` that names the parameter. An aggregation whose expression the engine cannot read SHALL NOT be offered, and `_meta` SHALL list it with the kind `aggregation` and the reason `failed to build`. Neither case SHALL keep another function or another dataset out of the schema.

Scenario data for the parameter requirements: `orders` of the capability's scenario data with the field `quantity Integer`, and these aggregations: `trimmed_mean` with the expression `avg(CASE WHEN {value} BETWEEN {low} AND {high} THEN {value} END)` and the parameters `low` defaulting to `0` and `high` defaulting to `1000`; `share_above` with the expression `avg(CASE WHEN {value} >= {threshold} THEN 1.0 ELSE 0.0 END)` and no declared parameter; `capped_sum` with the expression `sum(LEAST({value}, {cap})) * {factor}` and the parameter `factor` defaulting to `1`; `per_unit` with the expression `sum({value}) / sum({by})` and the parameter `by` defaulting to `quantity`; and `percentile` with the parameter `p` defaulting to `0.9`.

#### Scenario: Arguments of a custom aggregation with defaults
- **WHEN** a client introspects `trimmed_mean` under `aggregate` of `orders`
- **THEN** it has exactly the arguments `low: Float` and `high: Float`, both nullable

#### Scenario: A parameter with no default is required
- **WHEN** a client introspects `share_above` and `capped_sum` under `aggregate` of `orders`
- **THEN** `share_above` has exactly `threshold: Float!`, and `capped_sum` has exactly `factor: Float` and `cap: Float!`

#### Scenario: A built-in with and without a dataset default
- **WHEN** a client introspects `percentile` and `percentile_disc` under `aggregate` of `orders`
- **THEN** `percentile` has `p: Float` and `percentile_disc` has `p: Float!`

#### Scenario: The same keys in where and orderBy
- **WHEN** a client introspects the `share_above` entry of the `aggregate` entry of the `where` and `orderBy` inputs of `orders`
- **THEN** each has the key `threshold: Float!` and one key per field that `share_above` allows

#### Scenario: A function without parameters is unchanged
- **WHEN** a client introspects `sum` under `aggregate` of `orders` and its entry in the `where` input
- **THEN** the field has no arguments, and the input has only field keys

#### Scenario: A placeholder inside a comment is no parameter
- **WHEN** `orders` defines the aggregation `noted` with the expression `sum({value}) /* {note} */`
- **THEN** `noted` has no arguments, and `orders { aggregate { noted { amount } } }` returns the value of `POST /query` for `noted(orders.amount)`

#### Scenario: A placeholder with spaces is a parameter
- **WHEN** `orders` defines the aggregation `raised` with the expression `sum({value}) + { step }`
- **THEN** `raised` has exactly `step: Float!`, and `raised(step: 1) { amount }` returns the value of `POST /query` for `raised(orders.amount, step=1)`

#### Scenario: A defaulted parameter GraphQL cannot name
- **WHEN** `orders` defines the aggregation `plus` with the expression `sum({value}) + {__x}` and the parameter `__x` defaulting to `1`
- **THEN** `plus` has no arguments, `orders { aggregate { plus { amount } } }` returns the value of `POST /query` for `plus(orders.amount)`, and every other function and dataset is in the schema

#### Scenario: A required parameter GraphQL cannot name
- **WHEN** `orders` defines the aggregation `plus` with the expression `sum({value}) + {__x}` and no default for `__x`
- **THEN** `aggregate` of `orders` has no `plus` and has its other functions, and `_meta` lists the aggregation `plus` as skipped with the reason `invalid name` and a `detail` that names `__x`

#### Scenario: An aggregation whose expression cannot be read
- **WHEN** a stored dataset `orders` has an aggregation whose expression the engine cannot read on the datasource's dialect
- **THEN** `aggregate` of `orders` has its other functions and not that one, `_meta` lists the aggregation as skipped with the reason `failed to build`, and every other dataset is in the schema

### Requirement: Each aggregation parameter has one kind
Each parameter SHALL have one GraphQL type, decided by its definition: a number or a field of the dataset. The parameter `p` of `percentile`, `percentile_disc` and `percentile_approx` SHALL be a `Float`. The parameter `weight` of `weighted_avg` and the parameter `other` of `corr`, `covar_samp` and `covar_pop` SHALL be the dataset's numeric-field enum. A parameter of a custom aggregation SHALL be the dataset's field enum when its default is the name of a field of the dataset, with or without the dataset's name as a qualifier. Every other parameter of a custom aggregation SHALL be a `Float`: one whose default is a number, one whose default is any other expression, and one with no default. No parameter SHALL take text, because `POST /query` reads a quoted parameter value as an expression and not as a text value. The numeric-field enum, named by the dataset's type stem with the suffix `_NumericField`, SHALL hold one value per exposed field of the dataset whose data type is numeric or that has no data type, named by the field. The field enum, with the suffix `_Field`, SHALL hold one value per exposed field. An enum SHALL be generated only for a dataset with a function that uses it. Both type names SHALL be names of every dataset for the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", whether or not the enum is generated, so adding an aggregation never changes which datasets those rules skip.

#### Scenario: A built-in field parameter
- **WHEN** a client introspects `weighted_avg` under `aggregate` of `orders` and the enum `shop_orders_NumericField`
- **THEN** the argument is `weight: shop_orders_NumericField!`, and the enum has `id`, `amount`, `customer_id` and `quantity`, and no `status` or `ordered_at`

#### Scenario: A custom parameter whose default is a field
- **WHEN** a client introspects `per_unit` under `aggregate` of `orders` and the enum `shop_orders_Field`
- **THEN** the argument is `by: shop_orders_Field`, and the enum has every exposed field of `orders`

#### Scenario: A custom parameter whose default is another expression
- **WHEN** `orders` defines the aggregation `scaled` with the expression `sum({value}) * {rate}` and the parameter `rate` defaulting to `1.0 / 3`
- **THEN** the argument is `rate: Float`

#### Scenario: Text is not an argument value
- **WHEN** a client selects `orders { aggregate { scaled(rate: "2") { amount } } }`
- **THEN** the request is refused at validation with `INVALID_QUERY`, and no query runs

#### Scenario: A text field is not a weight
- **WHEN** a client selects `orders { aggregate { weighted_avg(weight: status) { amount } } }`
- **THEN** the request is refused at validation with `INVALID_QUERY`, and no query runs

#### Scenario: No enum without a use
- **WHEN** a dataset has no function with a field parameter that any field allows
- **THEN** the schema has no `_NumericField` or `_Field` type for it

#### Scenario: A dataset named like an enum type
- **WHEN** datasource `shop` has the datasets `orders` and `orders_Field`
- **THEN** both are skipped and listed in `_meta` with the reason `coinciding type names`, whether or not `orders` has a function with a field parameter

### Requirement: A field with the name of a parameter
When a non-hidden field of a dataset has the name of a parameter of a function that allows the field, the parameter SHALL keep the name in that function's `where` and `orderBy` input objects, and the field SHALL be absent from those two input objects. The field SHALL stay under the function field in the output, where arguments and fields cannot meet, and in the inputs of every other function. `_meta` SHALL list the field once as skipped, with the kind `field`, the reason `collision` and a `detail` that names each such function and its parameter, and saving the dataset SHALL return no warning for it, because the field stays in the API. This is the one exception to the rule of "Names GraphQL cannot expose are skipped and announced" that a skipped member is absent from every type of its dataset. The rule SHALL be decided per dataset, with the rules that read one dataset's members.

#### Scenario: A field named weight
- **WHEN** `orders` has the numeric field `weight`, and a client introspects `weighted_avg` in the output and in the `where` and `orderBy` inputs
- **THEN** the output function has the field `weight`; each input has the key `weight` typed as the numeric-field enum and no filter or direction key `weight`; and `_meta` lists the field `weight` with the reason `collision` and a `detail` naming `weighted_avg` and its parameter `weight`

#### Scenario: The field stays selectable
- **WHEN** a client selects `orders { aggregate { weighted_avg(weight: quantity) { weight } } }`
- **THEN** the value equals that of `POST /query` for `weighted_avg(orders.weight, weight=orders.quantity)`

#### Scenario: Other functions keep the field
- **WHEN** a client introspects `sum` in the `where` input of the same dataset, and the `where` input of `orders` itself
- **THEN** each has the key `weight`

#### Scenario: One field under several functions
- **WHEN** `orders` has the numeric field `p`, and defines no percentile function
- **THEN** `_meta` lists the field `p` once, with a `detail` that names `percentile`, `percentile_approx` and `percentile_disc` and their parameter `p`

### Requirement: A root field takes the dataset's query variables
A dataset root field SHALL take the argument `variables` when the dataset's variables input has at least one field. The input SHALL be an input object named by the dataset's type stem with the suffix `_Variables`. It SHALL have one field, named by the variable and typed `Value`, for each query variable of the dataset, and for each query variable that the SQL, a filter, a field or a saved metric of a dataset the schema reaches from it through relationship fields uses. A variable whose name is not a valid GraphQL name, or starts with `__`, SHALL NOT be a field, whether the dataset declares it or only uses it; when it has a default, the default SHALL always apply, and it SHALL NOT keep its dataset or any other dataset out of the schema. A field SHALL be non-null when the root dataset's SQL or a filter uses that variable and the root dataset gives it no default, and then the `variables` argument SHALL be non-null. Every other field SHALL be nullable: a variable with a default, a variable that only the root dataset's fields or saved metrics use, because only a query that reads such a field or metric needs the value, and a variable of a reached dataset. Variables of one name in several of those datasets SHALL be one field. Saved metric fields SHALL take no arguments, in the output and in the `where` and `orderBy` inputs. The type name SHALL be a name of every dataset for the rules of "Names GraphQL cannot expose are skipped and announced" and "Type names do not depend on order", whether or not the input is generated.

Scenario data for the variable requirements: `orders` with the saved metrics `big_orders = count(*) FILTER (WHERE amount >= {floor})`, `band_orders = count(*) FILTER (WHERE amount BETWEEN {min_amount} AND {max_amount})` and `status_revenue = sum(amount) FILTER (WHERE status = '{wanted}')`, and the query-variable defaults `floor: 25` and `min_amount: 0`. Where a scenario says so, `customers` has the filter `region = '{region}'` with no default.

#### Scenario: Required and optional variables
- **WHEN** a client introspects the `orders` root field and the input `shop_orders_Variables`
- **THEN** the argument is `variables: shop_orders_Variables`, nullable, and the input has `floor: Value`, `min_amount: Value`, `max_amount: Value` and `wanted: Value`, each nullable because only saved metrics use them

#### Scenario: A variable of the root dataset's SQL with no default
- **WHEN** `orders` also has the filter `status <> '{excluded}'` with no default, and a client introspects the input `shop_orders_Variables`
- **THEN** the argument is `variables: shop_orders_Variables!`, the input has `excluded: Value!`, and `floor`, `min_amount`, `max_amount` and `wanted` stay nullable

#### Scenario: All variables have defaults
- **WHEN** the defaults also set `max_amount` and `wanted`
- **THEN** the argument is `variables: shop_orders_Variables`, nullable, and every field of the input is nullable

#### Scenario: No variables, no argument
- **WHEN** a client introspects the root field of a dataset that has no query variable and reaches no dataset whose SQL or filter uses one
- **THEN** it has no `variables` argument

#### Scenario: A reached dataset's variable is optional
- **WHEN** `customers` has the `region` filter, and a client introspects the `variables` argument of `orders` and of `customers`
- **THEN** the input of `orders` has `region: Value`, nullable, and the input of `customers` has `region: Value!`

#### Scenario: A reached dataset's metric variables are not fields
- **WHEN** `customers` has the `region` filter, and a client introspects the input `shop_customers_Variables`
- **THEN** it has the non-null field `region` and the nullable fields `floor`, `min_amount`, `max_amount` and `wanted`

#### Scenario: Metric fields take no arguments
- **WHEN** a client introspects the field `big_orders` of the `orders` object type
- **THEN** it has no arguments

#### Scenario: A defaulted variable GraphQL cannot name
- **WHEN** a dataset uses the query variable `__limit` with the default `10`, and no other variable
- **THEN** the dataset is exposed with no `variables` argument, and its queries run with `__limit = 10`

#### Scenario: A declared variable GraphQL cannot name
- **WHEN** `orders` also declares the query-variable default `bad-name: 1`, which no SQL, filter or saved metric uses
- **THEN** the schema is built, the input `shop_orders_Variables` has no field `bad-name`, and its other fields are those of "Required and optional variables"

#### Scenario: A variable that only a field uses is optional
- **WHEN** `orders` also has the field `scaled` with SQL `amount * {k}` and no default for `k`, a client introspects `shop_orders_Variables`, and then selects `orders(variables: {max_amount: 1000, wanted: "paid"}) { status }` and `orders(variables: {max_amount: 1000, wanted: "paid"}) { scaled }`
- **THEN** the input has `k: Value`, nullable; the first selection runs, and the second is `null` with a `BAD_QUERY` error at its path naming `k`, as `POST /query` refuses the same body

### Requirement: Arguments and variables carry descriptions
Each argument of a function field, and each parameter key of a function's `where` and `orderBy` input objects, SHALL carry a description. The description of a parameter with a default SHALL name the default. The description of a parameter of a built-in aggregation SHALL also say what the parameter is. The `variables` argument SHALL carry a description. Each field of a variables input SHALL carry a description that names the variable's default when it has one, and the datasets that use the variable when the root dataset is not the only one. When one of those datasets gives the variable no default, the description SHALL say what needs the value: a query that reads that dataset, when its SQL, a filter or a field uses the variable, or a query that reads one of the saved metrics it names, when only that dataset's saved metrics use it. A default SHALL be written as JSON by the encoder that writes result values, so a default that is a date, a time or a decimal is written as that encoder writes it and never fails the schema build.

#### Scenario: A default in the description
- **WHEN** a client introspects the argument `low` of `trimmed_mean`, and the argument `p` of `percentile`
- **THEN** the description of `low` names the default `0`, and the description of `p` says that it is the fraction between 0 and 1 and names the default `0.9`

#### Scenario: A variable names its default and its dataset
- **WHEN** `customers` has the `region` filter, and a client introspects the fields `floor` and `region` of `shop_orders_Variables`
- **THEN** the description of `floor` names the default `25`, and the description of `region` names the dataset `customers` and says that a query that reads `customers` needs the value

#### Scenario: A metric variable names its metrics
- **WHEN** `customers` has the `region` filter, and a client introspects the field `wanted` of `shop_orders_Variables` and of `shop_customers_Variables`
- **THEN** each description says that a query that reads the saved metric `status_revenue` of `orders` needs the value, and the second also names the dataset `orders`

#### Scenario: A default that is a date
- **WHEN** a stored dataset gives the query variable `since` the date `2026-01-01` as its default
- **THEN** the schema is built, and the description of the field `since` names the default `"2026-01-01"`

### Requirement: A member's type is planned with a stand-in for each query variable
The type of each saved metric and of each function field under `aggregate` SHALL be planned with a stand-in for each query variable that the SQL, a filter, a field (each dialect's expression included) or a saved metric of the typed dataset, or of a dataset connected to it by relationships either way, uses outside a `{? ?}` block and gives no default of its own. A variable that starts with `__slayer_` SHALL get none. The stand-in SHALL be the typed dataset's default for the variable when it has one, and `0` otherwise. A stand-in SHALL be used only to plan the type and SHALL NOT reach a query that a request runs. The stand-ins SHALL come from those datasets alone, so the types that "A rebuild repeats only what changed" keeps for a dataset stay valid for as long as that requirement says. A member whose returned type depends on a variable's value SHALL have the type planned with its stand-in, and a member whose query does not plan even with the stand-ins SHALL be `Value`, as "Field types follow the model's data types" says.

Scenario data: the data of "A root field takes the dataset's query variables", with the saved metric `revenue = sum(amount)` on `orders`.

#### Scenario: Saved metrics that read a variable with no default
- **WHEN** the schema is built
- **THEN** `revenue` is `Float`, `big_orders` is `Long`, `status_revenue` is `Float` and `band_orders` is `Long`, and the build logs no line that a member of `orders` has no returned type

#### Scenario: A variable of the dataset's filter
- **WHEN** `orders` also has the filter `status <> '{excluded}'` with no default, and the schema is built
- **THEN** each saved metric and each function field under `aggregate` of `orders` has the type it has without that filter, and the build logs no line that a member of `orders` has no returned type

#### Scenario: A variable that only a connected dataset uses
- **WHEN** `customers` has the filter `region = '{region}'` with no default, `orders` has the saved metric `regions = count_distinct(customers.region)`, and the schema is built
- **THEN** `regions` is `Long`, and each function field under `aggregate` of `customers` has the type it has without that filter

#### Scenario: The typed dataset's default is the stand-in
- **WHEN** `customers` has the `region` filter, `orders` has the saved metric `regions` and gives `region` the default `EU`, and the schema is built
- **THEN** the type of `regions` is planned with `region` set to `EU`

#### Scenario: A connected dataset's own default gets no stand-in
- **WHEN** `customers` has the `region` filter and gives `region` the default `EU`, no other dataset uses `region`, `orders` has the saved metric `regions`, and the schema is built
- **THEN** the type of `regions` is planned with no value for `region`, and `regions` is `Long`

#### Scenario: A variable only inside a block gets no stand-in
- **WHEN** `orders` also has the filter `{? status = '{chosen}' ?}` and no other use of `chosen`, and the schema is built
- **THEN** the types of the members of `orders` are planned with no value for `chosen`

#### Scenario: A reserved variable gets no stand-in
- **WHEN** `customers` has the filter `region = '{__slayer_region}'` with no default, and the schema is built
- **THEN** the types of the members of `orders` are planned with no value for `__slayer_region`

#### Scenario: Stand-ins never reach a request
- **WHEN** a client selects `orders { status_revenue }` with no `variables`
- **THEN** the root field is `null` with a `BAD_QUERY` error naming `wanted`, as `POST /query` refuses the same body

#### Scenario: Every Tier-1 database
- **WHEN** the datasource of "A variable of the dataset's filter" and of "A variable that only a connected dataset uses" is each Tier-1 database type in turn
- **THEN** the members have the types those scenarios give, and the build logs no line that a member of `orders` or `customers` has no returned type
