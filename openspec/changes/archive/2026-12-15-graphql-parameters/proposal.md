# Proposal

## Why

`POST /query` lets a caller pass arguments to an aggregation (`percentile(orders.amount, p=0.5)`, `weighted_avg(orders.amount, weight=orders.quantity)`, a custom `trimmed_mean(orders.amount, low=15, high=100)`) and values to the query variables of a dataset (`"variables": {"floor": 100}`). The GraphQL API can do neither. It offers only the aggregations that run with no argument from the caller, always with the defaults of the dataset, and it leaves out every dataset whose query, or one of whose saved metrics, needs a variable. An application that needs a median, a weighted average or a metric with a threshold must leave GraphQL for REST, and loses the typed queries that are the reason to use GraphQL.

The GraphQL API also offers a function that cannot run. A custom aggregation whose expression has a placeholder with no default (`share_above` with `{threshold}`) is offered with no argument, and every request that selects it fails with `BAD_QUERY`.

The query engine already runs every one of these forms, so the change is a schema shape and a translation. Each dataset root field stays one query with the meaning of `POST /query`.

## What Changes

A request then looks like this:

```graphql
query Dashboard($hi: Float, $floor: Value) {
  shop {
    orders(variables: {floor: $floor}) {
      big_orders
      aggregate {
        mid: trimmed_mean(low: 15, high: $hi) { amount }
        share_above(threshold: 40) { amount }
        median: percentile(p: 0.5) { amount }
      }
    }
  }
}
```

Aggregation parameters:

- A function field under `aggregate` takes the parameters of its aggregation as GraphQL arguments. One argument set covers every field selected under the function field. A parameter that the dataset gives a default is an optional argument, and a request that leaves it out uses that default. A parameter with no default is a non-null argument, so a request that leaves it out fails GraphQL validation and runs no query.
- Every aggregation of a dataset is offered. `percentile`, `percentile_disc`, `percentile_approx`, `weighted_avg`, `corr`, `covar_samp` and `covar_pop` no longer need a dataset definition that sets their parameter, and a custom aggregation with a parameter that has no default becomes usable.
- Each parameter has one kind, a number or a field of the dataset, decided by its definition. `p` of the percentile functions is a `Float`. `weight` of `weighted_avg` and `other` of `corr`, `covar_samp` and `covar_pop` are an enum of the dataset's numeric fields, so a text field as a weight fails validation. A custom parameter whose default is a field of the dataset is an enum of the dataset's fields, and every other custom parameter is a `Float`. No parameter takes text, because `POST /query` reads a quoted parameter value as an expression.
- In `where` and `orderBy`, the parameters of a function are keys of the function's input object, next to its field keys: `where: {aggregate: {share_above: {threshold: 40, amount: {gt: 0.3}}}}`. An input that names no parameter uses the defaults. A parameter key is not a leaf of `orderBy` and not a condition of the `where` maximum.
- When a field has the name of a parameter of a function, the parameter keeps the name. The field is left out of that function's `where` and `orderBy` inputs and listed in `_meta`, and it stays selectable under the function. A save does not warn about it.
- The parameters of an aggregation are the names the engine accepts for it on the datasource's dialect. A parameter with a name GraphQL cannot use is no argument when it has a default, and leaves its function out when it has none.
- Two selections of one function field with different arguments return two values. A value is found by the function and its arguments, where it is found by the function's name alone today.

Query variables:

- Each dataset root field takes a sixth argument, `variables`, an input object with one `Value` field for each query variable of the dataset. A variable with a default is optional. A variable with no default is non-null, and then the argument is required. A variable has one value for the root field, as it has one value for a query of `POST /query`, and two root fields of one request can carry two values. Saved metrics stay plain fields with no arguments.
- A dataset whose query or saved metric needs a variable is no longer skipped. It stays skipped only when a variable with no default has a name that GraphQL cannot use for an input field (one that is not a valid GraphQL name, or starts with `__`), or when a variable starts with the reserved `__slayer_`.
- The input also has an optional field for each variable that the SQL or a filter of a related dataset uses, so a root field can pass the value that the related dataset needs. Its description names the dataset.
- GraphQL adds no check on the variables of a related dataset. A root field gets the answer of `POST /query` for the same body, also when a value is missing.
- A saved metric that uses a query variable, read through a relationship, gets the answer of `POST /query` too. The engine passes no value into such a metric, so the root field fails as the REST query does.
- A list value of `variables` counts against the maximum list size (`SLAYER_GRAPHQL_MAX_LIST_VALUES`).

Translation and saves:

- The translator binds every number argument as a `__slayer_` query variable in a number slot, as it binds filter operands, and writes a field argument as a reference qualified by the path of the aggregate. No client value is written into query text. A call with its bound arguments is the same qualified text as a metric, in the filter and as an `order` key.
- In a process that serves GraphQL, saving a dataset no longer warns about a saved metric that needs a variable. It warns about an aggregation that is left out for a required parameter GraphQL cannot name.

Left to `POST /query` and SLayer SQL: a parameter given as a number in one call and as a field in another, an expression as a parameter value, a field of a related dataset as a parameter value, arguments by position, the ranking argument of `first` and `last`, and the `window` argument.

## Capabilities

### Modified Capabilities
- `graphql/schema`: aggregation functions take arguments, each parameter has one kind, the `variables` argument and its input type, which datasets and functions the schema offers, and which names a save warns about.
- `graphql/requests`: the arguments of a root field, and how arguments, parameter keys and query variables translate into the one query of a root field.

## Impact

- `slayer/core/aggregation_eligibility.py`: one description of the parameters of an aggregation (name, kind, required, default), shared by the schema and the translator. The rule "runs with no argument from the caller" (`_runs_without_arguments`) goes away.
- `slayer/engine/` and `slayer/sql/sql_template.py`: one read-only function that lists the parameter names of an aggregation for a dialect, in order, from the reader the binder uses. The save-warning providers of the engine get the datasource types.
- `slayer/graphql/names.py`: a dataset with a required variable stays in the schema, the three new type suffixes are reserved, a field hidden by a parameter is reported in `_meta`, parameter and variable names pass the naming rule, and the naming rules take the datasource types.
- `slayer/graphql/`: `catalog.py` (parameters and variables of each dataset), `types.py` (arguments, parameter keys, the two field enums, the variables input, the resolver of a function field), `members.py` (result types planned with stand-ins, descriptions), `translate.py` (calls with arguments, results kept by call, `order_leaves`), `rules.py` (the list maximum for `variables`, the `where` count), `resolver.py` (the `variables` argument passed to the translator).
- No change to how the engine runs a query, to `POST /query`, to stored models, to the tools of the MCP server, or to the steps of a request in `slayer/graphql/route.py`.
- Tests: `tests/gql/`, `tests/test_aggregation_eligibility.py`, `tests/test_graphql_name_warnings.py`, and the schema snapshot `tests/gql/golden/shop_schema.graphql`.
- Docs: `docs/reference/graphql.md`.
