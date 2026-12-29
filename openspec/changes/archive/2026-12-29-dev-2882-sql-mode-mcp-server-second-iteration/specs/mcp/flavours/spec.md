## REMOVED Requirements

### Requirement: A flavour advertises one query language and accepts both
**Reason**: The SQL flavour's `query` tool becomes its own function, so a SQL-flavour server no longer accepts a
query object.
**Migration**: Send a query object to a `json`-flavour server, or write the statement. "Each flavour has its own
query tool" replaces this requirement.

### Requirement: Function names are listed on the field that takes expressions
**Reason**: The SQL flavour no longer lists function names on its `sql` field.
**Migration**: None for a caller: an unknown function still fails with the list of known ones. "Function names are
documented where the flavour's agent reads them" replaces this requirement.

## ADDED Requirements

### Requirement: Each flavour has its own query tool
The `query` tool's listed input schema SHALL hold exactly the flavour's listed arguments:

| Flavour | Listed arguments |
|---|---|
| `sql` | `sql`, `data_source`, `format` |
| `json` | `query`, `refine`, `variables`, `data_source`, `show_sql`, `dry_run`, `explain`, `format` |

In the `sql` flavour the tool SHALL take `sql`, which is required, and SHALL accept `variables`, `parameters`,
`data_source`, `show_sql`, `dry_run`, `explain`, `format` and `conformance`, each behaving as it does for a
statement in the `json` flavour. It SHALL NOT take `query`, `refine` or `result_binding`: a call carrying one SHALL
be refused as an undeclared argument (`mcp/tool-surface` › An undeclared tool argument is refused). A call without
`sql`, or with `sql` null, SHALL fail naming `sql`. No result, warning or error of the `sql` flavour's `query` tool
SHALL name the query object or one of its keys. In the `json` flavour the tool SHALL accept every argument of
`mcp/query-tool` "Single polymorphic query argument", `sql` included, listed or not. The `sql` flavour's listed
schema SHALL contain no definition of the query object or of any of its parts.

#### Scenario: The SQL flavour's schema
- **WHEN** a client lists the tools of a SQL-flavour server
- **THEN** the `query` tool's input schema has exactly the properties `sql`, `data_source` and `format`, requires
  `sql`, and holds none of the definitions the JSON flavour's schema lists for the query object

#### Scenario: The JSON flavour's schema
- **WHEN** a client lists the tools of a JSON-flavour server
- **THEN** the `query` tool's input schema has exactly the properties `query`, `refine`, `variables`,
  `data_source`, `show_sql`, `dry_run`, `explain` and `format`

#### Scenario: A query object on a SQL-flavour server
- **WHEN** `query` is called on a SQL-flavour server with a query object as `query`, then with a statement as `sql`
  beside `query`, beside `refine` and beside `result_binding`
- **THEN** each call is refused naming the undeclared argument, nothing runs, and no reply names `sql` as an
  alternative to a query object

#### Scenario: A statement on a JSON-flavour server
- **WHEN** `query` is called on a JSON-flavour server with a statement as `sql`
- **THEN** it returns the rows the same statement returns on a SQL-flavour server

#### Scenario: Unlisted arguments of the SQL flavour
- **WHEN** `query` is called on a SQL-flavour server with a statement and, in turn, `variables` for its `{name}`
  placeholder, `parameters` for its `$1`, `show_sql`, `dry_run`, `explain`, and `conformance="ossie"` with a
  statement Ossie Layer 2 refuses
- **THEN** each call answers as the same call does on a JSON-flavour server

#### Scenario: A call without a statement
- **WHEN** `query` is called on a SQL-flavour server with no argument, and with `sql` null
- **THEN** each fails naming `sql`, and neither reply names `query`

### Requirement: The SQL flavour lists a reduced set of arguments
On a `sql`-flavour server, the listed input schema of each tool of the `query` toolset other than `query` SHALL
hold exactly these properties:

| Tool | Listed arguments |
|---|---|
| `inspect` | `entity_type`, `reference`, `compact` |
| `search` | `question`, `entities`, `kinds` |
| `datasets_summary` | `datasource_name`, `compact` |
| `recommend_population` | `items` |
| `save_memory` | `learning`, `linked_entities` |
| `forget_memory` | `id` |

Every other argument these tools take in the `json` flavour SHALL still be accepted on a `sql`-flavour server and
SHALL behave the same. A `json`-flavour server SHALL list every argument of these tools. Every tool outside the
`query` toolset SHALL list the same input schema in both flavours, the query argument's description excepted.

#### Scenario: The listed arguments
- **WHEN** a client lists the tools of a SQL-flavour server
- **THEN** each of the six tools has exactly the properties of the table

#### Scenario: An unlisted argument is still accepted
- **WHEN** on a SQL-flavour server `inspect` is called with `num_rows`, `sections`, `format="json"`, `show_sql` and
  `descriptions_max_chars`, `search` with `max_results`, `datasource`, `compact` and a statement as `query`,
  `datasets_summary` with `format="json"` and `descriptions_max_chars`, `recommend_population` with `root_hint`,
  `data_source` and `format="json"`, and `save_memory` with `id` and `description`
- **THEN** each call answers as the same call does on a JSON-flavour server

#### Scenario: The JSON flavour lists every argument
- **WHEN** a client lists the tools of a JSON-flavour server
- **THEN** each of the six tools lists every argument it accepts

### Requirement: The SQL flavour's query-toolset texts name no query-object construct
On a `sql`-flavour server, the server instructions, the description of each tool of the `query` toolset, every
description in their listed input schemas and the body of `help:sql_queries` SHALL contain none of the query
object's own terms: `population` (the tool name `recommend_population` excepted), `time_dimensions`,
`partition_by`, `refine`, `extensions`, `query object`; and SHALL hold no JSON query example. The body of the
`sql` set's `help:datasets` SHALL contain no `query object` and no JSON query example. `recommend_population` SHALL
describe what it proposes as the statement's `FROM` dataset, and its markdown result on a `sql`-flavour server
SHALL name the proposed dataset as the `FROM` dataset; its JSON result SHALL keep the keys it has in the `json`
flavour.

#### Scenario: The texts of a SQL-flavour server
- **WHEN** the instructions, the seven tool descriptions, their schema descriptions and the body of
  `help:sql_queries` are collected from a SQL-flavour server with the `query` toolset
- **THEN** none contains one of the listed terms outside the tool name `recommend_population`, and none holds a JSON
  query example

#### Scenario: Refusals stay in the statement's language
- **WHEN** statements that are refused for a missing time axis, an ungrouped field, an unknown field, an unknown
  function, a rank without a direction and an aggregate over a list field are run on a SQL-flavour server
- **THEN** no reply contains one of the listed terms

#### Scenario: The recommendation names FROM
- **WHEN** `recommend_population` is called on a SQL-flavour server with `["orders.amount", "customers.name"]`, in
  markdown and with `format="json"`
- **THEN** the markdown result names `orders` as the `FROM` dataset and contains no `population`, and the JSON
  result has the keys the JSON flavour returns

### Requirement: Function names are documented where the flavour's agent reads them
In the `json` flavour, the description of a query object's `metrics` SHALL list the name of every built-in
aggregation, every transform and every scalar function, taken from the engine's function sets, and no other
description on the surface SHALL repeat the list. In the `sql` flavour no description on the surface SHALL list
function names; `help:sql_queries` SHALL name, with its signature, every built-in aggregation, transform and scalar
function that is not in SLayer's set of standard-SQL function names, SHALL name no function the engine does not
accept, and SHALL say that calling an unknown function fails with the list of known ones. Every engine function
SHALL be either in that standard set or named in the topic.

#### Scenario: The JSON flavour's list matches the engine
- **WHEN** the function names are read from the `metrics` description of a JSON-flavour server
- **THEN** they equal the union of the engine's built-in aggregations, transforms and scalar functions

#### Scenario: Every engine function is standard or documented
- **WHEN** the engine's built-in aggregations, transforms and scalar functions are compared with the standard set
  and with the functions `help:sql_queries` names in the SQL set
- **THEN** each is in exactly one of the two, and the topic names no function the engine reports unknown

#### Scenario: A documented call runs
- **WHEN** each example call in the topic's function section is run against a datasource seeded with the datasets it
  names
- **THEN** each succeeds without a warning

#### Scenario: An unknown function lists the known ones
- **WHEN** a statement calling `no_such_function(orders.amount)` runs on a SQL-flavour server
- **THEN** it fails naming the function and listing the known aggregations, scalar functions and transforms

#### Scenario: The SQL surface lists no functions
- **WHEN** the descriptions and schema descriptions of a SQL-flavour server's `query` tool are read
- **THEN** none holds the list of scalar function names
