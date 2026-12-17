## ADDED Requirements

### Requirement: A result key spells each name as a reference does
In a result key, the anchor, each route segment and the leaf SHALL each be spelled as a reference segment: the declared name as written when it is a regular identifier, else double-quoted with a double quote inside it written twice. The dots of a key SHALL separate segments only. The key of an unaliased reference SHALL therefore be that reference in the model's spelling, whatever case or quoting the query used. The key of an entry with an alias SHALL be the alias name without quotes. Two entries SHALL collide (`NameCollisionError`) only when their keys are equal as strings or equal after Ossie's identifier normalization; names that differ only in characters a regular identifier cannot hold SHALL NOT collide. Keys whose names are all regular identifiers SHALL equal their keys before this change. This requirement SHALL NOT change the column names of a SLayer SQL statement (`lang/result-names`) or the `name` and `sql_name` of the strict `ossie-l3` binding (`queries/ossie-l3-binding`).

#### Scenario: A non-regular field keys quoted
- **WHEN** a query selects the dimension `customers."Full Name"` and, in another query, `CUSTOMERS."Full Name"`
- **THEN** both responses key the column `customers."Full Name"`

#### Scenario: Names differing in a space and an underscore are two columns
- **WHEN** dataset `My Orders` declares the fields `Order Total` and `Order_Total` and a query selects both as dimensions
- **THEN** the keys are `"My Orders"."Order Total"` and `"My Orders".Order_Total`, and no error is raised

#### Scenario: A dotted name keys unambiguously
- **WHEN** a query selects the field `amount.usd` of `orders` and the field `usd` reached through the relationship `amount`
- **THEN** the keys are `orders."amount.usd"` and `orders.amount.usd`

#### Scenario: A leading digit and a quote in a name
- **WHEN** a query selects the fields `1st` and `say "hi"` of `orders`
- **THEN** the keys are `orders."1st"` and `orders."say ""hi"""`

#### Scenario: Regular keys are unchanged
- **WHEN** a query measures `sum(orders.amount)` and `orders.total_revenue`, grouped by `customers.region`
- **THEN** the keys are `customers.region`, `orders.amount_sum` and `orders.total_revenue`

#### Scenario: Keys equal after normalization collide
- **WHEN** a query aliases one metric `total` and another `"TOTAL"`
- **THEN** it fails with `NameCollisionError` naming both

#### Scenario: SLayer SQL and strict names are unchanged
- **WHEN** `SELECT "Full Name" FROM shop.customers` runs, and the strict `ossie-l3` query `{"dimensions": ["customers.\"Full Name\""]}` runs
- **THEN** the SQL column is named `Full Name`, and the strict column has `name` `customers."Full Name"` and `sql_name` `Full Name`

### Requirement: A query alias is any name
The `alias` of a metric, a dimension or a time dimension in a JSON query SHALL be read as identifier text when it is a regular identifier or one double-quoted identifier (a double quote inside it written twice), and otherwise as the exact name, whatever characters it holds. An alias read from quoted text or as an exact name SHALL match as a quoted identifier matches; a regular one SHALL match regardless of case. A filter, an order item or another metric SHALL reference a non-regular alias double-quoted. An empty alias SHALL be refused with a typed error. Under the strict `ossie-l3` binding an alias that is not identifier text SHALL keep being refused.

#### Scenario: A bare non-regular alias is the name
- **WHEN** a query measures `{"metric": "sum(orders.amount)", "alias": "Grand Total"}`, filters `"Grand Total" > 100` and orders by `"Grand Total"`
- **THEN** the key is `Grand Total`, and the filter and the order read that entry

#### Scenario: Quoted alias text names the same alias
- **WHEN** a query measures `{"metric": "sum(orders.amount)", "alias": "\"Grand Total\""}`
- **THEN** the key is `Grand Total`

#### Scenario: An alias with a quote inside
- **WHEN** a query measures `{"metric": "count(orders.*)", "alias": "say \"hi\""}` and orders by `"say ""hi"""`
- **THEN** the key is `say "hi"`, and the order reads that entry

#### Scenario: Dimension and time-dimension aliases
- **WHEN** a query selects `{"field": "customers.region", "alias": "Sales Area"}` and the time dimension `orders.created_at` by `month` aliased `1st of month`
- **THEN** the keys are `Sales Area` and `1st of month`

#### Scenario: Strict binding refuses a non-identifier alias
- **WHEN** the strict `ossie-l3` query `{"metrics": [{"metric": "orders.total_revenue", "alias": "Grand Total"}]}` runs
- **THEN** it fails with `E_INVALID_QUERY`

### Requirement: Stage columns keep names as written
A stage's column name SHALL be derived from its result key (› A later stage reads a stage by its name and keeps its column names) with each name unquoted and kept as written: the anchor removed, each remaining segment joined to the next by `__`. A dot inside a name SHALL stay a dot. A later stage, a SLayer SQL statement, the SQL catalog and a saved query-backed dataset SHALL read the column by that name, double-quoted when it is not a regular identifier. Two entries whose column names are equal SHALL fail with `NameCollisionError` as before.

#### Scenario: A later stage reads a non-regular column
- **WHEN** stage `s1` over `My Orders` selects `"My Orders"."Order Total"`, `"My Orders"."order customer"."Full Name"` and `"My Orders"."x.y"`, and the final stage selects `s1."Order Total"`, `s1."order customer__Full Name"` and `s1."x.y"`
- **THEN** each reference reads the matching stage column

#### Scenario: A query-backed dataset keeps the names
- **WHEN** a query-backed dataset is saved from a query selecting `customers."Full Name"` and `{"metric": "count(customers.*)", "alias": "How Many"}`
- **THEN** it saves with the fields `Full Name` and `How Many`

#### Scenario: A flattened path meeting a name is refused
- **WHEN** stage `s1` over `orders` selects `orders.customers.region` and a field of `orders` named `customers__region`, and a later stage reads `s1`
- **THEN** it fails with `NameCollisionError` naming both entries

### Requirement: Keys emitted before quoted names resolve as deprecated spellings
A reference written in a result key or stage column name that SLayer emitted for a non-regular name before this change (each character a regular identifier cannot hold replaced by `_`, a leading digit guarded with `e_`) SHALL keep resolving until SLayer 3.0, exactly as `queries/measure-naming` › Old derived names resolve as deprecated spellings specifies: stored content is read with the reference rewritten to the current name without warnings; in fresh input a reference resolves by its current meaning first, and only one that resolves to nothing and equals an entry's old name resolves to that entry, with one `FutureWarning` and one structured response warning naming the current name and SLayer 3.0. SLayer SHALL never emit an old name.

#### Scenario: A later stage reads an old column name
- **WHEN** fresh input has stage `s1` selecting `customers."Full Name"` and a later stage reads `s1.Full_Name`
- **THEN** the reference reads the column `Full Name`, and the response warns naming `"Full Name"` and SLayer 3.0

#### Scenario: A current name wins over an old one
- **WHEN** stage `s1` selects the fields `Full Name` and `Full_Name` of `customers`, and a later stage reads `s1.Full_Name`
- **THEN** it reads the field `Full_Name`, with no warning

#### Scenario: A stored query is migrated silently
- **WHEN** a saved query stored before this change orders by `e_1st`, the old key of the field `1st`
- **THEN** it loads and runs without warnings, ordering by that field
