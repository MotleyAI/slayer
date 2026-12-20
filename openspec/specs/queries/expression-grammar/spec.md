# queries/expression-grammar Specification

## Purpose
Defines the Mode-B expression grammar: one SQL-compatible syntax shared by every query and model formula position — its operators and predicates, identifiers and quoting, string literals, precedence, the legacy spellings it keeps, and the forms it rejects with a hint.

## Requirements

### Requirement: One grammar in every Mode-B position

Query measures, dimensions (string and object form), filters, order targets, `DatasetMetric.expression` and `DatasetExtension.metrics` SHALL all be parsed by the same grammar: any construct accepted in one of these positions SHALL be accepted syntactically in all of them, and whether it is legal there SHALL be decided only by typing (field / measure / position rules), never by the position's parser.

#### Scenario: SQL predicate spellings in a measure

- **WHEN** a query on `orders` has measure `sum(iif(status = 'paid' AND amount IS NOT NULL, amount, 0))`
- **THEN** it parses, binds and returns the paid total — the same value as `sum(iif(status = 'paid' and amount is not null, amount, 0))`

#### Scenario: Same text in filter, measure and order

- **WHEN** `amount BETWEEN 10 AND 20` is used as a filter, inside `sum(iif(amount BETWEEN 10 AND 20, 1, 0))` as a measure, and `iif(amount BETWEEN 10 AND 20, 0, 1)` as an order target on a raw-rows query
- **THEN** each parses and evaluates the same predicate

### Requirement: SQL operators and predicates

The grammar SHALL accept, with keywords matched case-insensitively:

- comparison `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`;
- `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE`, `IS [NOT] FALSE`;
- `[NOT] IN (<literal>, …)`, a value list;
- `[NOT] IN <list expression>`, list membership per › An unparenthesised IN right-hand side tests list membership;
- `[NOT] BETWEEN a AND b`, meaning `x >= a AND x <= b` (negated: `NOT (x >= a AND x <= b)`);
- `AND`, `OR`, `NOT`;
- `||` string concatenation;
- arithmetic `+`, `-`, `*`, `/`, `%` (the result's sign is the dividend's on every dialect), `**` (power) and unary `-`.

`IS [NOT] DISTINCT FROM` SHALL be a null-safe comparison on every dialect. The deprecated spellings `==` and `IN […]` are accepted per › Legacy spellings keep their meaning.

#### Scenario: BETWEEN and NOT BETWEEN

- **WHEN** a query on `orders` filters `amount BETWEEN 10 AND 20`, and another filters `amount NOT BETWEEN 10 AND 20`
- **THEN** the first keeps exactly the rows with `10 <= amount <= 20` and the second exactly the rows with a non-NULL amount outside that range

#### Scenario: Null-safe comparison

- **WHEN** a query filters `region IS NOT DISTINCT FROM NULL`
- **THEN** it keeps exactly the rows whose region is NULL, on every Tier-1 dialect

#### Scenario: Boolean tests

- **WHEN** a query filters `(amount > 100) IS TRUE` and another `(amount > 100) IS NOT TRUE`
- **THEN** the second keeps the rows the first drops, including rows whose amount is NULL

#### Scenario: Concatenation operator

- **WHEN** a dimension is `{"field": "status || '-' || region", "alias": "tag"}`
- **THEN** each row's `tag` is the two values joined by `-`, and NULL when either is NULL

#### Scenario: Modulo sign

- **WHEN** a measure is `min(-7 % 3)`
- **THEN** it returns `-1` on every Tier-1 dialect

### Requirement: LIKE and ILIKE are operators over any operand

`x [NOT] LIKE p` and `x [NOT] ILIKE p` SHALL accept any expression on either side. `ILIKE` SHALL match case-insensitively on every dialect.

#### Scenario: LIKE over a nested call

- **WHEN** a query filters `lower(trim(status)) LIKE 'pa%'`
- **THEN** it parses and keeps the rows whose trimmed, lower-cased status starts with `pa`

#### Scenario: ILIKE

- **WHEN** a query filters `status ILIKE 'PA%'` on data holding `paid` and `Pending`
- **THEN** it keeps `paid` and drops `Pending`, on every Tier-1 dialect

#### Scenario: LIKE inside a string literal is text

- **WHEN** a filter is `note = 'we like cats'`
- **THEN** the literal is compared byte-for-byte and no LIKE is formed

### Requirement: SQL-standard call forms

The grammar SHALL accept `POSITION(a IN b)` (meaning `instr(b, a)`) and `SUBSTRING(x FROM a [FOR b])` (meaning `substr(x, a[, b])`).

#### Scenario: SQL substring and position

- **WHEN** a dimension is `SUBSTRING(status FROM 1 FOR 3)` and another `POSITION('a' IN status)`
- **THEN** they equal `substr(status, 1, 3)` and `instr(status, 'a')`, with the same result keys and SQL

### Requirement: Precedence and associativity

Operators SHALL bind, loosest first: `OR`; `AND`; `NOT`; comparison, `IS`, `IN`, `BETWEEN`, `LIKE`, `ILIKE`; `||`; `+` `-`; `*` `/` `%`; unary `-`; `**`; `::`; postfix (call, `FILTER`, `.`). `**` SHALL be right-associative and its right operand MAY carry a unary minus. Parentheses override everything.

#### Scenario: NOT and comparison

- **WHEN** a filter is `NOT amount > 100 AND status = 'paid'`
- **THEN** it means `(NOT (amount > 100)) AND (status = 'paid')`

#### Scenario: Power

- **WHEN** measures are `min(2 ** 3 ** 2)`, `min(-2 ** 2)`, `min((-2) ** 2)` and `min(2 ** -2)`
- **THEN** they return 512, -4, 4 and 0.25

#### Scenario: Concatenation binds tighter than comparison

- **WHEN** a filter is `status || 'x' = 'paidx'`
- **THEN** it means `(status || 'x') = 'paidx'`

### Requirement: Identifiers and quoted identifiers

A bare identifier or dotted path SHALL name a column, measure, alias or join path as before. A double-quoted name (`"order total"`, `customers."Region"`) SHALL be an identifier in every identifier position, with `""` standing for one `"` inside it. A name beginning `__slayer_` SHALL be an identifier like any other, quoted or not. A double-quoted name that resolves to nothing SHALL fail with the unresolved-reference error plus a hint that strings use single quotes.

#### Scenario: Quoted column name

- **WHEN** model `orders` has a column named `order total` and a query has measure `sum("order total")`
- **THEN** it sums that column

#### Scenario: Quoted segment in a dotted path

- **WHEN** a query on `orders` has dimension `customers."Region"` and `customers` has a column named `Region`
- **THEN** it groups by that column

#### Scenario: Double-quoted string hint

- **WHEN** a query on `orders` filters `status = "paid"` and no column or alias is named `paid`
- **THEN** it fails with the unresolved-reference error naming `paid` and stating that strings use single quotes

#### Scenario: An identifier starting with the internal prefix

- **WHEN** model `orders` has a column named `__slayer_x` and a query has the measures `sum(__slayer_x)` and `sum("__slayer_x")`
- **THEN** both parse and sum that column

### Requirement: String literals follow SQL rules

A string literal SHALL be single-quoted, with `''` standing for one `'`; a backslash SHALL be an ordinary character.

#### Scenario: Doubled quote

- **WHEN** a query filters `customer_name = 'O''Brien'`
- **THEN** it compares against `O'Brien`

#### Scenario: Backslash is literal

- **WHEN** a query filters `path = 'C:\temp'`
- **THEN** it compares against the six characters `C:\temp`

### Requirement: Legacy spellings keep their meaning

`==`, `is None`, `is not None`, bare `None`, a `[…]` list after `IN` and the method-call aggregation form `<path>.<agg>(<source>, …)` (`aggregations/functional-form`) SHALL be deprecated spellings of `=`, `IS NULL`, `IS NOT NULL`, `NULL`, `(…)` and the functional call. Each SHALL keep its canonical twin's meaning, result key and SQL. Each SHALL be undocumented, and marked for removal in SLayer 3.0 (`compatibility/removal-tripwire`). In fresh input (a query, or a model or saved query being saved) each deprecated spelling SHALL emit one `FutureWarning` and one structured response warning per spelling per query or save, naming its canonical twin and SLayer 3.0. A saved model or query SHALL be stored with each deprecated span replaced by its canonical twin and the rest of its text byte-identical. SLayer SHALL never emit a deprecated spelling itself — CASE lowering, canonical expression text, error remedies and generated formulas use the canonical twins — so it never warns on its own text. `True` / `False` SHALL remain the case-insensitive SQL booleans and `!=` a standard comparison. The colon aggregation spelling is governed by `aggregations/functional-form`.

#### Scenario: Python spellings

- **WHEN** a filter is `status == 'paid' and region is not None` and another is `status = 'paid' AND region IS NOT NULL`
- **THEN** both render identical SQL, and the first query's response carries one structured warning each naming `=` and `IS NOT NULL`, with one `FutureWarning` each

#### Scenario: Pre-existing expressions are unchanged

- **WHEN** the SQL golden baselines committed before this change are regenerated
- **THEN** they are byte-identical, except where a baseline query spells a bucket `<unit>(x)` (`queries/date-functions`)

#### Scenario: Bare None, list after IN and method call

- **WHEN** a measure is `sum(iif(region IN ['EU', 'US'], amount, None))` and another is `order_items.sum(price)`, in a query rooted at `orders`
- **THEN** they equal `sum(iif(region IN ('EU', 'US'), amount, NULL))` and `sum(order_items.price)` in SQL, result key and value, with one warning per deprecated spelling naming its twin

#### Scenario: A save stores the canonical twin

- **WHEN** a model is saved with the measure formula `sum(iif(status == 'paid', amount, 0))`
- **THEN** the stored formula is `sum(iif(status = 'paid', amount, 0))`, and the save returns the deprecation warning naming `=`

#### Scenario: SLayer never self-warns

- **WHEN** a query uses `CASE status WHEN 'a' THEN 1 END` and a facade query and an importer each produce Mode-B text
- **THEN** no deprecation warning is emitted

### Requirement: Keyword arguments versus comparison

Inside an aggregation call (built-in or model-defined) or a transform call, an unparenthesised argument `name = value` whose left side is an unquoted bare name SHALL be a keyword argument exactly when `name` case-insensitively names a declared parameter of that callee: `window` and `partition_by` for every aggregation, `weight` for `weighted_avg`, `other` for `corr` / `covar_samp` / `covar_pop`, `p` for `percentile`, `percentile_disc` and `percentile_approx`, a model aggregation's declared parameters and formula placeholders, and a transform's parameters (`periods`, `granularity`, `n`, `direction`, `partition_by`). Otherwise it SHALL be a comparison, in any argument position. A parenthesised `(name = value)` or one with a quoted left side SHALL always be a comparison, so `sum((weight = 1))` compares a column `weight`. Duplicate keyword arguments and a positional argument after a keyword argument SHALL be judged after this classification. Inside a scalar function call and everywhere else, `=` SHALL be a comparison.

#### Scenario: Keyword argument

- **WHEN** a measure is `percentile(amount, p=0.9)`, `percentile_disc(amount, p=0.9)` or `percentile_approx(amount, P=0.9)`
- **THEN** `p` is a keyword argument in each

#### Scenario: Comparison inside a scalar call

- **WHEN** a measure is `sum(iif(status = 'paid', amount, 0))`
- **THEN** `status = 'paid'` is the condition of `iif`

#### Scenario: Boolean aggregate

- **WHEN** measures are `sum(status = 'paid')` and `avg(status = 'paid')`, and a model aggregation `share(x)` with no parameter `status` is called as `share(status = 'paid')`
- **THEN** each aggregates the comparison as 0/1 (the paid count, the paid share, and `share` over the comparison)

#### Scenario: A parameter name wins

- **WHEN** a model has a column `weight` and measures are `weighted_avg(amount, weight = qty)`, `sum((weight = 1))` and `sum("weight" = 1)`
- **THEN** `weight` is a keyword argument in the first, and the other two sum the comparison of the column `weight` with 1

#### Scenario: Model aggregation parameters in any case

- **WHEN** a model aggregation `trimmed(x)` declares the parameter `cutoff` and a measure is `trimmed(amount, CUTOFF = 0.1)`
- **THEN** `CUTOFF` binds as the keyword argument `cutoff`

#### Scenario: Classification before argument-order checks

- **WHEN** a measure is `weighted_avg(status = 'paid', weight = qty)`
- **THEN** the first argument is the comparison (the positional source) and `weight` is the keyword argument, so it binds without a positional-after-keyword error

### Requirement: Forms rejected with a hint

The following SHALL fail at parse time with an error naming the form and the remedy: `a | b` (use `||`); `a // b` (use `div(a, b)` or `floor(a / b)`); `TRIM(BOTH | LEADING | TRAILING …)`; a scalar `min(a, b)` / `max(a, b)` with two positional values (use `greatest` / `least`); `SIMILAR TO`; `REGEXP` / `RLIKE` operators. A syntax error SHALL report the character position where parsing failed. A `TIME '…'` literal SHALL parse (`queries/time-of-day`).

#### Scenario: Bitwise-or spelling

- **WHEN** a measure is `min(status | region)`
- **THEN** it fails naming `|` and suggesting `||`

#### Scenario: Floor-division spelling

- **WHEN** a measure is `sum(amount) // 2`
- **THEN** it fails suggesting `div(a, b)` or `floor(a / b)`

#### Scenario: Two-argument scalar max

- **WHEN** a dimension is `max(amount, 10)`
- **THEN** it fails suggesting `greatest(amount, 10)`

#### Scenario: Syntax error position

- **WHEN** a filter is `amount > > 5`
- **THEN** the error names the position of the second `>`

#### Scenario: OVER is not a rejected form

- **WHEN** a dimension is `ROW_NUMBER() OVER (ORDER BY orders.amount)`
- **THEN** it parses as a window function (`queries/window-functions`), with no hint to use a transform

#### Scenario: TIME literal parses

- **WHEN** a filter is `opened_at > TIME '10:00'`
- **THEN** it parses

### Requirement: SQL comments

Mode-B text SHALL accept SQL comments in every position: `--` starts a comment that runs to the end of the line, and `/* … */` is a comment that may span lines and nests (`/* a /* b */ c */` is one comment). Comment markers inside a string literal or a quoted identifier SHALL be ordinary characters. A comment SHALL mean nothing: a `{variable}` placeholder inside it is neither bound nor required, and text that is only comments is an empty expression. An unterminated `/*` SHALL be a syntax error reporting the position where the comment starts. A syntax error elsewhere SHALL report its position in the text as written, comments included.

#### Scenario: Double dash starts a comment

- **WHEN** a measure is `sum(amount) --discount` and another is `sum(amount)`
- **THEN** both render identical SQL

#### Scenario: Comments inside a multi-line formula

- **WHEN** a stored measure formula is `sum(amount) /* gross */ - sum(refund) -- net of refunds` followed by a newline and `+ 0`
- **THEN** it means `sum(amount) - sum(refund) + 0`

#### Scenario: Nested block comment

- **WHEN** a filter is `status = 'paid' /* old: /* status = 'open' */ */ AND amount > 0`
- **THEN** it means `status = 'paid' AND amount > 0`

#### Scenario: Comment markers inside a literal

- **WHEN** a filter is `note = 'a -- b /* c */'` and a measure is `sum("x--y")` over a column named `x--y`
- **THEN** the filter compares against the text `a -- b /* c */` and the measure sums that column

#### Scenario: Placeholder inside a comment

- **WHEN** a filter is `status = 'paid' -- region = {region}` and no variable `region` is supplied
- **THEN** it runs without a missing-variable error

#### Scenario: Unterminated block comment

- **WHEN** a filter is `status = 'paid' /* open`
- **THEN** it fails with a syntax error reporting the position of `/*`

### Requirement: Canonical expression text keeps its grouping

The expression text SLayer derives from a parsed Mode-B expression — shown in messages and used to tell expressions apart — SHALL parse back to the same expression: it SHALL parenthesise an operand wherever precedence or associativity requires it, so expressions differing only in grouping never derive the same text, and a negated negation SHALL never read as a comment.

#### Scenario: Grouping is kept

- **WHEN** the canonical texts of `(a + b) * c`, `a + b * c`, `a - (b - c)` and `a - b - c` are derived
- **THEN** they are four different texts, each parsing back to its own expression

#### Scenario: Double negation

- **WHEN** the canonical text of `-(-b)` is derived
- **THEN** it parses back to `-(-b)` and contains no `--`

### Requirement: Quoted text is never a reference
Reference-shaped text inside a string literal, or inside one double-quoted identifier, SHALL never be
read as a dotted reference by any part of query processing, on every Mode-B surface (measures, filters,
dimensions, time dimensions, order, `main_time_dimension`): a string literal's value SHALL reach the
database exactly as written, a quoted identifier SHALL name exactly the one identifier written, and
such text SHALL never change which models a query reads, whether it is a spine query, or which
query-backed models it splices. Reference-shaped text written outside quotes keeps its meaning.

#### Scenario: A literal naming the root keeps its text
- **WHEN** a query rooted at `orders` filters on `note = 'see orders.x'`
- **THEN** it returns exactly the rows whose `note` is `see orders.x`

#### Scenario: A quoted identifier naming the root keeps its text
- **WHEN** a query rooted at `orders` filters on `"orders.x" = 1`
- **THEN** it resolves the single identifier `orders.x`, failing as an unknown reference when no column
  of that name exists, never reading a column `x`

#### Scenario: A literal naming the spine is not a spine query
- **WHEN** a query rooted at `orders` with a month time dimension filters on `note = 'time_spine.x'`
- **THEN** it is not a spine query: its population is `orders`, it needs no spine lower bound, and it
  returns only the months that have matching orders

#### Scenario: A literal naming a query-backed model does not splice it
- **WHEN** a query grouping by `time_spine.timestamp` by month counts `orders.id` and filters on
  `orders.note <> 'qb.x'`, where `qb` is a query-backed model the query does not otherwise read
- **THEN** `qb` is not spliced into the statement

#### Scenario: Unchanged parsing of time dimensions and order with quoted text
- **WHEN** a time dimension is `date_trunc('month', iif(note = 'a)b', created_at, created_at))`, or an order entry is
  `status || 'a:b'` or `iif(note = 'x:y', 1, 0)`
- **THEN** the time dimension buckets that whole expression by month, and each order entry sorts by its
  whole expression, the quoted text intact

### Requirement: An IN list may hold list operands

The right-hand side of `IN` / `NOT IN` SHALL accept a parenthesised list whose items are all array literals or placeholders, besides one whose items are all scalar literals or placeholders; a list mixing array literals with scalar literals SHALL fail to parse with an error naming the right-hand side. When the left side is a list, each item SHALL be one list operand: a list variable `{wanted}` is one list, so `L IN ({wanted})` equals `L = {wanted}`, and an empty list there binds as `[]`. When the left side is a scalar, a list variable SHALL keep filling the whole right-hand side.

#### Scenario: Several array literals
- **WHEN** a filter is `skills IN (['go'], ['sql', 'go'])`
- **THEN** it parses and binds as `skills = ['go'] OR skills = ['sql', 'go']`

#### Scenario: Mixed items
- **WHEN** a filter is `skills IN (['go'], 'sql')`
- **THEN** it fails to parse with an error naming the right-hand side of `IN`

#### Scenario: A list variable on a list's right-hand side
- **WHEN** a filter is `skills IN ({wanted})` with `variables={"wanted": ["sql", "go"]}`, and another is `region IN ({regions})` with `variables={"regions": ["EU", "US"]}`
- **THEN** the first keeps the rows whose `skills` element set is `['go', 'sql']`, and the second keeps the rows whose `region` is `EU` or `US`

### Requirement: Canonical expression text keeps identifier quoting

The expression text SLayer derives from a Mode-B expression, parsed or built, SHALL spell a reference segment double-quoted when it was written double-quoted, or when its bare spelling would not read back as that unquoted name in its position (it is not an identifier, or it is a reserved word such as `NULL`, `TRUE`, `FALSE` or `NOT` where the grammar reads it as a keyword); every other segment SHALL be bare. The text SHALL parse back with the same segments, a segment written quoted still quoted and one written bare still bare, so a quoted segment keeps its exact-match meaning and a quoted word stays a column rather than a unit, date part, keyword argument or literal. Telling expressions apart before binding SHALL ignore quoting, as today: expressions that differ only in which segments are quoted SHALL be one expression wherever SLayer de-duplicates a query's entries. Result keys and generated result names SHALL be unchanged by quoting.

#### Scenario: A quoted segment keeps its quotes

- **WHEN** the canonical texts of `lower("REGIONS".lbl)`, `"Regions"."Lbl"` and `lower(REGIONS.lbl)` are derived
- **THEN** they are `lower("REGIONS".lbl)`, `"Regions"."Lbl"` and `lower(REGIONS.lbl)`, each parsing back with the same segments and quoting

#### Scenario: A quoted word stays a column

- **WHEN** the canonical texts of `date_part("year", d)`, `datediff("day", a, b)`, `lower("x" = 1)`, `"null"`, `"true"` and `not "not"` are derived
- **THEN** each parses back to the same expression, every quoted word still a column reference

#### Scenario: A built reserved-word segment is quoted only where it must be

- **WHEN** SLayer derives the text of a reference to `amount` read through a relationship named `null`, and through the relationships `a` then `null`
- **THEN** the texts are `"null".amount` and `a.null.amount`, each parsing back to that path

#### Scenario: A stored extension column reading a quoted hop in the wrong case is refused

- **WHEN** a store written before SLayer 2.0 holds a query whose extension columns are `Regions.lbl = upper(label)` and `customers.cl = lower("REGIONS".lbl)`, the datasource declaring only the model `Regions`
- **THEN** loading the query fails with the error that the reference does not resolve, and the same store with `customers.cl = lower("Regions".lbl)` loads with `customers.cl` inlined through `Regions`

#### Scenario: Quote-only variants are one expression

- **WHEN** a query rooted at `orders` has the time dimensions `customers.created_at` and `"customers".created_at` at month granularity under one alias, and another query has the unnamed measure `count("customers".id)`
- **THEN** the first keeps one time dimension, and the measure's result name equals that of `count(customers.id)`

### Requirement: An unparenthesised IN right-hand side tests list membership

When the right-hand side of `IN` / `NOT IN` is not a parenthesised list, a bracketed list, a `{variable}` placeholder or a single string literal, it SHALL be read as one expression at comparison-operand precedence, and `x IN y` SHALL mean `contains(y, x)` and `x NOT IN y` SHALL mean `NOT contains(y, x)`, list-only per `queries/list-functions` › List-membership spellings take only lists. Every parenthesised, bracketed, placeholder and single-string right-hand side SHALL keep its meaning. `x IN (y)` with a parenthesised item that is not a literal, an array literal or a placeholder SHALL fail at parse time; when the parentheses hold exactly one item, the error SHALL name `x IN y` as the spelling of list membership. The spelling SHALL be SLayer syntax, not Ossie: under `ossie` and in a strict Ossie check it SHALL be refused as `x = ANY(y)` is. Canonical expression text and SLayer SQL text SHALL write a list membership written `x IN y`, `x NOT IN y` or `x = ANY(y)` as `x in y` (negated `not x in y`), or as `x = ANY(y)` when `y`'s text opens with a parenthesis, a bracket, a placeholder or a string, which `in` would read as a value list; either SHALL read back with the same meaning; its result key SHALL be the one `contains(y, x)` gets.

#### Scenario: A list column on the right

- **WHEN** a query on `contractors` filters `'go' IN skills`, and another filters `'go' NOT IN skills`
- **THEN** they keep the rows `contains(skills, 'go')` and `NOT contains(skills, 'go')` keep

#### Scenario: Precedence

- **WHEN** a filter is `'go' IN skills AND team = 'A'`
- **THEN** it means `contains(skills, 'go') AND team = 'A'`

#### Scenario: Parenthesised forms keep their meaning

- **WHEN** filters are `team IN ('A', 'B')`, `skills IN (['go'], ['sql', 'go'])` and `team IN ({teams})`
- **THEN** each keeps its value-list meaning, unchanged

#### Scenario: One parenthesised expression is refused with a hint

- **WHEN** a filter is `'go' IN (skills)`
- **THEN** it fails at parse time naming `'go' IN skills` for list membership

#### Scenario: Parenthesised non-literals stay refused

- **WHEN** a filter is `'go' IN (team || name)` or `'go' IN (team, name)`
- **THEN** it fails at parse time

#### Scenario: Not an Ossie spelling

- **WHEN** a query under `conformance: "ossie"` filters `'go' IN skills`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: Written back as in

- **WHEN** a derived field defined as `'go' IN skills` or as `'go' = ANY(skills)` is canonicalised, and a SLayer SQL statement with `WHERE 'go' IN contractors.skills` is printed
- **THEN** each is written with `in`, reads back with the same meaning, and the statement returns the rows it returned before printing

### Requirement: Ossie's grammar refusals hold under the strict conformances
Under `conformance="ossie"`, a filter using a construct the vendored `compliance/expressions/invalid.txt` lists — a `::` cast, a `?`, `:name` or `@name` parameter, a `[...]` array or subscript, a `{...}` literal, `LIKE ... ESCAPE`, a `*` or `t.*` outside a function call, or a query — SHALL fail with `E_INVALID_QUERY` before any database is read. Under `conformance="ossie"`, a `::` cast in a statement SHALL fail with the typed error naming `::` and its clause. Under the default conformance, `x::type` SHALL stay SLayer's spelling of `CAST(x AS type)`, and SLayer SHALL write it as `CAST(x AS type)` wherever it writes Ossie portable SQL.

#### Scenario: Each refusal holds in an ossie-l3 filter
- **WHEN** a query under `ossie` has a filter using each construct of `invalid.txt`'s "Constructs the grammar has no token or rule for" section, and separately a filter that is `SELECT a FROM t`
- **THEN** each fails with `E_INVALID_QUERY` and no SQL is executed

#### Scenario: A cast written with :: under ossie-l2
- **WHEN** `SELECT ename FROM scott_model.emp WHERE sal::int > 2000` runs under `ossie`
- **THEN** it fails with the typed error naming `::` and `WHERE`, while under `slayer` it returns the same rows as `CAST(sal AS INT) > 2000`

#### Scenario: A :: cast SLayer stores is written as CAST
- **WHEN** a dataset tool saves a field with expression `amount::int`
- **THEN** the stored portable expression is `CAST(amount AS int)` and the document passes the native validity check

#### Scenario: A :: cast to a multi-word or array type is written as CAST
- **WHEN** a dataset tool saves the fields `zoned` with expression `ts::TIMESTAMP WITH TIME ZONE` and `ids` with `codes::INT[]`
- **THEN** the stored portable expressions are `CAST(ts AS TIMESTAMP WITH TIME ZONE)` and `CAST(codes AS INT[])`, and a later save without edits stores them unchanged

### Requirement: Comparisons do not chain

A comparison (`=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`), an `IS` test, an `IN` test, a `BETWEEN` test or a `LIKE` / `ILIKE` test SHALL NOT take another of these as an unparenthesised operand, in every Mode-B position and under every conformance: such an expression SHALL fail at parse time with an error stating that chained comparisons are not supported and how to write them. A parenthesised comparison SHALL be an ordinary boolean operand, and comparisons joined by `AND` / `OR` or passed as separate arguments SHALL NOT count as chained.

#### Scenario: A chained comparison is refused

- **WHEN** a filter is `a = b = c`, `x IS NOT NULL = TRUE`, `x NOT IN (1, 2) = TRUE`, `x NOT BETWEEN 1 AND 2 = TRUE`, `FALSE = NULL IS NULL` or `x = y NOT IN (1, 2)`
- **THEN** each fails at parse time with an error stating that chained comparisons are not supported

#### Scenario: Parenthesised comparisons parse

- **WHEN** a filter is `(a = b) = c`, `(x IS NOT NULL) = TRUE` or `a = b AND b = c`, and a dimension is `coalesce(x > 0, y > 0)`
- **THEN** each parses, the first meaning a comparison of the boolean `a = b` with `c`

### Requirement: Reading does not depend on the pyparsing release

On every pyparsing release the package's dependency constraint allows, Mode-B text SHALL read to the same tree or fail with the same error. The work of reading SHALL grow at most linearly with the text's nesting depth and with its number of operators. At Python's default recursion limit (1000), text SHALL read with parentheses nested up to the nesting limit (32), with at least 29 nested calls, 26 nested `CASE` expressions or 25 nested `coalesce` calls, and with operator chains of at least 800 `NOT`s, 800 `OR`-joined comparisons, 800 unary minuses, 400 `**` and 400 `||`. An operator missing its right operand SHALL fail the expression it belongs to, so the error names the construct that needed that expression.

#### Scenario: The same reading at the floor and at the newest release

- **WHEN** the grammar's tests run with pyparsing at the lowest release the constraint allows, and again at the newest release
- **THEN** they pass on both, with the same trees and the same error messages

#### Scenario: Work grows linearly with nesting and chain length

- **WHEN** an expression is read at size n and at size 2n, for nested parentheses, nested calls, a chain of each arithmetic operator, `AND` / `OR` / `NOT` chains, and mixed expressions combining `::` casts with comparisons, `IN`, `BETWEEN` and `LIKE` inside boolean chains
- **THEN** the operands attempted at size 2n are at most twice those at size n, plus a constant

#### Scenario: Deep nesting at the default recursion limit

- **WHEN** the recursion limit is 1000 and an expression nests 32 parentheses, 29 calls, 26 `CASE` expressions or 25 `coalesce` calls
- **THEN** it reads
- **AND** an expression nesting 33 parentheses is refused with "parentheses nest more than 32 deep"

#### Scenario: Long operator chains at the default recursion limit

- **WHEN** the recursion limit is 1000 and an expression chains 800 `NOT`s, 800 `OR`-joined comparisons, 800 unary minuses, 400 `**` or 400 `||`
- **THEN** it reads

#### Scenario: A dangling operator

- **WHEN** a measure is `sum(a) FILTER (WHERE a > 1 AND )`
- **THEN** it is refused with "FILTER (WHERE …) needs a condition."
- **WHEN** a filter is `a and`
- **THEN** it is refused with "unexpected end of expression at column 6."
- **WHEN** a measure is `abs(a +)`
- **THEN** it is refused with "syntax error at column 8, near ')'."
