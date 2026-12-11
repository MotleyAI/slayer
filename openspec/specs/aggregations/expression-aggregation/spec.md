# aggregations/expression-aggregation Specification

## Purpose
Allows aggregating a same-model scalar expression directly — `sum(amount - cost)` —
with deterministic result naming and explicit boundaries for shapes that are not
yet supported (cross-model expressions, filtered columns, nesting).

## Requirements

### Requirement: Expression result keys are deterministic
The result-column key for an expression aggregation SHALL be derived by the
one naming rule (`queries/measure-naming` › One namer derives every name, at every
depth) that also names computed dimensions (non-word characters collapsed to
underscores, digit-leading names prefixed), followed by the aggregation name and any
parametric, filter or partition suffixes, the whole name folded once at the end
(`queries/measure-naming` › Derived names fold once, at the end) — insensitive to whitespace and formatting variants, a dotted
leaf spelling with its dots collapsed like any other non-word character. The
derived segment SHALL be the formula text of the expression as written, for every
operand kind — columns, literals, scalar calls, arithmetic, comparisons (date-literal
comparisons included, whatever their operator, point or operand bucketing), boolean
connectives, `IN` predicates — with a nested aggregate or transform named as its own
column, and a time bucket by its source and granularity — and SHALL
never contain an internal representation; it is identical across runs and
independent of the evaluation clock. A decimal literal SHALL be spelled as a plain
decimal and a null literal as `null`. A row-level column operand SHALL be spelled
relative to the expression's anchor and route (`queries/references`), which the
key carries as its prefix, and in full, with no prefix on the key, when the operands share no anchor; references inside a nested aggregate or transform keep their own spelling.
A date-literal comparison as the whole source SHALL be named like any other
expression source. An explicit rename overrides the derived key. Two distinct
expressions whose derived keys collide SHALL fail with a clear duplicate-key error
advising a rename — never silently share a column. A derived key SHALL be
referenceable in filters, in order and from a downstream stage.

#### Scenario: Derived key
- **WHEN** a measure on model `orders` is written `sum(amount - cost)`
- **THEN** its result key is `orders.amount_cost_sum` (same sanitizer as a computed dimension named from `amount - cost`)

#### Scenario: Dotted leaf in the derived key
- **WHEN** a query with population `orders` measures `sum(orders.amount - customers.discount)`
- **THEN** its result key is `orders_amount_customers_discount_sum`, its operands sharing no anchor, and `name`
  overrides it as for any measure

#### Scenario: Colliding derived keys fail loudly
- **WHEN** one query contains both `sum(amount - cost)` and `sum(amount + cost)`
  without renames, or both `sum(iif(ordered_at = '2024-02', 1, 0))` and
  `sum(iif(ordered_at != '2024-02', 1, 0))`
- **THEN** it fails with a duplicate-key error naming both expressions and advising a rename

#### Scenario: Formatting-insensitive identity
- **WHEN** the same expression is written `sum(amount-cost)` and `sum( amount - cost )`
- **THEN** both produce the identical result key

#### Scenario: Long expression capped
- **WHEN** the composed name of an expression aggregation exceeds 48 characters
- **THEN** the key's name folds once to a truncated prefix, a short stable hash of the full name and a tail,
  deterministic across runs, with no hash inside it

#### Scenario: Rename override
- **WHEN** a measure is declared `{"metric": "sum(amount - cost)", "alias": "profit"}`
- **THEN** the result key uses `profit`

#### Scenario: Date comparison inside a scalar call
- **WHEN** a query rooted at `regions` (`customers → regions`, `orders → customers`)
  selects `sum(iif(customers.orders.order_date >= '2025-01-01', 1, 0))`
- **THEN** its result key is `customers.orders.iif_order_date_2025_01_01_1_0_sum`,
  identical across runs, with the values unchanged

#### Scenario: Date comparison forms
- **WHEN** a measure on `orders` is written with a date comparison inside `iif` or
  joined by `and` — `iif(ordered_at >= 'last month', 1, 0)`,
  `iif(ordered_at = '2024-02', 1, 0)`, `iif(ordered_at != '2024-02', 1, 0)`,
  `iif(date_trunc('month', ordered_at) >= '2024-02', 1, 0)`,
  `amount > 5 and ordered_at >= '2024-02-01'` — each summed
- **THEN** the keys are `orders.iif_ordered_at_last_month_1_0_sum`,
  `orders.iif_ordered_at_2024_02_1_0_sum` (for both `=` and `!=`),
  `orders.iif_ordered_at_month_2024_02_1_0_sum` and
  `orders.amount_5_and_ordered_at_2024_02_01_sum` — the relative point named by its
  text, never by the date it resolves to

#### Scenario: Date comparison as the whole source
- **WHEN** a measure on `orders` is written `sum(ordered_at >= '2024-02-01')`
- **THEN** its result key is `orders.ordered_at_2024_02_01_sum`, named like
  `sum(amount > 5)` → `orders.amount_5_sum`

#### Scenario: Nested aggregate operand
- **WHEN** a measure on `orders` is written `sum(amount * avg(amount, partition_by=status))`
- **THEN** its result key is `orders.amount_amount_avg_partition_by_status_sum`, the nested aggregate named as
  its own column

#### Scenario: Nested transform operand
- **WHEN** a query over a month time dimension selects
  `sum(cumsum(sum(amount, partition_by=[status, ordered_at])) - 1)`
- **THEN** its key is composed by the one naming rule, the nested transform named as its own column, folded once at the end, contains no internal
  representation, and is identical across runs

#### Scenario: Literal spellings
- **WHEN** measures on `orders` are written `sum(amount * 0.0000001)` and
  `sum(coalesce(amount, null))`
- **THEN** their result keys are `orders.amount_0_0000001_sum` and
  `orders.coalesce_amount_null_sum`

#### Scenario: Home-relative operand spelling
- **WHEN** a query rooted at `orders` selects `sum(customers.spend - 1)` and
  `sum(customers.spend - customers.regions.weight)`, both homed at `customers`
- **THEN** their result keys are `customers.spend_1_sum` and
  `customers.spend_regions_weight_sum` — the home path spelled once, as for
  `sum(customers.spend)` → `customers.spend_sum`; the same holds for a
  pathed derived column, a pathed bucketed column and a pathed `IN` operand

#### Scenario: Nested constituent keeps its spelling
- **WHEN** a query rooted at `orders` selects
  `sum(customers.spend * sum(amount, partition_by=customers.regions.name))`, homed
  at `customers`
- **THEN** its key spells the row-level operand as `spend` and the nested
  aggregate's references as written (`amount`, `customers.regions.name`)

#### Scenario: Distinct constituents never share a column
- **WHEN** one query selects two distinct expression aggregates whose nested
  aggregates differ only in a detail their formula text does not spell
- **THEN** each returns its own value from its own column, or the query fails with
  the duplicate-key error — never one column silently serving both

#### Scenario: Derived key is referenceable
- **WHEN** a query selects one of the date-comparison or pathed expression
  aggregates above and references its derived key in a filter, in order, and from a
  downstream stage
- **THEN** each reference resolves to that measure, by executed values

### Requirement: Gate and type semantics for expressions
Per-column eligibility gates (allowed-aggregations whitelists, primary-key and
type-default gates) SHALL NOT apply to multi-token expression operands — the
expression is a new derived quantity owned by the query author — while global
validation still applies: the aggregation name must be known, and numeric-only
aggregations SHALL be rejected when the expression is confidently non-numeric;
a boolean-valued expression is numeric (per `aggregations/boolean-inputs`); display
classification derives from the inferred value class, defaulting to plain numeric.

#### Scenario: Whitelist does not block expressions
- **WHEN** column `quantity` whitelists only `min` and `max`, and a measure is written `sum(price * quantity)`
- **THEN** the query succeeds

#### Scenario: Confidently non-numeric rejected
- **WHEN** a measure is written `sum(lower(name))`
- **THEN** binding fails with a type error rather than failing in the database

#### Scenario: Boolean expression is numeric
- **WHEN** a measure is written `avg(coalesce(flag, false))` or
  `stddev_samp(coalesce(flag, false))`
- **THEN** binding succeeds and the measures are the share of true rows and the standard
  deviation of the 0 / 1 values

### Requirement: Row-level expressions can be aggregated
The system SHALL accept `agg(<expression>, [args])` where the expression is built
from row-level column references — bare host-model columns and dotted joined-model
paths alike — scalar-allowlist functions, arithmetic operators, comparisons, boolean
connectives, `IN` / `NOT IN` predicates, and literals, in
every position that accepts functional aggregations, composing with reserved kwargs
(`window`, `partition_by`), parametric aggregations, custom aggregations, rename,
filter-form measures, post-aggregation filters, and order. The aggregation SHALL run
over the rows of the expression's home dataset (per `queries/semantics` › Home
dataset of a row-level aggregation source) and SHALL otherwise follow every rule a
single-column source rooted at that dataset follows: attribution and
`to_many_handling` modes, explicit partition keys, `window=`, filter routing, and
the filter, order and computed-dimension positions. Custom aggregation names SHALL
resolve on the model at the expression's anchor — the longest common prefix of its
leaves' join paths (the host for a literal-only or host-mixed expression).

#### Scenario: Arithmetic expression
- **WHEN** a query measure is written `sum(amount - cost)`
- **THEN** the generated SQL aggregates the row-level expression (`SUM(amount - cost)`), grouped like any other measure

#### Scenario: Comparison expression
- **WHEN** a query measure is written `sum(amount > 15)`
- **THEN** it is accepted — never the former cannot-aggregate-a-comparison rejection — and
  returns the number of rows whose `amount` exceeds 15 (per `aggregations/boolean-inputs`)

#### Scenario: Scalar function inside
- **WHEN** a measure is written `count_distinct(upper(email))`
- **THEN** the aggregation applies over the scalar-transformed value

#### Scenario: Parametric and custom aggregations over expressions
- **WHEN** a measure is written `percentile(price * quantity, p=0.5)` or `my_agg(price * quantity)` for a model-defined custom aggregation
- **THEN** the aggregation receives the row-level expression as its value

#### Scenario: Expression aggregation in a post-aggregation filter
- **WHEN** a filter is written `sum(amount - cost) > 0`
- **THEN** it is applied after aggregation (HAVING semantics), consistent with single-column aggregate filters

#### Scenario: Constant-only expression
- **WHEN** a measure is written `count(1)`
- **THEN** it succeeds (a constant is a valid expression, homed at the host)

#### Scenario: Derived SQL columns as operands
- **WHEN** the expression references columns that are themselves defined by model SQL expressions
- **THEN** the aggregation is computed over their evaluated values

#### Scenario: Stage-scope expressions
- **WHEN** a stage formula in a multi-stage query aggregates an expression over the current stage's output columns
- **THEN** it succeeds, named within the stage's namespace

#### Scenario: Expression aggregation inside a computed dimension
- **WHEN** a computed dimension's expression contains `sum(amount - cost, partition_by=region)`
- **THEN** it behaves like any partitioned aggregate inside a dimension expression, subject to the same grain guards

#### Scenario: Host-homed cross-model expression
- **WHEN** a query rooted at `orders` selects `sum(amount - customers.discount)` by an
  orders-level dimension, `orders → customers` being provably to-one
- **THEN** it executes over the `orders` rows, each order paired with its own
  customer's discount, correct by hand-computed values on SQLite and DuckDB — never
  the former cross-model rejection

#### Scenario: Target-homed cross-model expression
- **WHEN** a query rooted at `orders` selects `sum(customers.spend - customers.regions.pop)`
- **THEN** it runs over the `customers` rows, each customer counted exactly once
  however many orders it has, by executed values, and `sum(customers.spend)` and
  `sum(customers.spend + 0)` return identical values

#### Scenario: Two-branch expression homes at the common ancestor
- **WHEN** a query rooted at `orders` selects `sum(customers.spend - stores.rent)`
  with both hops provably to-one
- **THEN** it runs over the `orders` rows with no warning, by executed values

#### Scenario: Cross-model expression with explicit grain and window
- **WHEN** a query selects `sum(amount - customers.discount, partition_by=region)` and,
  over a month time dimension, `sum(amount - customers.discount, window='90d')`
- **THEN** each behaves exactly as the same modifier over a single-column source at
  the same home, by executed values, with unchanged cardinality

#### Scenario: Cross-model expression in filter, order and dimension positions
- **WHEN** the expression aggregate appears only in a filter, only as an ORDER BY
  target, or grain-self-contained inside a computed dimension
- **THEN** each position yields the value the measure form returns, and the filter
  prunes result rows without altering surviving values

#### Scenario: Custom aggregation resolves on the anchor model
- **WHEN** `wsum(customers.spend - customers.regions.pop)` names a custom aggregation
  defined on `customers`
- **THEN** it resolves and executes; the same name defined only on `orders` is an
  unknown aggregation for that expression

### Requirement: Expression source typing
The system SHALL type an aggregation's expression source by its leaves and
constituents alone, never by its spelling. A `first`/`last` aggregation over an
expression source SHALL pick the expression's value at the ranked row of each cell,
the source homed like any expression source. A numeric-only aggregation over a confidently non-numeric expression SHALL be
rejected at binding. An expression whose leaves no candidate home determines over
provably to-one hops SHALL fail with the existing input-safety error naming the leaf
and the fanning or unproven hop, and a leaf whose derived definition cannot be
analysed SHALL fail with the existing analyzability error naming the column — never
a multiplied or silently wrong value. A column carrying a column-level filter SHALL be
an ordinary derived operand (per `models/column-filters`). A transform nested in the
source SHALL be an attached constituent (per `queries/partitioned-aggregates` ›
Re-aggregation consumes attached operands as datasets); a row-level leaf inside it
that is not a projected grain key SHALL be rejected per `queries/transforms` ›
Non-shift transforms reject grain-refining row-level leaves. An aggregation source
consisting entirely of attached values is a re-aggregation and SHALL be accepted; a
source mixing row-level references with attached values is a row-grain aggregation
and SHALL be accepted (per `queries/semantics` › Row-grain aggregation sources),
a `first`/`last` over an aggregate included as an attached constituent (per
`queries/partitioned-aggregates` › Mixed sources carry the full expression-source
surface); an
attached (aggregate-valued) parameter on a row-level source SHALL be accepted when the
aggregation's operating grain determines it (per `queries/partitioned-aggregates` ›
Attached parameters on row-level sources). An attached input — a source constituent
or a parameter — is opaque to the enclosing aggregation: it is compiled at its own
home in every `to_many_handling` mode and attached onto the aggregation's home rows
by its grain — well-defined only when the home determines every member of that
grain, else the typed determination error in every mode; the enclosing aggregation
never inspects the input's interior, and the input's own producer applies its own
rules (including the mode-aware explicit-partition-key rule) as any producer does;
the mode governs only the aggregation's own unattributable dimensions. Whether an aggregation
runs over rows or over an operand dataset's cells is decided by its source alone;
every attached input, in the source or in a parameter, is then attached by one
mechanism — into the input relation for a row-level source, as a constituent of the
operand dataset for an attached one.

#### Scenario: Filtered-column operand accepted
- **WHEN** a measure is written `sum(q_amount - 1)` where `q_amount` is `amount`
  carrying the column filter `product = 'Q'`
- **THEN** it executes as the sum over Q rows of `amount - 1` — the operand is
  `CASE WHEN product = 'Q' THEN amount END` — by executed values, never the former
  filtered-operand rejection

#### Scenario: Grained transform in the source accepted
- **WHEN** a query over a month time dimension selects
  `sum(cumsum(sum(amount, partition_by=[region, ordered_at])) - 1)`
- **THEN** each month carries the sum over regions of that region's running total
  minus one per cell, by hand-computed values on SQLite and DuckDB, distinguishable
  from the ungrained identity — never the former nested-transform rejection

#### Scenario: Row leaf under a nested transform rejected
- **WHEN** a measure is written `sum(cumsum(weight) - 1)` with `weight` not a query
  dimension
- **THEN** it fails at plan time with the typed row-leaf error naming the transform
  and the aggregate-the-leaf remedy, citing no tracking issue

#### Scenario: Fanning leaf fails closed
- **WHEN** an expression leaf is reachable from every candidate home only across a
  fanning or unproven join hop
- **THEN** the query fails with the input-safety error naming the leaf and the hop,
  never a multiplied value

#### Scenario: Ranked second-order constituent mixed with a row leaf broadcasts per region
- **WHEN** a query over a month time dimension selects
  `sum(amount * last(sum(amount, partition_by=[region, ordered_at])))`
- **THEN** it executes with the `last` value — its month key dropped, one value per
  region — broadcast onto each row of its region (Jan 375 / Feb 825 / Mar 900 on the
  reference dataset), never a multiplied value

#### Scenario: Unanalysable derived leaf fails closed
- **WHEN** an expression leaf names a derived column whose definition no dialect can
  parse
- **THEN** the query fails with the analyzability error naming the column

#### Scenario: Ranked aggregation over an expression keeps its error
- **WHEN** a measure is written `first(amount - customers.discount)`
- **THEN** it executes over the `orders` rows, each cell carrying `amount` minus its
  customer's discount on the cell's earliest row by the ranking key, by
  hand-computed executed values on SQLite and DuckDB — never a cross-model error and
  never wrong values

#### Scenario: Fully attached source accepted
- **WHEN** a measure is written `avg(sum(amount, partition_by=[city, region]))`
- **THEN** it is accepted and compiles as a re-aggregation, not rejected by the
  expression gate

#### Scenario: Mixed row and attached source accepted
- **WHEN** a measure is written
  `sum(quantity * avg(unit_price, partition_by=product))`
- **THEN** it is accepted and compiles at row grain — the attached value
  broadcast per base row — not rejected by the expression gate

#### Scenario: Attached parameter on a row-level source accepted
- **WHEN** a measure is written
  `weighted_avg(customers.spend, weight=sum(amount, partition_by=customers.regions.name))`
  rooted at `orders` under `to_many_handling: "associate"`
- **THEN** it is accepted and compiles with the parameter's value attached into
  the aggregation's input relation — never the attached-parameter rejection —
  and the same aggregation with a row-level parameter is unaffected

#### Scenario: Attached parameter on a row-level source executes under broadcast
- **WHEN** a measure is written
  `weighted_avg(customers.spend, weight=sum(amount, partition_by=customers.regions.name))`
  rooted at `orders` under `to_many_handling: "broadcast"`
- **THEN** it executes — the parameter's producer rooted at `orders`, attached per
  customer row inside the `customers`-rooted producer — with values identical to
  `associate` and `error` on every dimension the home determines, never the former
  typed rejection naming the `associate` remedy

#### Scenario: Attached parameter on a row-level source rejected
- **WHEN** a measure is written
  `weighted_avg(customers.spend, weight=sum(customers.spend, partition_by=status))`
  rooted at `orders`, in any `to_many_handling` mode, by an attributable
  (`customers.tier`) or an unattributable (`status`) dimension — the aggregation's
  home `customers` does not determine the parameter's grain member `status`
- **THEN** it fails with the typed parameter-determination error naming `weight`
  (per `queries/partitioned-aggregates` › Undetermined attached parameter stays
  rejected); what is rejected is the parameter's grain against the home, never the
  mode or the columns the parameter reads

#### Scenario: Windowed aggregation with an attached constituent
- **WHEN** a query rooted at `orders` over a month time dimension on
  `customers.signup_at` selects
  `sum(customers.spend * sum(amount, partition_by=customers.regions.name), window='1y')`
- **THEN** each signup-month bucket carries the trailing-window total, over the
  customers signed up in the window, of spend times the region's order total —
  the constituent rooted at `orders` and attached per customer row — identical
  under every mode with no warning (10000, 25000, 28080, 33780 on the reference
  dataset; the orphan order's NULL bucket NULL): the bucket is attributable, so
  `associate` needs no association and the windowed combination is not refused

#### Scenario: Mixed-source constituent homed toward the host executes in every mode
- **WHEN** a query rooted at `orders` selects
  `sum(customers.spend * sum(amount, partition_by=customers.regions.name))` — a
  row-grain source homed at `customers` whose constituent is homed at `orders`
- **THEN** the constituent's producer is rooted at `orders` and attached per
  customer row; by `status` under `to_many_handling: "broadcast"` the customers-rooted total
  (33780 on the reference dataset) is broadcast to both cells with the usual
  warning, and by `customers.tier` every mode returns identical hand-computed
  values (gold 15300, silver 16600, bronze 1880) — never the input-safety error the
  constituent's interior would raise from `customers`

### Requirement: Column-valued parameters accept row-level expressions
Every aggregation parameter that takes a column — `weight=`, the second input
`other=` of `corr` / `covar_samp` / `covar_pop`, a custom aggregation's declared
parameter — SHALL accept a row-level Mode-B expression, positionally or by name, a
column being the one-leaf case. The expression SHALL be typed and homed by the rules
a column parameter follows (`queries/semantics` › Aggregation parameters are typed
by the home dataset's grain, semantics Axiom 2.4): a parameter whose leaves the
aggregation's dataset does not determine SHALL fail with the existing typed
parameter error naming the parameter, the grain and the remedy. An expression
parameter carrying an aggregate or transform SHALL keep the attached-parameter rules.

#### Scenario: Expression weight
- **WHEN** a measure is written `weighted_avg(price, weight=quantity * 2)` and,
  separately, `weighted_avg(price, quantity * 2)`
- **THEN** both equal `weighted_avg(price, weight=quantity)` by executed values on
  SQLite and DuckDB, and the two spellings share one result key

#### Scenario: Expression second input of corr
- **WHEN** a measure is written `corr(amount, quantity + 1)`
- **THEN** it equals `corr(amount, quantity)` by executed values

#### Scenario: Cross-model expression parameter over a to-one hop
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(amount, weight=coalesce(customers.discount, 0))`
- **THEN** each order is weighted by its own customer's discount, by executed values

#### Scenario: Undetermined expression parameter fails closed
- **WHEN** a query over `[region]` selects
  `weighted_avg(sum(amount, partition_by=[city, region]), weight=id * 2)`
- **THEN** it fails at plan time with the typed parameter error naming `weight`
