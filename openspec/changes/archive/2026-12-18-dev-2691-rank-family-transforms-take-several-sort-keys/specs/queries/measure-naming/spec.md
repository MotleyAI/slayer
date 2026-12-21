## MODIFIED Requirements

### Requirement: Unnamed formula measures derive sanitized identifier keys

The result-column key of an unaliased metric whose expression is not a plain
aggregate reference (an arithmetic composite, a transform, or a mix with
literals) SHALL be the longest common anchored prefix of its references
(`queries/references`), followed by the name the one naming rule (› One namer derives every name, at every depth)
derives for the expression relative to that prefix, folded once at the end (› Derived names fold once, at the
end). When the references share no anchor, the key SHALL be that name with every reference spelled in full and no
prefix. The query's population SHALL NOT enter the
key. The SQL projection alias SHALL use the same derived name. A rank-family `direction`
SHALL appear as its bare normalised
value (`asc` / `desc`), never as `direction=...`, with an `ntile` / `percent_rank` ascending direction left out. A
rank-family transform's name SHALL be derived from its sort keys whatever their spelling (`direction=` or
`order_by=`): the first key named as the positional value, then each later key's name followed by its direction,
always spelled, so a one-key name is the same in either spelling.

#### Scenario: Arithmetic composite

- **WHEN** an unaliased metric `sum(mart.logo_churn) / sum(mart.logo_bop)` is queried
- **THEN** its result key is `mart.logo_churn_sum_logo_bop_sum`, whatever the population

#### Scenario: Transform formula

- **WHEN** an unaliased metric `time_shift(sum(mart.cmrr_eop), -1, 'year')` is queried
- **THEN** its result key is `mart.time_shift_cmrr_eop_sum_1_year`

#### Scenario: Rank direction spelled as its bare value

- **WHEN** the unaliased metrics `rank(sum(o.a), direction='desc')`,
  `rank(sum(o.a), direction='Ascending')` and
  `rank(sum(o.a), partition_by=o.r, direction='asc')` are queried
- **THEN** their result keys are `o.rank_a_sum_desc`, `o.rank_a_sum_asc` and
  `o.rank_a_sum_partition_by_r_asc`, while `ntile(sum(o.a), n=4)` keeps
  `o.ntile_a_sum_n_4`

#### Scenario: Rank-family sort keys spelled with their directions

- **WHEN** the unaliased metrics `rank(order_by=[desc(sum(o.a))])`,
  `rank(order_by=[desc(sum(o.a)), asc(o.b)], partition_by=o.r)`, `ntile(sum(o.a), n=4, direction='desc')`,
  `ntile(sum(o.a), n=4, direction='asc')` and `ntile(n=4, order_by=[asc(sum(o.a)), desc(o.b)])` are queried
- **THEN** their result keys are `o.rank_a_sum_desc`, `o.rank_a_sum_partition_by_r_desc_b_asc`,
  `o.ntile_a_sum_n_4_desc`, `o.ntile_a_sum_n_4` and `o.ntile_a_sum_n_4_b_desc`, and each is the same whether
  derived from the written formula or from its bound value

#### Scenario: Formatting-insensitive derivation

- **WHEN** the same expression is written with different spacing (`sum(mart.logo_churn)/sum(mart.logo_bop)`)
- **THEN** it derives the identical result key

#### Scenario: Long formulas hash-fold

- **WHEN** an unaliased expression's composed name exceeds 48 characters
- **THEN** the key folds once to the `<head>_<hash8>_<tail>` form deterministically

#### Scenario: References with no common anchor

- **WHEN** an unaliased metric `sum(orders.amount) / count(customers.*)` is queried
- **THEN** its result key is `orders_amount_sum_customers_count`, with no dataset prefix
