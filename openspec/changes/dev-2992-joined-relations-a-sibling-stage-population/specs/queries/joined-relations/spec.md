## ADDED Requirements

### Requirement: An operand's backing does not change a joined relation's rows
A joined relation SHALL return the same rows whatever backs each of its operands: a table-backed dataset, a
query-backed dataset holding the same rows, or a sibling stage holding the same rows. This SHALL hold for an operand
at any position (the relation's first operand, a joined one, one inside a nested relation, the alias an `unnest` path
starts from), under every join type and every condition form (`on`, `using`, `natural`), for a query of one stage or
of several, with an extension or a variable applied, and when the query is saved as a query-backed dataset and read.
A query-backed operand's alias SHALL show the fields the query-backed dataset's query outputs, and a join condition
SHALL read them.

#### Scenario: A sibling-stage population left-joined to a query-backed dataset
- **WHEN** `lines` holds `(id, service_id, tier)` rows `(1, 10, a)`, `(2, 10, b)`, `(3, 20, a)` keyed by `id`; `prices` holds `(service_id, tier, price)` rows `(10, a, 5)`, `(10, b, 7)` keyed by `(service_id, tier)`; `price_list` is a query-backed dataset whose raw-row query outputs `prices`' three fields; a stage `keys` lists `lines`' three fields; and the root stage's population is `keys` as `l`, `left`-joined to `price_list` as `t0` on `t0.service_id = l.service_id AND t0.tier = l.tier`, selecting `l.id` and `t0.price` ordered by `l.id`
- **THEN** it returns `(1, 5.0)`, `(2, 7.0)`, `(3, NULL)`, as it does with `prices` in place of `price_list` and with `lines` in place of `keys`

#### Scenario: The same join as an inner join
- **WHEN** the join of Scenario: A sibling-stage population left-joined to a query-backed dataset is `inner`
- **THEN** it returns `(1, 5.0)`, `(2, 7.0)`

#### Scenario: A query-backed dataset as the first operand
- **WHEN** over the data of Scenario: A sibling-stage population left-joined to a query-backed dataset, a single-stage query's population is `price_list` as `t0`, `left`-joined to `lines` as `l` on the same condition, selecting `l.id` and `t0.price` ordered by `l.id`; and the same with a `right` and with a `full` join
- **THEN** the `left` join returns `(1, 5.0)`, `(2, 7.0)`; the `right` and the `full` join each return `(1, 5.0)`, `(2, 7.0)`, `(3, NULL)`

#### Scenario: A query-backed dataset first, joined to a sibling stage
- **WHEN** the population is `price_list` as `t0`, `left`-joined to the stage `keys` as `l` on the same condition, selecting `l.id` and `t0.price` ordered by `l.id`
- **THEN** it returns `(1, 5.0)`, `(2, 7.0)`

#### Scenario: A query-backed dataset joined to itself
- **WHEN** a single-stage query's population is `price_list` as `t0`, `inner`-joined to `price_list` as `l` on the same condition, selecting `l.price` and `t0.price` ordered by `l.price`
- **THEN** it returns `(5.0, 5.0)`, `(7.0, 7.0)`

#### Scenario: Two sibling stages, then a query-backed dataset
- **WHEN** a stage `pk` lists `prices`' three fields, and the root stage's population is `keys` as `l`, `left`-joined to `pk` as `p` on `p.service_id = l.service_id AND p.tier = l.tier`, then `left`-joined to `price_list` as `t0` on `t0.service_id = l.service_id AND t0.tier = l.tier`, selecting `l.id` and `t0.price` ordered by `l.id`
- **THEN** it returns `(1, 5.0)`, `(2, 7.0)`, `(3, NULL)`

#### Scenario: A using and a natural join from a query-backed dataset
- **WHEN** the population is `price_list` as `t0`, `left`-joined to `lines` as `l` with `using` `service_id`, `tier`; and the same with `natural: true`; each selecting `l.id` and `t0.price` ordered by `l.id`
- **THEN** each returns `(1, 5.0)`, `(2, 7.0)`

#### Scenario: A nested relation beside a query-backed dataset
- **WHEN** the population is `price_list` as `t0`, `left`-joined on `t0.service_id = l.service_id AND t0.tier = l.tier` to the nested relation `lines` as `l` `inner`-joined to `prices` as `p` on `p.service_id = l.service_id AND p.tier = l.tier`, selecting `l.id` and `t0.price` ordered by `l.id`
- **THEN** it returns `(1, 5.0)`, `(2, 7.0)`

#### Scenario: An unnest path from a query-backed dataset
- **WHEN** `price_list` declares a one-to-many relationship `lined` to `lines` on `(service_id, tier)`, and the population is `price_list` as `t0` with the `cross` join of `unnest` `t0.lined` aliased `l`, selecting `l.id` and `t0.price` ordered by `l.id`
- **THEN** it returns `(1, 5.0)`, `(2, 7.0)`, as it does over `prices` declaring the same relationship

#### Scenario: An extension and a variable on a query-backed operand
- **WHEN** a query extends `price_list` with a metric `top` defined as `max(price)`, its population is `lines` as `l` `left`-joined to `price_list` as `t0` on the same condition, its filter is `t0.price >= {floor}` with the variable `floor` set to `6`, and it selects `t0.top` by `l.id`; and the same with the stage `keys` in place of `lines`
- **THEN** each returns `(2, 7.0)`

#### Scenario: A joined query over a query-backed operand, stored
- **WHEN** the two stages of Scenario: A sibling-stage population left-joined to a query-backed dataset are saved as a query-backed dataset, loaded, and a query lists its `id` and `price` fields ordered by `id`
- **THEN** it saves, and returns `(1, 5.0)`, `(2, 7.0)`, `(3, NULL)`
