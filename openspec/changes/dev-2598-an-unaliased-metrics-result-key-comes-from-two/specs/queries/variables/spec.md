## MODIFIED Requirements

### Requirement: Result names come from the template

An unnamed measure or computed dimension whose text contains placeholders SHALL take its result name from the pre-substitution template under the one naming rule (`queries/measure-naming` › One namer derives every name, at every depth), each placeholder named by its variable, so its result key never depends on variable values. Such an entry SHALL keep every other unnamed-entry behaviour: equal unnamed entries merge into one column, and a derived-key collision between different values fails loudly. Filters and order items SHALL resolve the entry by its template-derived name and by its substituted formula text.

#### Scenario: Template-derived measure key

- **WHEN** an unnamed measure `sum(amount) * {k} / 100` is queried on `orders` with `variables={"k": 10}`
- **THEN** its result key is `orders.amount_sum_k_100`

#### Scenario: Spelling-insensitive template key

- **WHEN** the unnamed measure is written `sum(amount) * {k} / 100`
- **THEN** its result key is the same `orders.amount_sum_k_100`

#### Scenario: Equal unnamed template measures merge

- **WHEN** a query lists the unnamed measure `sum(amount) * {k}` twice
- **THEN** the result has one column for it

#### Scenario: References by template name

- **WHEN** a query has unnamed measure `sum(amount) * {k}`, filter `amount_sum_k > 100`, and order by `amount_sum_k`
- **THEN** both resolve to that measure

#### Scenario: Stable columns of a saved query-backed model

- **WHEN** a query-backed model is saved from a query whose unnamed measure is `sum(amount) * {k}` and it is queried with `k=10` and with `k=20`
- **THEN** both runs return the same column names

