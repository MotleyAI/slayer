# queries/set-operations Specification

## Purpose
The native set query: a query-list entry that combines earlier stages with `union`, `intersect` or `except`, read as a
relation like any stage, on every query surface and in stored queries.

## Requirements

### Requirement: A set query combines earlier stages
A query list SHALL accept, beside query objects, a set query: `{"name": …, "operation": "union" | "intersect" |
"except", "all": <bool, default false>, "inputs": [<stage name>, …], "order": […], "limit": n, "offset": m}`, with at
least two `inputs`, each the name of another entry of the same list, combined from left to right. Its rows SHALL be
those of `lang/set-operations` › Set operators return standard SQL's rows for the same operation over the inputs'
result rows, its columns those of `lang/set-operations` › A set operation's columns are positional and typed once,
named after the first input's result keys. `order` SHALL name its columns; `limit` and `offset` SHALL apply after
`order`. A set query SHALL be the final entry, whose rows are the response, or a later entry's `population`, read as
a dataset with those columns and no relationships. An unknown key, an input that names no other entry of the list, an input cycle, fewer than
two inputs, and a key a set query does not read SHALL fail with a typed error naming it. Every query surface that
accepts a query list, and every stored query list (saved queries, query-backed datasets), SHALL accept a set query.

#### Scenario: A union of two stages
- **WHEN** a list holds stage `a` (`population: emp`, dimension `emp.deptno` as `deptno`, filter `emp.job = 'CLERK'`), stage `b` (the same with `'ANALYST'`) and `{"operation": "union", "inputs": ["a", "b"], "order": [{"field": "deptno"}]}`
- **THEN** the response holds `10`, `20`, `30` under `deptno`

#### Scenario: A set query as a population
- **WHEN** the same `a` and `b`, a set query `u` with `"all": true`, and a final query with `population: u` and metric `count(*)` run
- **THEN** it returns `4`: the clerks' three departments and the analysts' one, department `20` kept twice

#### Scenario: A bad input
- **WHEN** a set query names an input that no entry declares, or one input only
- **THEN** it fails with the typed error naming the input, or the count

#### Scenario: A stored set query
- **WHEN** a query-backed dataset is saved with the stages `a` and `b` and a final set query, and a query reads it as its `population`
- **THEN** it returns the set query's rows
