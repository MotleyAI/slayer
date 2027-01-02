# facade/session-settings Specification

## Purpose
How a client of the Postgres wire sets defaults for the query settings of every statement on its connection, so a BI
tool that cannot write `WITH (…)` still reaches them.

## Requirements

### Requirement: A connection sets query-setting defaults
On the Postgres wire a client SHALL be able to give a default for each of the query settings `main_time_dimension`,
`whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables` and
`population_inferred` as the session setting `slayer.<setting>`: with the startup parameter
`options=-c slayer.<setting>=<value>` or `options=--slayer.<setting>=<value>`, and with
`SET slayer.<setting> = <value>` or `SET slayer.<setting> TO <value>`, the value quoted or bare. `RESET
slayer.<setting>`, `RESET ALL` and `DISCARD ALL` SHALL restore every reset setting to its startup value, or leave it
unset when it had none. `SHOW slayer.<setting>` and `current_setting('slayer.<setting>')` SHALL return the current
value as text, and an empty string when it is unset. A text setting SHALL take the value's text. A flag SHALL take
`on`, `off`, `true`, `false`, `yes`, `no`, `1` or `0` in any letter case. `variables` SHALL take text that SLayer SQL
reads as the body of `variables = (…)` in a statement's `WITH (…)`, and SHALL be read when it is set. A value a
setting does not take, and any other name under `slayer.` (`slayer.name` included) other than `slayer.conformance`,
SHALL be refused with SQLSTATE `22023` naming the settings a connection takes, leaving every setting unchanged.

The session setting `slayer.native_names` is deprecated and SHALL be removed in 3.0. Until then it SHALL be set,
shown and reset as a flag, SHALL change no statement's reading or result, and a statement run while it is on SHALL
carry the deprecation warning of the statement key (`lang/extensions`). The `22023` refusal SHALL NOT list it among
the settings a connection takes.

#### Scenario: SET, SHOW and RESET
- **WHEN** a client connected with `options=-c slayer.time_zone=UTC` runs `SET slayer.time_zone = 'Europe/Berlin'`, `SHOW slayer.time_zone`, `RESET slayer.time_zone`, `SHOW slayer.time_zone`, `SHOW slayer.whole_periods_only`
- **THEN** the three `SHOW`s return `Europe/Berlin`, `UTC` and an empty string

#### Scenario: RESET ALL and DISCARD ALL keep startup values
- **WHEN** a client connected with `options=--slayer.whole_periods_only=on` sets `slayer.whole_periods_only` to `off` and `slayer.time_zone` to `UTC`, then runs `RESET ALL`, and again after `DISCARD ALL`
- **THEN** each time `slayer.whole_periods_only` is `on` and `slayer.time_zone` is empty

#### Scenario: Refused values and names
- **WHEN** a client runs `SET slayer.whole_periods_only = 'maybe'`, `SET slayer.variables = 'a = '`, `SET slayer.name = 'q'` and `SET slayer.nope = 1`
- **THEN** each fails with `22023` naming the settings a connection takes, and every setting keeps its value

#### Scenario: The deprecated setting
- **WHEN** a client runs `SET slayer.native_names = on`, `SHOW slayer.native_names`, and then `SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 ORDER BY 1`, and the same statement after `RESET slayer.native_names`
- **THEN** `SHOW` returns `on`, both runs return the same rows and column names, and only the first carries the deprecation warning

### Requirement: A default acts as the statement's own setting unless the statement sets it
Every data statement of a connection SHALL be read as though its outermost `WITH (…)` carried each setting the
connection has set, except a setting that statement's outermost `WITH (…)` carries itself, whose value SHALL win;
for `variables` the statement's whole map SHALL win. The statement's CTEs and subqueries SHALL be read as they are
today. Describe, the typing of a statement's parameters and columns, and execution SHALL read a statement under the
same settings, so a default that changes a statement's result names or types SHALL change its description alike. A
default that a statement cannot take SHALL fail that statement exactly as the same key in its `WITH (…)` would. The
startup value, then a `SET`, then the statement's own `WITH (…)` SHALL take precedence in that order.

#### Scenario: A default and an override
- **WHEN** a client runs `SET slayer.variables = 'd = 10'`, then `SELECT COUNT(*) AS n FROM scott_model.emp WHERE deptno = {d}`, then the same statement with `WITH (variables = (d = 20))`
- **THEN** the first returns `n = 3` and the second `n = 5`

#### Scenario: Describe reads the defaults
- **WHEN** a client runs `SET slayer.variables = 'd = 10'` and then parses and describes `SELECT deptno, COUNT(*) AS n FROM scott_model.emp WHERE deptno = {d} GROUP BY 1`
- **THEN** the description names and types `deptno` and `n` as execution of the same statement does, and neither fails for a missing variable

#### Scenario: A default a statement cannot take
- **WHEN** a client runs `SET slayer.to_many_handling = 'nope'` and then `SELECT hiredate, AGG(emp_count) FROM scott_model.emp GROUP BY hiredate`
- **THEN** it fails with the error the statement gives with `WITH (to_many_handling = 'nope')`, in `Parse`, `Describe` and `Execute` alike

#### Scenario: CTEs keep their own settings
- **WHEN** a client runs `SET slayer.whole_periods_only = on` and a statement whose CTE carries `WITH (whole_periods_only = FALSE)`
- **THEN** the CTE is read with `whole_periods_only = FALSE` and the outermost query with `TRUE`
