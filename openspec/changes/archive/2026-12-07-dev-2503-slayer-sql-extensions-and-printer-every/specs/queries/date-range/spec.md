## ADDED Requirements

### Requirement: A date_range returns the rows of its equivalent filter
A time dimension's `date_range` SHALL return the same rows as the query without it plus its equivalent filter on the
time dimension's expression, or fail with the same error: `<expr> in '<P>'` for a single time point `P`, and `<expr>
>= '<lower>'` and `<expr> <= '<upper>'` for a pair, a `null` bound adding no conjunct. This SHALL hold for a field or
an expression time dimension, a relative point, a `{var}` bound, under `whole_periods_only`, on a time-spine time
dimension, and beside a transform.

#### Scenario: The equivalence matrix
- **WHEN** each of `"1981"`, `["1981-03", "1981-09"]`, `["1981-06", null]`, `[null, "1981-06-15"]`, `"last 3 months"` and `["{start}", null]` with `variables={"start": "1981"}` is run on a monthly time dimension of `emp.hiredate` and of `time_spine.timestamp`, with `AGG(emp.emp_count)` and with `cumsum(AGG(emp.emp_count))`, with and without `whole_periods_only`, once as `date_range` and once as its equivalent filter
- **THEN** each pair returns the same rows on SQLite and on DuckDB, or both fail with the same typed error (a time-spine query with no lower bound)
