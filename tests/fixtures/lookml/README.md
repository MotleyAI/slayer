# LookML importer fixtures

- `shop/`: the shop project of spec `importers/lookml-import`, over the looker shop tables of
  `tests/_lookml_fixtures.py`. Tests copy it and add to it.
- `meaning/`: the meaning-preservation fixture, over the tables of `tests/_dev2171_fixtures.py`.

Real open-source projects are in `tests/fixtures/lookml_real/`.

## Looker facts the tests pin

Each value a test expects is Looker's documented one. Pages are under `https://cloud.google.com/looker/docs/`.

| Fact | Page |
| --- | --- |
| Tier labels per `style`: `T02 [50,100)`, `[50,100)`, `50 to 99`, `>=50 and < 100`; top bucket `100 or Above`, `>=100`; below the first bound `Below 50` | `reference/param-dimension-filter-parameter-types`, `sql-experts-view` |
| A duration interval is floored; fields are named `days_<group>` | `reference/param-field-dimension-group` |
| Timeframe values: `month` is `2014-09`, `quarter` is `2017-Q3`, `year` is an integer, `day_of_week` is the day's name, `day_of_week_index` has 0 for Monday, `quarter_of_year` is `Q3`, `time_of_day` is `17:15` | `reference/param-field-dimension-group` |
| `week_start_day` moves `week`, `day_of_week` and `day_of_week_index`, not `week_of_year` | `reference/param-model-week-start-day` |
| `fiscal_month_offset: 3` starts the fiscal year in April | `reference/param-model-fiscal-month-offset` |
| `datatype: epoch` is seconds since the Unix epoch; `yyyymmdd` is an integer date | `reference/param-field-datatype` |
| Refinements apply in include order, the later one winning; `extends` gives way to the extending object; same-named fields merge key by key; `extension: required` hides the object itself | `lookml-refinements`, `reusing-code-with-extends`, `reference/param-view-extension` |
| `fields:` syntax: `ALL_FIELDS*`, `view*`, `view.set*`, `-` exclusions, sets in sets; a join's `fields` is applied before the explore's | `reference/param-explore-fields`, `reference/param-explore-join-fields`, `reference/param-view-set` |
| Filter expressions: `a to b` and `[a,b]` include both ends; `EMPTY` is empty or NULL; `before` excludes its day and `after` includes it; `a to b` on dates excludes `b`; `N days` includes today; `last N <units>` runs to the end of the current one; `1 day ago` is yesterday | `filter-expressions` |
| An explore's `from` names the view and the alias; `view_name` names both; a join's `from` names the view | `reference/param-explore-from`, `reference/param-explore-view-name`, `reference/param-explore-join-from` |
| A join is `left_outer` and `many_to_one` unless it says otherwise; `foreign_key` pairs with the joined view's primary key; a join applies only when a query needs it, unless under `always_join` | `reference/param-explore-join-type`, `reference/param-explore-join-relationship`, `reference/param-explore-join-foreign-key`, `reference/param-explore-always-join` |
| Distinct measures take one value per `sql_distinct_key`; `list` holds distinct values; `period_over_period` kinds are `previous`, `difference` and `relative_change` | `reference/param-measure-types`, `period-over-period` |
| `percent_of_total` is over the rows the query returns; `running_total` and `percent_of_previous` follow the sort order | `reference/param-measure-types` |
| A view with no `sql_table_name` and no `derived_table` reads the table of its name | `reference/param-view-sql-table-name` |
| A refinement or `extends` appends a field's `filters`, `link` and `action`, and replaces other lists | `lookml-refinements`, `reusing-code-with-extends` |
| `lkml` 1.3.7 never returns on a `;` outside a string or an expression block | probed; lkml issue 91 |

## Values the docs do not give, as decided for this importer

- `percent_of_total` and `percent_of_previous` are percent values: 77.78, not 0.7778. The docs say a percent format
  "multiplies values by 100, which skews results", and public LookML formats them with a literal `\%`.
- `percent_of_previous` is the measure as a percentage of its previous value: 120 after 100 reads 120.
- `percentile` interpolates linearly, as `PERCENTILE_CONT` does: 75% of 5, 50, 70, 100 is 77.5. The docs describe a
  rule giving 85, which the SQL Looker runs on Postgres, Redshift and Snowflake does not appear to follow.
- `week_start_day` renumbers `day_of_week_index` from the week's first day as 0.
