# Importing Cube definitions

SLayer can import [Cube](https://cube.dev) (Cube.js / Cube.dev) data models —
cubes and views, in **YAML or JavaScript** — and convert them to SLayer datasets.
The conversion works offline (data types then come from Cube's declared dimension /
measure types) and types from the live schema when `--datasource` resolves. Everything that
can't be mapped cleanly is captured in a structured JSON report rather than
silently dropped.

## Quick start

```bash
slayer import-cube ./cube_project --datasource my_postgres --storage ./slayer_data
```

This recursively reads every `.yml`/`.yaml` **and `.js`** file under the path
(skipping `node_modules` / `target`), extracts `cubes:` / `views:` (YAML) and
`cube('Name', {...})` / `view(...)` calls (JavaScript), writes SLayer dataset files
to the storage directory, and writes `cube_import_report.json` next to it.

`--datasource` is just the SLayer datasource name to file the datasets under — it
does not need to exist or be reachable. After importing, run `slayer ingest`
against a live connection to profile sample values and refine numeric types.

> **Worked example.** [From Cube to SLayer](../examples/17_cube_import/cube_import.md)
> imports a small jaffle-shop project end-to-end — YAML cubes, a view, and a JS
> `FILTER_PARAMS` cube — and queries the result. Its
> [notebook](../examples/17_cube_import/cube_import_nb.ipynb) runs the whole flow
> offline against a deterministic DuckDB.

## What gets converted

### Cubes → datasets

Each cube becomes one `SlayerDataset` whose `source` is the cube's `sql_table` (or `sql`).

| Cube | SLayer |
|------|--------|
| `name` | `name` |
| `sql_table` / `sql` | `source`: the table, or the query (with `{CUBE}`/`{member}` refs translated) |
| `description` | `description` |
| `public: false` | `hidden: true` |
| `meta` (incl. `ai_context`) | `meta` |
| `title` | `meta.cube_title` |

### Measures → fields + metrics

Cube bakes the aggregation into each measure; SLayer separates the row-level
expression (a `DatasetField`) from the named aggregation (a `DatasetMetric`).

```yaml
# Cube
measures:
  - { name: total_revenue, type: sum, sql: "{CUBE}.amount" }
# SLayer
fields:
  - { name: amount, datatype: Float }
metrics:
  - { name: total_revenue, expression: "sum(amount)" }
```

- `count` with no `sql` → `count(*)`; `count_distinct_approx` stays `count_distinct_approx`.
- Conditional `filters:` become a `CASE WHEN` on the `filter` of a hidden `<measure>_col` field, shared by
  measures with the same expression, filter and type.
- A finite trailing `rolling_window` becomes a windowed aggregation
  (`sum(amount, window='30d')`).
- Calculated measures (`type: number/string/time/boolean`) referencing other
  measures become a `DatasetMetric` expression (`{revenue} / {count}` → `revenue / count`).
- A calculated measure with SQL aggregates (`SUM({CUBE}.amount) FILTER (WHERE {CUBE}.status = 'paid') / COUNT(*)`)
  is translated: a bare operand aggregates its field, any other operand and a `FILTER` go to a hidden field
  holding Cube's SQL, and a window function, an undeclared member or an operand reading another cube drops
  the measure with a report. `SUM`/`AVG(DISTINCT x)` become `sum_distinct` / `avg_distinct`, `MIN`/`MAX(DISTINCT x)`
  `min` / `max`, `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)` `percentile_disc(x, p=p)` and `APPROX_PERCENTILE(x, p)`
  `percentile_approx(x, p=p)`; a DISTINCT over several values or in another aggregate is dropped with a report.
- `format` maps to `NumberFormat` (`percent`, `currency`, `number`).

### Dimensions → fields

`string`→`String`, `number`→`Float`, `boolean`→`Boolean`, `time`→`DateTime`.
A `primary_key: true` dimension becomes a member of the dataset's `primary_key`. A `case:` dimension becomes a `CASE WHEN`
field.

`{CUBE}.x` always reads the physical column `x`, `{customers}.x` reads the physical column `x` of the joined cube
`customers` (a cube that is not joined drops the member with a report), and `{orders.member}` inside cube `orders`
means `{member}`, written into the field as the path `orders.member`. A member's SQL becomes the field's entry for
the datasource's dialect (one column becomes the `expression` shorthand), so it reads the physical columns whatever
members the cube declares (`status: UPPER({CUBE}.status)` upper-cases the physical `status`). A measure, join key or
other cube's reference that needs a physical column no member reads bare gets one hidden field reading it, named
`<column>_raw` (`_raw_2`, … when taken). An unquoted reserved word (`{CUBE}.from`; write `{CUBE}."from"`) is dropped
with a report.

Field types come from the live datasource when `--datasource` resolves (a list column as a list of its element
type), else from an explicit dimension `type` or the measure's aggregation; an aggregation SLayer refuses over a
list, or a `min`/`max` over a field nothing types, drops the measure with a report, and an offline import notes
that types were not checked against the database.

Unquoted names in a cube's SQL (`sql_table`, `sql`, member, join and `FILTER_PARAMS` SQL) are read as the datasource's
database reads them, so on Postgres, Redshift, Snowflake and Oracle `Sales.OrderItems` and `{CUBE}.OrderAmount` are
stored as `sales.orderitems` and `orderamount` (quoted names, string literals and comments are kept as written), and an
import whose datasource is not configured is refused when its SQL holds an unquoted name with an upper-case letter.

### Joins → relationships

A join's ON clause (`{CUBE}.customer_id = {customers.id}`) becomes
`from_columns` / `to_columns` naming the fields that read each side (a `{cube}.col` operand reads the physical column, through a hidden field when no member reads it; a `{cube.member}` operand names that member, which must read one column bare with no filter). Composite
(`AND`-joined) keys are supported. All relationships emit as `LEFT`. When a Cube schema
declares both directions of one relationship (`orders belongs_to customers` and
`customers has_many orders` over the same columns), the importer keeps a single
edge — the to-one declaration — since SLayer traverses every relationship
[in both directions](../concepts/datasets.md#bidirectional-traversal);
contradicting declarations import as two edges and surface as an ambiguous hop.

### Segments → boolean fields

Each segment becomes a boolean field carrying the predicate, so it stays
filterable (`orders.completed = true`) and group-able.

### Views → facade datasets

A Cube view (which owns no table) becomes a thin dataset anchored on its
`join_path` root cube: included dimensions become derived fields
(`sql: "customers.name"`), and included measures become local or cross-dataset
`DatasetMetric`s that reference the measure's **underlying field** — a joined
measure `revenue` with `sql: {CUBE}.amount` becomes `sum(customers.amount)`, not
`sum(customers.revenue)`. `prefix: true` prepends the cube name, and
`default_filters` become dataset filters.

### `extends`

Cube inheritance is **flattened** at import time — a child inherits the parent's
members (child wins on conflicts), and abstract bases (`public: false`) are
emitted as hidden datasets.

### JavaScript configs

`cube('Name', { ... })` and `view('Name', { ... })` calls in `.js` files are
parsed (via a pure-Python ESTree parser) into the same shapes as the YAML path,
so every mapping above applies equally. Supported: template-literal strings
(`` `...` ``) including `${CUBE}` / `${member}` / `${a.b}` refs, object and array
literals, `//` and `/* */` comments, `module.exports =` / `export default`
wrappers, `import` / `export` (ES-module) configs, and multiple cubes per file.
Member keys are accepted in either `camelCase` (`primaryKey`) or `snake_case`
(`primary_key`); `meta` is preserved verbatim.

Anything **dynamic** — a helper call (`sql: buildSql()`), a spread (`...base`), a
bare identifier reference (`sql: someConst`), or a computed key — can't be
resolved offline. The affected member is skipped with a report issue and the rest
of the cube still converts (one bad dimension does not sink the dataset). The parser
targets ES2017; a config using newer syntax is reported rather than crashing. One
Stage-1 gap: a JS **view** whose `join_path` is written as a bare cube identifier
(`join_path: Orders`) rather than a string is skipped — write it as a string
(`join_path: 'Orders'`) for now.

### FILTER_PARAMS pushdowns

Cube's `FILTER_PARAMS.<cube>.<member>.filter(...)` renders a member's filter when
the caller supplies one, else the neutral `1 = 1`. SLayer represents this with
[`{variable}` substitution](../concepts/datasets.md#variables-in-dataset-sql):

- **String form** `.filter('col')` → an optional block `{? col IN ({member}) ?}`
  — the caller passes a list (`{"brand": ["Acme", "Zeta"]}`), a bare scalar
  (`{"brand": "Acme"}`, normalized to a one-element list — see below), or omits
  it and the block collapses to `(1=1)`.
- **Arrow form** `.filter((from, to) => ...)` → the body is emitted with `from` /
  `to` spliced as the pre-quoted variables `{<member>_from}` / `{<member>_to}`.
  A bare-param body used in a scalar position (`...filter((from,to)=>from)::TIMESTAMP`)
  is handled too.

#### Scalars are accepted for the string form

The general [`{variable}` rule](../concepts/datasets.md#variables-in-dataset-sql) puts
quoting on whoever writes the template — a scalar string substitutes *unquoted*,
which is what makes `amount >= {floor}` and `'{d}'::TIMESTAMP` both expressible.
That rule assumes an author who can see the SQL position, and the importer's
`col IN ({member})` template has none: the parentheses are generated, so the
caller has nowhere to put the quotes and a bare `"Acme"` would otherwise render
`IN (Acme)` — a column reference that parses cleanly and then fails at the
database.

So the importer marks each string-form variable `list_valued` in
`meta.cube_variables`, and the engine wraps a scalar into a one-element list
before substituting. An entry counts as a declaration only when it carries a
string `member` (the shape the importer always writes), so unrelated `meta`
that happens to reuse the `cube_variables` key is never mistaken for generated
SQL. In `IN (...)` position a scalar and a one-element list mean
the same thing, so `{"brand": "Acme"}` and `{"brand": ["Acme"]}` are equivalent.
This applies **only** to variables a dataset declares that way — hand-written
dataset SQL keeps the author-written-quotes convention unchanged. An **empty list**
still raises (`IN ()` is invalid SQL); to mean "no filter", omit the variable and
let the block collapse.

Whether a pushdown is **required** (bare `{var}`, omitting it raises a clear error)
or **optional** (wrapped in a block) is decided by the referenced member's
`meta.required`: a truthy value ⇒ required. Pass `--ignore-required-meta` to emit
every pushdown as optional (literal Cube semantics) instead. Each emitted variable
is listed in the report (`filter_params_variable`), and the dataset stashes the
member/required/kind/description of each variable under `meta.cube_variables`.

Two pushdown shapes are representable in Stage 1: the **string form** (set
membership — `IN` / equals) and the **arrow form** (a date range built from the
`from` / `to` bounds, as above). Cube's other per-operator filter helpers
(`contains`, `gt`, `startsWith`, …) are not represented as their own forms. A
cross-cube reference, an unknown member, a generated-name collision, or an
arrow form in a YAML (non-JS) config is reported as `filter_params_unsupported`
and drops the cube.

## What does not map (reported)

These are recorded in `cube_import_report.json` and, where useful, preserved
under `meta.cube_unmapped.<feature>`:

- Caching / infra: `pre_aggregations`, `refresh_key`, `calendar`, `sql_alias`.
- Presentation: `hierarchies`, `drill_members`, folders, dimension `links`/`order`.
- Security: `access_policy`.
- No SLayer equivalent: `geo` dimensions, `sub_query` dimensions, custom
  `granularities`, per-cube `data_source`.
- Non-equality / non-column join ON clauses (the join is dropped).
- Files or members using Jinja templating (`{{ }}` / `{% %}`) — skipped, since
  conversion is offline and does not render templates.

### Tesseract features (deferred)

Features that require the Tesseract SQL planner — `switch` dimensions,
`number_agg` measures, `case` measures, and the measure `filter` grain control —
have no clean SLayer mapping yet and are reported as `deferred_stage2`. The
cube's other members still convert.

## The report

`CubeConversionResult` carries the emitted `datasets` and a `CubeConversionReport`
of categorized issues (each with a category, severity, the owning cube/view/member,
a message, and the raw Cube fragment when useful). The CLI always writes it to
`cube_import_report.json` (override with `--report PATH`) and prints a summary
grouped by severity.

## CLI reference

```text
slayer import-cube <cube_project_path> [options]

Arguments:
  cube_project_path     Path to the Cube project (or its model directory)

Options:
  --datasource NAME     SLayer datasource name for the imported datasets (required)
  --storage PATH        Storage directory / .db file (default: platform path)
  --report PATH         JSON report path (default: <storage>/cube_import_report.json)
  --include-hidden      Also print hidden (public: false) datasets in the summary
  --ignore-required-meta  Emit every FILTER_PARAMS pushdown as optional (ignore
                          member meta.required)
```
