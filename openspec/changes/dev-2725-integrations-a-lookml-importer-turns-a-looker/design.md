## Context

See proposal.md for the motivation. What shapes the approach:

- **The legacy bar.** Motley's earlier converter (LookML to Cube; `MotleyAI/storyline` commit `ba3c52c8`,
  `backend/storyline/ingest/looker/`, still in `MotleyAI/storyline-wise` under `storyline/rag/looker/`) is about 1,150
  lines over `lkml`, with no tests, fixtures or drop report. It covered: includes with globs, relative and absolute
  paths, `//project` imports and `remote_dependency` as a locally cloned sibling directory; `sql_table_name` and SQL
  derived tables; basic dimension types, `primary_key`, descriptions; a `dimension_group` as one time dimension;
  measures `count`, `count_distinct`, `sum`, `average`; measure filters by equality on same-view dimensions;
  `${TABLE}`, `${field}` and `${view.field}` for directly joined views; one cube per explore, `sql_on` as a single
  equality, explore refinements merged. This importer must cover all of that. The legacy code mapped `sum_distinct`
  and `average_distinct` to plain sum and average; that is wrong and is not copied.
- **Routes weighed and rejected.**
  - dbt's converter (`metricflow-sql` 0.7.0, `metricflow_sql/converters/lookml.py`): it writes MetricFlow v2
    "datasets", which the dbt importer cannot read; it leaves timeframes, tiers, formats, explore filters and inner
    joins in rewritten LookML only; it needs Python 3.12 and `sqlglot>=30.38`; it has no public repository or tests.
  - `unshackle` (LookML to Ossie): its internal model is MetricFlow-v1-shaped, so join type and cardinality,
    derived-table SQL, one view joined twice, multi-condition joins, parameters and formats never reach its output.
  - `lkml2cube`: approximate `count_distinct`, distinct sums as plain sums, measure filters dropped.
  - The Looker API: returns SQL still holding `${}` and Liquid, omits derived-table SQL and `sql_always_where`, and
    needs a live instance.
- **Reference material, never a dependency.** `fabio-looker/node-lookml-parser` (MIT) for include, `extends` and
  refinement merge rules; `unshackle` (Apache-2.0) for its filter-expression grammar, tier and timeframe forms and its
  real open-source fixture projects; DataHub's LookML source for remote project includes. `sidequery/sqlctx` is
  AGPL-3.0: no code is copied from it.
- **Composite datasets** (DEV-2723) are the target of an explore: a `base` composite for left and inner equality
  joins, a `relation` composite for the rest. Their expressions are Mode B only; a member alias may equal its
  composite's name; `{var}` binds in their fields, metrics and filters, with `query_variables` defaults; optional
  `{? … ?}` blocks do not exist there. Read from DEV-2723's branch as merged here on 2026-12-26
  (`docs/concepts/composite-datasets.md`): a composite's own field may not read a to-many member; the SQL catalog
  lists only a composite's own names as columns, so one with none is an empty table, refuses `SELECT *` and is left
  out of a plain Ossie export; `flatten` gives exposed items own names; composites may not contain each other; a
  query with no `population` reading a member's field is an expected failure until DEV-2525.
- **Principles that bind the work:** system §3 items 1, 2, 4, 6, 8, 11, 15; importers §3 item 1 as amended below.
  The spec attaches as `importers/lookml-import`, inside the `importers` group the bucket owns;
  `architecture/index.yaml` does not change.

## Goals / Non-Goals

**Goals:**

- Import a LookML project offline with the behaviour of spec `importers/lookml-import`.
- Cover at least everything the legacy converter covered.
- Keep the resolved project model separate from the dataset writer, so DEV-2743 can add a LookML writer over it.

**Non-Goals:**

- Rewriting the LookML so Looker queries SLayer (DEV-2743).
- The constructs this version drops (DEV-2800): `sql_always_having`, non-portable explore-level SQL, templated
  filters at explore level, `sql_where` joins, geographic dimensions, `access_filter`, structure-changing Liquid,
  bound native derived tables.
- LookML dashboards, the Looker API, rendering Liquid with supplied values.
- An example notebook under `docs/examples/`.

## Decisions

### Approach

**A1. Four steps, three models.** `parse` (files to raw LookML through one adapter over `lkml`), `resolve` (raw
LookML to a resolved project: models, views, explores, fully merged, every reference classified), `convert` (resolved
project to SLayer datasets and a report), `write`. The resolved project is a set of Pydantic models that know nothing
of SLayer datasets; the converter is the only reader that does.

**A2. The `lkml` adapter.** `lkml` returns strings for everything, names repeated keys `filters__all` and
`extends__all`, and by its issue 91 may hang on a lone `;`. The adapter normalises the first two and guards the
third. Nothing else in the package imports `lkml`.

**A3. Resolution order and merge rules.** Constants, then each model's include closure, then refinements in include
order, then `extends`, then references. A refinement and an `extends` merge the same way: a scalar key replaces; a
named child (a dimension, measure, join, set) merges by name, recursively; an unnamed list replaces, except the
parameters Looker documents as additive, which append: a field's `filters`, `link` and `action`; a parameter's
`allowed_value`; a derived table's `bind_filters`, `filters` and `sorts`; a view's and an explore's `extends`; an
explore's `access_filter`, `aggregate_table` and `query`. The rules were checked against Looker's documentation
(`lookml-refinements`, `reusing-code-with-extends`).

**A4. One reference resolver.** Each `${…}` is classified into one of four namespaces before any SQL is written:
`${TABLE}` and physical columns; `${field}` of the same view; `${view.field}` of another view; and
`${view.SQL_TABLE_NAME}`. Physical references then follow `importers/meaning-preservation`. A same-view reference is
written as the field. A reference to another view moves the field to the explore (A7).

**A5. SQL is read and written as sqlglot AST**, in the datasource's dialect, with the shared helpers of
`slayer/importers/` (aggregates, physical readers, column types). Mode B text is produced through `core.syntax`.

**A6. Views.** A dataset `<view>_view`, hidden. Time groups become one field; a reference to a bucket timeframe is
inlined as the expression giving Looker's value for it. Measures go through the shared measure and metric helpers;
a measure's `filters` become a condition inside its aggregate, `agg(CASE WHEN <condition> THEN <value> END)`, the
condition a SLayer expression over the view's fields, so relative dates read SLayer's clock.

**A7. Explores.** For each explore: find the base, order the joins into a tree by the member each condition names,
and choose the composite kind. A join is a `base` member when its condition is a conjunction of equalities between
its own view and one earlier member and its type is left or inner. Any other representable join makes the explore a
`relation` composite. A join naming several earlier members, or forming a cycle, is tried as a `relation` join and
dropped with its dependents if that does not read. Cross-view fields and metrics are written on the composite as
Mode B. `sql_always_where` is written as Mode B, or carried by a hidden `Boolean` field on the one view it reads,
the composite filter being a reference to that field only. Every member that is to-one from the composite's rows is
written with `flatten: {prefix: <alias>_}`; a to-many member is not. The converter saves each composite through the
engine's own save check and turns each refusal of one field or metric into a drop of that item with a report entry,
then saves again.

**A8. Native derived tables** convert after explores, as query-backed datasets whose stage reads the explore's
composite. Where that composite has the derived table's own view as a member, directly or through other derived
tables, the stage reads a hidden composite `<explore>_for_<view>` instead: the explore's composite without every
member that depends on the view. Looker never applies that join inside the derived table's own query, so the two
read the same rows.

**A9. Names.** One allocator hands out every written name in the project's resolved order, so re-import is stable.

**A10. The report** is the shared `ConversionReport` of `slayer/ingest_report.py`, its marking gaining `adapted`.

**A11. Tests.** Hand-written fixture projects, one per scenario group; the meaning-preservation fixture on DuckDB;
and two or three small real open-source LookML projects vendored with their licence files, over which the test pins
the report and asserts nothing raises. A project whose licence does not permit redistribution is not vendored.

### Decisions log

1. A direct offline importer; `lkml` for syntax only. Weighed: going through dbt's converter, `unshackle`,
   `lkml2cube`, or the Looker API (Context). (user)
2. An explore imports as a composite dataset, and this issue waits for DEV-2723. Weighed: stored relationships with
   no explore object; one closed set of datasets per explore; a copied "facade" dataset as the Cube importer wrote
   before DEV-2723. (user: "I want to build a clean design once")
3. A time `dimension_group` is one time field, bucketed at query time. Weighed: one field per declared timeframe
   with Looker's names. (user)
4. Liquid: translate what has an exact SLayer form, drop the rest with a report. Weighed: translating nothing;
   also compiling `{% if %}` selectors into `CASE`. (user)
5. `percent_of_total`, `running_total` and `percent_of_previous` are stored as metrics in their order-free form.
   Weighed: dropping all three; storing `percent_of_total` only. (user)
6. A join Looker applies only when read imports in its query-free form: an inner join as left; a full outer, cross
   or non-equality join as a `relation` composite, joined always. Weighed: dropping such joins unless under
   `always_join`; importing an inner join as `inner`, which silently removes rows from queries that do not read the
   joined view. (user)
7. `architecture/python.importers.arc42.md`, principle 1, replacing its text and keeping its tag, with
   `[enforced: test:tests/test_lookml_adapted_forms.py]` added. (user, approved wording):
   "1. **Importers preserve meaning**: an importer emits a construct only when SLayer reads it with the source's
   meaning, up to SLayer's documented NULL conventions, or in an **adapted form** reported as adapted: the
   **order-free form** of a calculation over the rendered result (its rows read unlimited, in time order), or the
   **query-free form** of a join that applies only when read (joined left where it would restrict rows, its
   unmatched rows reading NULL; joined always where it would add or repeat them); anything else is dropped with a
   report."
8. `architecture/python.importers.arc42.md`, purpose. (user, approved wording): "The importers bucket turns dbt,
   Cube, OSI and LookML semantic-layer definitions into SLayer models and reports what it drops or adapts."
9. `architecture/model.c4`, the importers bucket. (user, approved wording):
   `packages ['slayer.dbt', 'slayer.cube', 'slayer.osi', 'slayer.lookml', 'slayer.ingest_report', 'slayer.importers']`
10. The LookML rewrite is DEV-2743; the resolved model stays separate from the writer. Weighed: including it here;
    leaving it out with no issue. (user)
11. Tests: hand-written fixtures plus two or three real projects. Weighed: hand-written only. (user)
12. An explore keeps its Looker name; every view dataset is hidden and named `<view>_view`; a member's alias is its
    Looker name. Weighed: views keeping their names and explores suffixed. (user)
13. DEV-2723 supports `{var}` in a composite's filters, fields and metrics, and a member alias equal to its
    composite's name; both were requested from here and decided there. Weighed: dropping an explore whose
    always-filter needs a variable. (user)
14. The constructs this version drops are DEV-2800. (user)
15. `sql_always_where` that is not portable and reads one view is carried by a hidden `Boolean` field on that view.
    Weighed: dropping the explore. (default, stated to the user)
16. `access_filter` is reported as security not converted and the explore imports, as the Cube importer does for
    `access_policy`. (default, stated to the user)
17. A variable takes its parameter's name, view-prefixed only on a clash. (default, stated to the user)
18. `lkml` is a core dependency, as `esprima` is for the Cube importer. (default)
19. Several connections need one `--connection` mapping each; an unmapped model is skipped. (default)
20. Another project is read from a local directory; nothing is fetched. (default)
21. Distinct measures aggregate one value per distinct non-NULL key, as a re-aggregation; a key with differing
    values takes one of them, which Looker leaves undefined. (default)
22. `list` imports as `collect`, reported for information: a list where Looker returns a joined string. (default)
23. Every other mapping of the spec. (default)
24. Explore `from` / `view_name` and join `from` precedence, with fixtures for a renamed base, an aliased join and a
    self-join. (codex, finding 1)
25. The join graph is checked against the tree a `base` composite needs. (codex, finding 2)
26. Distinct measures: NULL keys, differing values, fan-out fixtures. (codex, finding 3)
27. Every Looker measure type is named with its mapping or refusal, `percentile_distinct` and
    `period_over_period` included; tests for chains and cycles. (codex, finding 4; `period_over_period` as
    `time_shift` / `change` confirmed by the user)
28. rejected (codex, finding 5): "the order-free form is not meaning-preserving". The user decided it (5) and the
    principle names the form (7); the tests it lists are added. Also rejected from finding 4: a `count_rows` measure
    type, which LookML does not have.
29. An inlined bucket reference honours `week_start_day` and `fiscal_month_offset`; `civil` is set only where
    SLayer accepts it. (codex, finding 6)
30. A composite filter only ever references the hidden field that carries a non-portable condition. (codex,
    finding 7)
31. One reference resolver with four namespaces. (codex, finding 8)
32. The full `fields:` and sets algorithm. (codex, finding 9)
33. The merge rules for refinements and `extends` are written out and fixture-tested. (codex, finding 10)
34. One name allocator; re-import is stable. (codex, finding 11)
35. A missing base drops the explore; a missing member drops it and what hangs off it; nothing half-built is
    written. (codex, finding 12)
36. The per-timeframe and per-interval field table. (codex, finding 13)
37. The shared report model with `adapted`, not the Cube importer's own. (codex, finding 14)
38. A scenario for each case above, asserting query results and report entries; the existing identifier and
    read-only rules named for every embedded SQL fragment. (codex, findings 15 and 16)
39. Every to-one member of an imported explore is flattened under the prefix `<alias>_`, so the explore lists its
    fields as columns in the SQL API and survives a plain Ossie export. Weighed: member paths only, which leaves
    each field one name but shows the explore to SQL clients as an empty table. (user, after DEV-2723 was merged
    here)
40. A field that reads a to-many member, and any field or metric the composite's save rules refuse, is dropped with
    a report entry; the explore imports. Follows DEV-2723's save rule and its Cube importer. (default, stated to the
    user)
41. A native derived table joined back into its own explore reads a hidden copy of the explore's composite without
    the members that depend on it. Weighed: dropping the join, or the derived table; both lose a common Looker
    pattern that has an exact form. (default, stated to the user)
42. Spec scenarios name the explore as `population`, so none depends on DEV-2525. (default, stated to the user)
43. The docs page follows `docs/CLAUDE.md`'s page shape, and the CLI reference is regenerated by
    `scripts/gen_cli_reference.py`. (default, stated to the user)
44. Flat names that would meet a name the composite already has move that member to the prefix `<member>_2_`, and so
    on; member paths never change. (codex, second review, finding 1)
45. Refusals are sorted by what they name: an own field or metric is dropped alone; a member is dropped with what is
    joined from it; anything else leaves the explore not imported. No composite is stored unresolved. (codex, second
    review, finding 2)
46. The hidden composite a self-joined derived table reads drops that view's member, the members joined from it and
    the own items reading them, and keeps every other member, join type and filter. Where a filter or an
    `always_join` member of the explore depends on the view, the derived table is dropped: Looker's own query for it
    would need it. (codex, second review, findings 3 and 4)
47. Scenarios and tasks for a flattened base, a flattened `relation` member, an alias equal to the composite's name
    while flattened, meeting flat names, a refused metric, and the hidden composite's rows. (codex, second review,
    findings 5 to 7)

## Risks / Trade-offs

- [DEV-2723 lands differently from its plan] → task 1.1 checks the composite behaviours this plan relies on before
  any test is written; a difference stops the work and goes to the user.
- [A reduction the engine does not support for a stored metric: a re-aggregation, `partition_by=[]` over a metric
  reference] → probed first (tasks 1.2, 1.3); if the engine lacks it, stop and ask; never narrow a scenario.
- [Looker facts taken from memory: tier labels per `style`, the `percent_of_previous` formula, duration rounding,
  the form of each bucket timeframe] → each is checked against Looker's documentation before its test is written
  (task 1.4); the spec's scenario values are corrected only with the user's approval.
- [An explore with one non-equality join becomes a `relation` composite as a whole, where an ad hoc aggregate over a
  field counts joined rows] → the adapted report entry says so; imported measures are unaffected.
- [`lkml` is lightly maintained] → it sits behind one adapter; its known issues are guarded and tested.
- [Pinned reports of real projects need re-blessing when coverage improves] → accepted: the diff is the review.
