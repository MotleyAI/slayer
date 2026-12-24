Standing conditions for every stage:

- A spec scenario the engine cannot deliver, or one that shows a gap outside this change, goes to the user. It is
  never dropped, narrowed or marked xfail unasked (design.md, Risks).
- `architecture/semantics.arc42.md` is edited only with the wording of design.md decisions 5 and 14, verbatim. Any
  other edit of an `architecture/` file, a new arrow in `model.c4` included, needs the user's approval of the exact
  text first.
- Expected values in specs come from the composite shop of `specs/models/composite-datasets/spec.md`. Build it once as
  a shared fixture (`tests/_composite_shop.py`, SQLite and DuckDB), with the three composites as helpers.
- The rewrite never emits a dimension alias of the form `<dataset>_<field>` (DEV-2783 drops it).
- Probe scripts that showed each reduction running are described in design.md, Context. They are not in the repo.

## 1. Failing tests

- [x] 1.1 `tests/_composite_shop.py`: the shop tables, datasets and the composites `customer`, `sales`, `order_desk`
  as dataset definitions. Verify the plain datasets load and query on SQLite and DuckDB.
- [x] 1.2 `tests/test_composite_model.py` (specs `models/composite-datasets` › A dataset has exactly one of three
  source modes, the four "A composite by …" requirements, Members expose…, A composite's keys…): construction and
  refusals. Verify each fails on `main` with an unknown-key or missing-mode error.
- [x] 1.3 `tests/test_composite_save_rules.py` (› A composite that every read would fail is refused when saved): one
  case per listed problem, and the several-problems case. Verify they fail.
- [x] 1.4 `tests/test_composite_datasets.py` (specs `queries/composite-datasets`: names, key rows, shared rows, base
  rows, relation, member rows reached, filters, rows never depend on what is read, used as any dataset): every
  scenario with its stated rows, on SQLite and DuckDB. This is the file Axiom 17 names. Verify they fail.
- [x] 1.5 `tests/test_composite_boundary.py` (› A composite is a boundary): the four scenarios, plus no leak through
  `recommend_population`, search results and the SQL catalog. Verify they fail.
- [x] 1.6 `tests/test_composite_time_axis.py` (specs `queries/time-spine` › A composite assigns its members' axes):
  the five scenarios. This is the file Axiom 15 names. Verify they fail.
- [x] 1.7 `tests/test_law_composites_are_ordinary.py`: no module after the rewrite reads `.composite`, over the
  downstream list of `tests/test_law_concept_queries_are_ordinary.py` plus `slayer/sql/generator.py`, type inference
  and profiling; and a dry run of each shop composite returns SQL. Verify it fails.
- [x] 1.8 `tests/test_composite_stays_valid.py` (› Stored composites stay valid): delete, removed field, collision
  from a new field, a document written composite-first, drift. Verify they fail.
- [x] 1.9 `tests/test_composite_access.py` (› A composite is hidden with anything it reads): hidden member, nested
  hidden member, row policy on a member. Verify they fail.
- [x] 1.10 `tests/test_composite_storage.py` (› A composite is stored as written; specs `importers/osi-export` › A
  composite dataset exports…): file and document round trips, the hand-edited core, export with and without
  extensions. Verify they fail.
- [x] 1.11 `tests/test_composite_interfaces.py` (› Every dataset interface takes and shows a composite): MCP, REST,
  CLI and client create; `inspect`, `datasets_summary`, search, catalog and GraphQL output. Verify they fail.
- [x] 1.12 `tests/test_composite_data_checks.py` (› A complete member is checked against the data, › Drift reports a
  composite as a dependent). Verify they fail.
- [x] 1.13 Cube views (specs `importers/cube-import`): new cases in `tests/test_cube_views.py`,
  `tests/test_cube_parser.py` and `tests/test_cube_js_parser.py` for every scenario of the five ADDED requirements.
  Verify they fail.
- [x] 1.14 Align the tests that pin the copied-facade output of a Cube view (design.md decision 40, approved by the
  user). Values a view returns stay as asserted; only shape assertions change:
  - `tests/test_cube_views.py`:
    - `test_view_facade_model_basic_shape`, `test_view_root_dimension_is_local_derived_column`,
      `test_view_prefixed_joined_dimension_references_joined_column`,
      `test_view_root_measure_carries_underlying_column`,
      `test_view_joined_measure_is_cross_model_underlying_column_ref`, `test_view_count_measure_maps_to_star_count`,
      `test_view_reexport_keeps_rolling_window`, `test_view_on_sql_backed_root_mirrors_sql_source`,
      `test_view_facade_declares_the_join_key`: assert the composite's base, members, joins and by-reference names.
    - `test_view_default_filters_become_model_filters`, `test_view_default_filter_escapes_single_quotes`: assert the
      composite's filters.
    - `test_view_excludes_drops_member`, `test_view_includes_star_takes_all_members`,
      `test_view_star_skips_private_member`: assert the member's exposure lists.
    - `test_view_calc_measure_reexport_reported`: assert the imported measure, not a report.
    - `test_view_object_form_includes_reports_override`: assert the converted overrides, not a report.
    - `test_view_disconnected_members_reported`: a cube more than one hop away is a member; only a cube with no join
      path is reported.
    - `test_view_fanout_risk_reported`: assert no fan-out warning and the count over the member's rows once.
    - Unchanged: folders, `extends`, an include entry without a name, a view dropped when its root did not import.
  - `tests/test_cube_import_example.py`: `test_view_is_clean_facade` reads the composite's resolved names.
  - `tests/test_cube_smoke.py`: `test_view_cross_model_measure_resolves_to_underlying_column` asserts the value
    through the composite.
  - `tests/test_cube_report.py`: no change expected.
  Any other test found pinning the facade goes to the user before it is edited.
- [x] 1.15 Add the composite models to the payload tables of
  `tests/test_law_dataset_objects_validate_assignment.py` and to any law test that enumerates dataset source modes
  (`tests/test_law_stage_dataset_parity.py`, `tests/test_law_load_never_writes.py`). Verify the law tests fail only
  for the missing models.
- [x] 1.16 Composite reading scenarios on the Tier-1 integration suites, beside the existing cross-database cases
  (marked `integration`). Verify they are collected and skip without their databases.

## 2. Architecture

- [x] 2.1 `architecture/semantics.arc42.md`: Axiom 15's second sentence and tag, and Axiom 17, exactly as design.md
  decisions 5 and 14 quote them. Verify `la-arch-check` passes its status-tag check.
- [x] 2.2 After the code lands, run `la-arch-check` and `npx -y likec4@1.47.0 validate architecture`. Verify both
  pass with no model change; if a new arrow is reported, stop and ask.

## 3. The model

- [x] 3.1 `slayer/core`: the composite models (the composite, its member, shared relationship, base join and
  exposure entries), Pydantic, refusing unknown keys and validating assignment. Verify 1.2 and 1.15 pass.
- [x] 3.2 `SlayerDataset.composite` as the third exclusive source mode; `data_source` required. Verify the source-mode
  cases of 1.2 pass and no existing model test changes.
- [x] 3.3 Typed errors: the boundary error and the unresolved-composite error, as `SlayerError` subclasses. Verify
  their messages in 1.5 and 1.8.
- [x] 3.4 Write a composite's dataset payload as `SLAYER` payload version 5, the first version that reads
  `source.composite`. Every other payload stays version 4 and the dataset schema version is left as it is; no stored
  migration. Verify that `tests/test_law_load_never_writes.py`, the format-freeze corpus tests and the version cases
  in `tests/test_composite_storage.py` pass.

## 4. One tuple-union builder

- [x] 4.1 Move `Node`, `_Edge`, `_Names` and the stage, union, reach and edge helpers from
  `slayer/ontology/rewrite.py` to a new `slayer/core` module (use the rename-move procedure); the concept rewrite
  imports them. Verify the concept-query tests pass unchanged.

## 5. The rewrite

- [x] 5.1 Resolve a composite: members, bindings, exposure lists against the members, own fields and metrics, name
  collisions, containment cycles. One resolver, used by save, `inspect`, search, the catalog and the rewrite (design
  A4). Verify the resolved names in 1.11.
- [x] 5.2 Entry point beside the concept rewrite, including the single-query path and stored datasets read through
  the bundle hook (design A1). Verify 1.7's dry-run cases reach the rewrite.
- [x] 5.3 `key`: key stages, union, wrapper, the complete member, member readings and their relationships. Verify the
  key scenarios of 1.4.
- [x] 5.4 `shared`: the stacked row stage, shared values and targets, member readings one-to-one. Verify the shared
  scenarios of 1.4.
- [x] 5.5 `base`: the base row stage and the composite's own joins, `inner` as the matched filter. Verify the base
  scenarios of 1.4.
- [x] 5.6 `relation`: the joined relation as population, aliases addressed through the composite. Verify the
  relation scenarios of 1.4.
- [x] 5.7 Reference respelling and the boundary (design A3). Verify 1.5.
- [x] 5.8 Filters inside the row stage; a member's reached rows. Verify the filter and member-row scenarios of 1.4.
- [x] 5.9 A composite as a relationship target, a member, a shared relationship's target and a joined-relation
  operand. Verify those scenarios of 1.4.
- [x] 5.10 The assigned axis on a member reading (design A2). Verify 1.6.
- [x] 5.11 Sites that assume a table or saved stages learn the third mode or are shown never to see one: the bundle
  builder, population inference's stored-dataset reading, `dataset_reads`, the SLayer SQL catalog, row-supply
  pinning, legacy reference handling. Verify 1.7 and the SLayer SQL scenario of 1.4.
- [ ] 5.12 The no-population member scenarios (decision 44) as strict expected failures pointing at DEV-2525.
  Verify they fail as expected, and that the named-population forms pass.
- [ ] 5.13 A member read through a composite is no population candidate and no unaided route hop (decision 45).
  Verify "Only the composite is a candidate" and "A member adds no route".

## 6. Saving, staying valid, access

- [x] 6.1 Engine save: the refusals of the save rule, the unproven-hop warning. Verify 1.3.
- [x] 6.2 Dependents guard for composites on save, edit and delete of a member, judged on the end state of a batch;
  database-following changes warn and leave the composite unresolved. Verify 1.8.
- [x] 6.3 `datasets_read_by` follows members and shared-relationship targets; a composite is no placeholder. Verify
  1.9.
- [x] 6.4 The CLI path that saves through storage directly validates a composite as the engine does. Verify the CLI
  case of 1.11.
- [ ] 6.5 One definition of a composite's row columns; relationship keys on and onto a composite checked at save
  against it (decision 46). Verify "A relationship keyed on a member's field", "A relationship declared on a
  composite", and "A relationship onto a key composite" saved through the engine.

## 7. Storage and export

- [x] 7.1 Document mapping and the `SLAYER` entry: write, read, precedence of a hand-edited core; the core `source`
  the composite's name, as a query-backed dataset's is. Verify the storage cases of 1.10.
- [x] 7.2 `export-osi` with and without extensions, and its report lines. Verify the export cases of 1.10.
- [ ] 7.3 A composite's SQL through the query-backed expansion; the save's dry run; the exporter's composite rule;
  a composite with no fields of its own; the star refusal (decisions 47 and 48). Verify the osi-export scenarios and
  "A star over a composite with no fields of its own".

## 8. Data checks

- [x] 8.1 `validate_datasets`: the complete-member finding, report only. Verify 1.12.
- [x] 8.2 Schema drift: a composite as a broken dependent. Verify 1.12.

## 9. Interfaces

- [x] 9.1 MCP `create_dataset` and `edit_dataset`, REST and the client accept `composite`. Verify 1.11.
- [x] 9.2 `inspect` and `datasets_summary` rendering; search text; the SQL catalog, BI facade and GraphQL listing;
  `recommend_population`. Verify 1.11 and the leak cases of 1.5.
- [ ] 9.3 A query input's unknown-key error lists the keys it takes, for every query input, the recursive joined
  relation included. Verify with one structural test over every query input.

## 10. Cube importer

- [x] 10.1 Parse view `dimensions` (with `shared`), `measures`, `dimension_remap` and join `alias`, in YAML and
  JavaScript. Verify the parser cases of 1.13.
- [x] 10.2 Convert views by design A8; remove the facade conversion. Verify 1.13 and 1.14.
- [x] 10.3 Report categories for the constructs that do not import. Verify the reported cases of 1.13.

## 11. Docs

- [ ] 11.1 `docs/concepts/composite-datasets.md`, linked in `zensical.toml` after "Datasets". Verify the docs build
  and `tests/test_doc_examples.py` passes.
- [ ] 11.2 `docs/concepts/datasets.md` (three source modes; the schema version, which says 19 where the code says
  36), `docs/concepts/time.md` (the assigned axis), `docs/concepts/terminology.md` (entity, constellation, explore,
  view), `docs/cube/cube_import.md` (views), `docs/osi/osi_export.md`. Verify no page still says "two" source modes.
- [ ] 11.3 `docs/reference/mcp.md`, `rest-api.md`, `python-client.md`, `cli.md`; the MCP help memory
  `slayer/memories/help_content/01_datasets.md`. Verify the help-content tests pass.

## 12. Gates

- [ ] 12.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` against the baseline, `la-arch-check`,
  and the affected tests. Verify all pass.
