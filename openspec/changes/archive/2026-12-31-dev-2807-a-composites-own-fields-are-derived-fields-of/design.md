## Context

**Symptom.** A relationship keyed on a composite's own field is refused at save, and reading a composite needs a
respeller that pastes own-field text into the query.

**Structural cause.** A query-backed dataset's `fields` are a cache of its final stage's output columns, not a
declaration. From that one gap:

- A composite's reading cannot carry its own fields, so they live as text in three places that must agree by hand:
  `_Respeller.own_field` (queries), `_Reduction.expanded` (filters and metrics) and `own_field_expressions`.
- Two builders disagree about a query-backed dataset's fields: `ir/source_bundle.dataset_from_stage_schema` never
  reads the stored fields; `engine/population/stage_reading._query_backed` trusts them as output columns.
- A field definition is bound before any query-backed dataset is spliced, against peers that exclude them
  (`engine/definitions._bound_portable`), so a field reading one across a relationship stores a binding error and
  the splice-and-retry path never runs (DEV-2386).

**Principles that apply.** `system.arc42.md` §3: 8 (one reader of Mode B: every name translation goes through
`core.syntax`), 11 (fail at save time), 16 (minted names), 17 (errors speak the query's language).
`python.engine.arc42.md` §3: 1 (typed pipeline), 3 (resolution is pure, storage consulted once), 5 (stages compose
only through schemas), 8 (models persist verbatim), 10 (a derived reference behaves as a structural one in every
position). `semantics.arc42.md`: Axiom 3.3 (a dataset's filters are part of its rows), Axiom 17 (a composite is read
as the query it stands for; a member read through it holds the rows its rows reach). No `architecture/` file
changes; any edit found necessary needs the user's approval of the exact text first.

**Probed on `main` at `4fa211016`** (DuckDB and SQLite, composite shop; scripts not in the repo):

- A query-backed dataset saved with a field is refused ("fields are auto-generated and must not be supplied"); one
  stored with a derived field ignores it (`UnknownReferenceError` listing the stage's columns).
- A table field `spent = qb.amount_sum` fails when read ("target 'qb' not in source bundle"); sibling fields and
  unrelated queries run; the same reference written in a query works.
- A portable field `expression` holding `{k}` is refused at save on any dataset, default or not; a dialect entry
  holding it binds from the query's variables over the dataset's defaults.
- A query-backed dataset's dataset-level `filters` decide its rows, across a to-one edge too, and when it is a
  join target. A hand-built reading filtered that way returns 2 of 4 orders, and a member copy restricted through
  it holds 1 of 3 customers.
- A composite's own field holding `{k}` with no default is refused at save (the save's dry run reads it); its own
  metric and filter holding one save.
- Under a composite population a bare own field `plan` returns the key `plan` with no warning; a bare key part `id`
  returns `customer.id` with the 3.0 deprecation warning, as on any dataset.

## Goals / Non-Goals

**Goals:**

- One definition of a query-backed dataset's fields, shared by save, planning, population inference and every
  surface: output columns plus declared derived fields.
- A composite's reading that is an ordinary query-backed dataset in every part: stages, fields, filters, metrics,
  relationships.
- Delete the composite-only text machinery and `SlayerQuery.definition_variables`.
- Close DEV-2386.

**Non-Goals:**

- Supplying or annotating a query-backed dataset's output columns (decision 5).
- Any stored-format, payload-version or schema-version change (decision 8).
- Preserving the emitted SQL of a filtered composite; its values are preserved (decision 4).

## Decisions

### Approach

**A1. One definition of a query-backed dataset's fields.** A stored field of a query-backed dataset with an
expression is a declaration; one without is a generated output column. One function builds the dataset a
query-backed dataset is read as, used by planning and by population inference: the final stage's output columns,
then the declarations. `SlayerDataset.awaits_fields` means "holds no generated column yet". Declared fields are
resolved by the resolver every dataset uses (`engine/definitions.resolved_dataset`), the stage's columns being the
source columns, in each reading context, as a table dataset's are.

**A2. Save.** `_save_dataset` keeps the declarations as written, regenerates the output columns, and runs on the
result the save-time checks a table dataset gets: derived-field validation, form and portability checks,
relationship keys. A supplied field with no expression is refused as today. Edit and re-save paths keep
declarations and regenerate output columns.

**A3. A field definition is a read.** A field whose definition reaches a query-backed dataset is bound after that
dataset is spliced. Reading such a field demands the splice exactly as a query-written reference to the dataset
does; "not spliced yet" is never stored as the field's binding error. Cycles through definitions and stages are
detected where stage cycles are.

**A4. Variables.** A portable expression keeps its placeholders through translation to its native form and binds
where a field's dialect text binds, per reading context: query layers, stage variables, then the declaring
dataset's defaults. A query-backed dataset's declared fields take the same path its saved metrics take.
`SlayerQuery.definition_variables` and its readers in `bundle_builder.py`, `plan.py` and `query_engine.py` are
deleted.

**A5. The reading is an ordinary query-backed dataset.**

- `source_queries`: the row stages, with no composite filter in them. An `inner` member's restriction stays in the
  row stage: it defines the rows and reads no own field.
- `fields`: the row columns, then each own and flattened field as a declared field carrying the type, label,
  description, format and `hidden` flag `Resolution` gives it.
- `filters`: the composite's filters. `metrics`: its own metrics.
- One function translates a composite's text (own field, filter, metric) into the reading's namespace through
  `core.syntax`: a row column to a bare name, another own field to `<reading>.<field>`, a member alias to the
  reading's edge for it.
- A field that reads only the rows reads row-stage columns. In a `base` composite, every base field such a field
  reads is projected onto the row stage under a minted name.
- Own fields and filters read a member's unrestricted rows. A restricted reading of a member exists only where a
  restriction applies (composite filters, an `inner` member, a `complete` member, a computed key); otherwise
  `C.<alias>` and the own fields share one reading of the member.

**A6. The respeller becomes a boundary check.** `_Respeller` changes no entry: it raises `CompositeBoundaryError`
or `UnresolvedCompositeError`, or passes. `respelled()` is renamed for what it does, with `trmv:rename-move`. No
`Written` is attached for a composite; `core/written.py` stays for concept queries.

**A7. Row columns stay `Resolution`'s.** `Resolution.columns` gains the fields that read only the rows;
`check_relationship`, `target_columns` and the `base` join check judge by it. There is no second definition.

**A8. Readers of `fields`.** Each reader of a query-backed dataset's `fields` is checked against A1: Ossie
rendering and export, the search index, type refinement, schema drift, `inspect`, the SQL catalog, GraphQL, key
determination (`_refuse_undetermined_keys`), and `stage_reading`. Schema drift and type refinement treat only
generated columns as output columns.

### Decisions log

1. Sequencing against DEV-2723: settled by its merge (PR #848, 2026-12-27); `origin/main` is merged into this
   branch. (user)
2. DEV-2386's remaining failure is fixed here and this change closes it. Weighed: its own PR first, which would
   design the binding-order fix without the query-backed-field case in view. (user)
3. Every dataset's portable field expression binds `{var}` by the saved-metric rule. Two composites defaulting one
   variable differently each keep their own default, and
   `tests/test_composite_model.py::test_two_composites_defaulting_a_variable_differently_leave_it_undefined` is
   aligned. Weighed: query-backed datasets only, which splits one kind of field by source mode. (user)
4. A composite's filters are its reading's dataset filters, and own fields read each member's unrestricted rows.
   Weighed: filters keeping text expansion, which leaves an own field two definitions and keeps code the issue
   deletes. Cost: in a composite that restricts a member, a query reading an own field over it and the member itself
   reads its table twice. (default)
5. Only fields with an expression may be supplied on a query-backed dataset. Weighed: full table parity, where a
   supplied reader annotates an output column; not asked for, and a re-saved cache would read as declarations.
   (default)
6. A bare name in a query-backed field reads an output column, and a declared field may take an output column's
   name, as `models/field-expressions` rules for a table. (default)
7. A field that reads only the composite's rows is a column of them; a `base` composite's base fields count as its
   rows. This makes `id = orders.id` a key by the ordinary rule. (default, from the issue's acceptance)
8. No payload or schema version change: declared fields are Ossie core `fields`, whose shape is unchanged.
   (default)
9. No new capability and no arc42 edit; requirements land in existing `models` and `queries` specs, so
   `architecture/index.yaml` is unchanged. (default)
10. `respelled()` is renamed to what it now does, by `trmv:rename-move`. (default)
11. A composite's own field holding a `{var}` with no default saves, as its metrics and filters do; it was refused
    because the save's dry run read it. Follows from decision 3. (user)
12. A bare own field under a composite population follows the bare-name rule: key `customer.plan`, with the
    deprecation warning. It returned the key `plan` silently, an effect of the respeller. (user)
13. Composite filters stay dataset-level filters for every row definition; unchanged-result tests cover filtered
    `key`, `shared`, `base` and `relation` composites, with unbound shared relationships, `inner` and `complete`
    members, computed keys, nullable grouped grains and time axes. Rejected: keeping per-member stage predicates
    where bindings differ, which keeps the expansion. (codex, finding 1: tests folded; suggested change rejected)
14. Every base field an own field reads is projected onto the row stage under a minted, collision-safe name (A5).
    (codex, finding 2)
15. A query-backed dataset's declared fields are resolved and variable-bound per reading context, the path its
    saved metrics take (A1, A4); tests through a direct read, a relationship, a second definition and two
    conflicting defaults. (codex, finding 3)
16. Generated columns and declarations are told apart by the expression (A1); `awaits_fields`, cache population
    and re-save follow it. (codex, finding 4)
17. "Saving a query-backed model requires every variable" is unchanged: it covers placeholders the stages read. A
    save-time scenario states that a declared field's placeholder is not one. (codex, finding 5)
18. DEV-2386's rule is A3: bound after the splice, demanded like a query-written reference; tests for direct,
    second-definition, read-twice, stored and unplannable-target cases, and the cycle. (codex, finding 6)
19. The readers of `fields` are listed in A8, each with a test, reload included. (codex, finding 7)
20. Result keys are pinned per spelling: qualified, aliased, order-only, joined-relation alias, a path through a
    relationship, and bare. `Written` is not kept for composites. (codex, finding 8)

## Risks / Trade-offs

- [A4's mechanism is read from the code, not run: that a placeholder survives portable-to-native translation and
  the dialect-text binder binds it per stage] → write the variable tests first; if the translation cannot carry a
  placeholder, stop and ask.
- [A `relation` composite's filters as dataset filters over joined-relation aliases are not probed] → its
  unchanged-result test (decision 13) runs before the rewriters are deleted; if it cannot hold, stop and ask.
- [`shared` composites: a filter over the stacked rows is reasoned, not shown, to equal the per-member filter with
  NULL for an unbound relationship] → same gate.
- [Presto, Trino and ClickHouse: filters move from stage level to dataset level; DEV-2804 fixed dataset filters
  across a to-many hop there, but the composite suite has not run with the new shape] → run
  `tests/integration/test_integration_composites.py` on those engines before pushing.
- [The filter cycle that forces "own fields read unrestricted rows" is expected from the cycle check in
  `engine/field_dependency.py`, not reproduced] → if no cycle arises, the rule still holds and costs nothing more.
- [A second read of a member's table in restricted composites (decision 4)] → accepted.
- [Stored query-backed datasets whose generated columns carry an expression would read as declarations] → none is
  written today (`_dataset_field_of` builds none); check the format-freeze corpus and migration fixtures in the
  tests stage; if one exists, stop and ask.
- [A spec scenario the engine cannot deliver, or a gap outside this change] → goes to the user; never dropped,
  narrowed or marked xfail unasked.
