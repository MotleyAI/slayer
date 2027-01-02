## Context

See proposal.md › Why for the symptom.

**Structural cause.** "This field is the column itself" has two definitions. Storage collapses an own-name
expression to no expression on load, for every dataset (`storage/document_mapping.named_as_unset`,
`storage/semantic_models._field`). The engine tells a query-backed dataset's generated columns from its declarations
by the expression alone (`SlayerDataset.declared_fields`), so the same field is a derived field before its first
load and a generated column after it.

**Principles that apply.** `system.arc42.md` §3: 11 (fail at save time), 17 (errors name fields as written).
`python.engine.arc42.md` §3: 5 (stages compose only through schemas), 8 (models persist verbatim: the own-column
form is the one spelling storage already rewrites). No `architecture/` file changes; any edit found necessary needs
the user's approval of the exact text first.

**Probed on `f9d54794`** (DuckDB; scripts not in the repo), a dataset backed by
`SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c`:

- Declaring `month = month` with `meta` stores `month` with no expression and the `meta`, typed `String` (the column
  is a `Date`), without the description and label it inherits, last in the field list, and the dataset with no key.
  Declaring a key over it is refused: "a declared field takes member 'month''s name".
- Saving the loaded dataset's declared fields again, as `mcp/server.py` does on every edit, drops the `meta`,
  `hidden` and `filter` of such a field and brings the key back.
- `engine.save_dataset` of a loaded query-backed dataset is refused for its generated columns; the doors strip them.
- `month = "month"` and `month = MONTH` are stored with their expression as written.
- `_dataset_field_of` (`ir/source_bundle.py`) sets on a generated column: `datatype`, `time_zone`, `element_type`,
  `granularity`, `dimension`, `label`, `format`, `description`, `hidden`. It sets no `meta`.

## Goals / Non-Goals

**Goals:**

- One definition of the own column, applied once at save, before any code classifies a query-backed dataset's
  fields.
- One classification of those fields, by content, in `core`: generated column, annotated column, derived field.
- Annotations kept by every save.

**Non-Goals:**

- Overriding a generated attribute of an output column (label, description, format, `hidden`, type) on the
  query-backed dataset (decision 2).
- Any stored-format, payload-version or migration change (decision 8).
- Changing table or `sql` datasets (decision 9).

## Decisions

### Approach

**A1. Three kinds, told apart by content.** In `core/models.py`, for a query-backed dataset:

| Kind | Content | Property |
|---|---|---|
| Derived field | an expression or deprecated `sql`, or a `filter` | `declared_fields` |
| Annotated column | no expression, no `filter`, at least one authored attribute | new property |
| Generated column | no expression, no `filter`, no authored attribute | the rest of `output_columns` |

`output_columns` stays every field with no expression and no `filter`: an annotated column is an output column.
`declared_fields` gains the fields with a `filter` and no expression, which a load yields for an own-name
declaration with a `filter`. The authored attributes are one named tuple in `core`, beside the generated ones, so
the refusal and the classification read one list. `db_type`, `sampled`, `sampled_values` and `distinct_count` are
in neither list: they make no field an annotation, are never refused, and are dropped with the regenerated column
as today.

**A2. Save.** `engine.save_dataset`, for a query-backed dataset and before any other step reads its fields, unsets
each expression that is the field's own column, by the rule storage uses (`named_as_unset`, with the datasource's
dialect). Then: a field with no expression, no `filter` and no authored attribute is refused as today; an annotation
setting a generated attribute is refused naming field and attribute. `_validate_and_populate_cache` builds the
stored fields as the virtual dataset's columns in their order, each annotated one carrying its authored attributes,
then the derived fields; an annotation naming no column of the virtual dataset is refused naming it.

**A3. Keys.** `_refuse_undetermined_keys`, `_QueryBackedExpansion.declared` and `_stage_key_sets` keep reading
`declared_fields`. An annotation is not in it, so they need no special case.

**A4. Reading.** `ir/source_bundle._read_fields` overlays each annotation's authored attributes on the stage column
of its name, which keeps its place, type and key membership; derived fields follow as today.

**A5. Doors.** Each place that carries a query-backed dataset's own fields carries annotated columns with the
derived ones, through one `core` property giving both: `mcp/server.py` (the source-query switch and the final
normalisation, whose "must not be supplied" check reads generated columns only, so an upsert onto an annotated
column edits it), `engine/slayer_sql.py` (`dataset_input` and the catalog's column types, which take an annotated
column's type from its stage column), `engine/composite_reading.py` (projects every output column, annotated ones
included, and carries their annotations).

**A6. Where the rule lives.** `named_as_unset` is in `storage.document_mapping`. If `la-arch-check` finds no arrow
for the engine's save to reach it, the rule moves to the module both may import; a code move, never a new arrow.

### Decisions log

1. Structural fix: one definition of the own column at save and one classification in `core`, not a special case
   in the three key checks. (user: "go for the structurally sound solution, always")
2. An annotation carries only attributes SLayer never generates for an output column; one setting a generated
   attribute is refused. Weighed: stored values winning from then on, which freezes inherited values on every column
   and stops a source field's edited description reaching a saved query-backed dataset, as it does today; recording
   authorship in the stored format, which the DEV-2452 freeze rules out. (default)
3. A spelling of the name in another case or other quotes is not the own column; it stays a derived field and drops
   the key, by the stored-format rule already in force. Settles the issue's "Not checked" item. (default)
4. A field with no expression that carries an authored attribute is accepted as the annotation: storage yields that
   form and the doors pass it back. Weighed: accepting only the `x = x` spelling, which makes what `inspect` shows
   unsaveable. (default)
5. An own-name declaration with a `filter` is a derived field: its values differ from the column's. (default)
6. `not_null` is an authored attribute, with a table field's meaning. (default)
7. This reverses the non-goal "annotating a query-backed dataset's output columns" of the archived
   `dev-2807-a-composites-own-fields-are-derived-fields-of`, as the issue asks. (default, from the issue)
8. No stored-format, payload-version or migration change. A dataset annotated under an earlier version is repaired
   by its next save. (default)
9. Table and `sql` datasets are untouched: both spellings already read the same column with the same keys.
   (default)
10. `output_columns` includes annotated columns, and the "must not be supplied" refusal and `awaits_fields` read the
    generated ones they mean. (codex, finding 1)
11. An annotation naming no output column of the regenerated dataset is refused in `_validate_and_populate_cache`,
    naming the field. (codex, finding 2)
12. The MCP doors and the upsert onto an annotated column are as A5 states. (codex, finding 3: already in the plan,
    stated explicitly)
13. The reading, the composite projection and the SQL catalog each show the stage column with the annotation, each
    with a test. (codex, finding 4)
14. Values SLayer records on a field (`db_type`, `sampled`, `sampled_values`, `distinct_count`) are neither authored
    nor refused (A1). (codex, finding 5)
15. Tests cover the whole matrix Codex listed; they are tasks 1.1 to 1.7. Its claim that
    `tests/test_query_backed_declared_fields.py:143-174` pins the old behaviour is rejected: those tests declare
    `amount_sum = amount_sum * 2` and a field under another name, both derived fields here. rejected (codex,
    finding 6, that claim only)

## Risks / Trade-offs

- [A reader of `declared_fields` or `output_columns` not listed in A5 relies on "an own-name declaration is a
  declared field"] → task 2.1 walks every reader (`core/models.py`, `core/relationship_edges.py`,
  `storage/qualified_references.py`, `engine/legacy_references.py`, `engine/query_engine.py:4759`) before the
  properties change.
- [An existing test pins a key column declared as itself as a derived field, or the field order] → task 1.8 finds
  them; aligning one needs the user's approval.
- [The composite reading's own fields (`composite_reading.py:626`) may hand annotations to a dataset whose columns
  are minted names] → covered by the composite scenario; if the annotation cannot ride there, stop and ask.
- [A dataset annotated under an earlier version stays keyless until saved again] → accepted (decision 8).
