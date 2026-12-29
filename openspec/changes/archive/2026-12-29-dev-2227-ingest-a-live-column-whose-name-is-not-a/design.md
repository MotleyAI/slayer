## Context

Probed on main 8a23f576a (DuckDB live; Snowflake and Postgres as generated SQL):

| Column | Group / filter | Aggregate | Stored |
|---|---|---|---|
| `"Unit Price"` | works: `t."Unit Price"` | ParseError: `SUM(Unit Price)` | a `DUCKDB` dialect entry `"Unit Price"` plus `SLAYER` `expression: Unit Price` |
| `"a-b"` | works | wrong: `SUM(a - b)` | `sql: a-b`, a subtraction to any Ossie reader |
| `"Weird""Q"` | every query on the dataset fails | same | |
| Snowflake/Oracle `A$B` (reported `a$b`) | wrong: `t."a$b"` (exact lower case) | works: `SUM(a$b)` | |
| Snowflake `FOO` + `"foo"` | already right: `foo`, `foo_2` (`"foo"`) via `case_distinct_names` | | |
| a column with a dot | dropped by ingestion's `"." not in col.name` filter | | |

After a storage round trip every column field reloads with no expression (`named_as_unset`: expression == name).
Ingestion writes the raw live name as the expression (`_fields_to_dataset`), so a fresh dataset and its reloaded
form differ.

**Symptom → structural cause.** The symptom is one column read right in some positions and wrong in others. The cause
is that "a field with no expression reads the source column of its own name" is implemented about ten times as
`definition_sql or name` parsed as SQL text — `sql/generator.py` (≈3303, 6801, 7539), `sql/field_expansion.py:744`,
`engine/query_engine.py:4993`, `engine/unknown_types.py:83`, `inspect/dataset_render.py:777`,
`dbt/converter.py:778`, `ir/planned.py:316`, the Ossie writer `storage/document_mapping.py::_field_expression`
(`ossie_expression(field.expression or field.name)`) and `storage/ossie_render.py:609`
(`exp.to_identifier(field.name)`) — while writers spell a live column as raw text: ingestion `_fields_to_dataset`,
`_case_free_new_fields` (`field.expression or field.name`), `importers/physical.py:179`, `cube/converter.py:1278`.
The dimension path builds an identifier; the aggregate path splices text; they disagree.

**Architecture grounding.** System principle 8 (one reader and writer of Mode B): a name's text is written once,
never spliced. System principle 4 (SQL as sqlglot AST): the column is an `exp.Identifier`. System principle 15: live
names compare by the database's own name equality. `models/table-names` › "Every writer stores a table name that reads
back as its live table" is the table-side rule this change extends to columns. live_schema principle 1
(additive-only): nothing stored is overwritten — old datasets are read correctly, not rewritten by re-ingest.
live_schema principle 2: sql-mode datasets get the same treatment. No arc42 or model change.

## Goals / Non-Goals

**Goals:**
- One spelling of the column a field reads, used at every site that reads or writes "a field's own column".
- Ingestion and importers store a field that reads back as its live column; dotted columns are ingested.
- The stored Ossie form of a column field is Ossie-correct, round-trips byte-identically, and earlier files load
  unchanged.
- Drift and re-ingest keep a quoted column and its folded twin apart.
- A guard test keeps the `definition_sql or name` fallback from coming back.

**Non-Goals:**
- Refusing an unparseable definition at save time (DEV-2043).
- Folded/quoted twins of dataset names (DEV-2736).
- Renaming fields to plain identifiers (decision 2).
- Any migration of stored files.

## Decisions

1. **(default)** Fix the cause, not the instances: one dialect-aware column spelling, used at every site above, so the
   dimension, aggregate, filter, relationship-key, time, derived-reference, type-probe and display positions read
   one column (system P8).
2. **(user)** A field keeps its live column's name (`Unit Price`, queried `t."Unit Price"`). Renaming to `unit_price`
   with a collision suffix was rejected: it regresses names that work today and are stored; additive re-ingest would
   make old and new datasets diverge; Ossie allows such names (its own example is `"Order Lines".total`).
3. **(user)** Snowflake and Oracle dollar-sign columns are in scope, by the table-name plain-identifier rule: a plain
   name reads folded as the name the database holds, any other name exactly. Live probes on Snowflake and Oracle
   confirm the facts.
4. **(default, amended by codex)** Ingestion writes no expression for a field whose name, read by the column rule,
   denotes exactly its live column; every other field for a live column (a renamed twin `foo_2`, `_count` →
   `count_col`, a lone quoted lower-case Snowflake/Oracle `"foo"` or `"c$d"`) carries its column's spelling
   (`foo_2` → `"foo"`, `count_col` → `_count`).
   Rationale: the unset form is the form a field reloads in, so fresh equals reloaded; the quoted form keeps every
   exact name exact. `tests/test_table_names.py::test_ingested_quoted_column_reads_itself_exactly` pins
   `("bar", "bar", …)`; its alignment with the plan is asked for at pr-tests.
5. **(default)** No migration of stored data: today's files already reload with no expression. The loader keeps
   reading a stored `sql: <name>` as the field's own column, so a file the old writer stored keeps its meaning; the
   writer now writes Ossie's spelling.
6. **(default)** Point 2 of the issue (twins) is already fixed by `case_distinct_names`; it is pinned by scenarios.
7. **(default)** DEV-2043 (save-time parse refusal) and DEV-2736 (dataset-name twins) stay out of scope.
8. **(default)** Spec attachment: ADDED requirements in `models/field-expressions`, `models/stored-format` and
   `models/schema-drift` (all under the cross-cutting `models` spec); no `index.yaml`, arc42 or `.c4` change.
9. **(user)** Columns whose name holds a dot are in scope: ingested as a field of that name. A BigQuery STRUCT subfield
   (reported `parent.child` beside a STRUCT/RECORD parent) is still not a field; how BigQuery reports subfields is
   confirmed by a live BigQuery probe (the `motley-test` project via ADC).
10. **(codex)** The loader reads the Ossie spelling of the field's own column on the datasource's dialect (`'"a-b"'`,
    Snowflake `'"A$B"'`) as no expression, as well as the bare name; any other expression, including a quoted
    `"foo"` on a Snowflake field `foo`, is kept as written.
11. **(codex)** `storage/ossie_render.py:609` is a second writer of the column spelling and uses the one rule.
12. **(codex, approved scope addition)** A guard test fails on any production fallback from a field's definition text
    to its name used as SQL (`definition_sql or …`) under `slayer/`.
13. **(codex)** Drift and re-ingest compare a field's column by name and exactness under the database's name equality;
    scenarios pin a dropped quoted twin and non-plain names.
14. **(codex)** Extra edge cases: reserved word (`order`), leading digit (`1st`) and Postgres mixed case
    (`"OrderTotal"`) live on DuckDB/SQLite/Postgres; SQL-generation tests for MySQL, SQL Server and BigQuery quotes.
15. **(codex)** The accessor takes the dialect through a type-only import — no new runtime `core → sql` import, no new
    use of the `core.models -> sql.dialects #legacy` arrow. With no dialect it applies the default plain-identifier rule
    (a letter or `_`, then letters, digits or `_`) and no folding. Callers that know the datasource's dialect pass it.
    If an accessor home needs a new runtime arrow, stop and ask.
16. **(default)** Docs: one "Worth knowing" bullet in `docs/concepts/ingestion.md` — a column with a space or
    punctuation keeps its name, queried quoted (`t."Unit Price"`), linking `docs/concepts/references.md`, which
    already explains quoting.

## Risks / Trade-offs

- [The loader treating `sql: a-b` on field `a-b` as the column, not a subtraction] → it is today's behaviour, kept so
  stored files keep their meaning; a foreign Ossie document defining a field `a-b` as exactly `a-b` meaning `a - b`
  is not credible.
- [BigQuery's subfield reporting may differ from the probe's assumption] → the live BigQuery probe decides the rule
  before any code depends on it.
- [Drift over twins may need the live column list keyed by exact identity] → the twin scenarios run on live
  Snowflake.
