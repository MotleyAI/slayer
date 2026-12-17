## Context

Tracker issue: DEV-2696 (split from DEV-2464 item 6; parent DEV-2244; target 2 of DEV-2451).

Probed on 2026-12-16 (DuckDB, on main at a85527466):

- A dataset with any field whose expression is `"Order Total"` fails every query on it and on its related
  datasets with `RelationshipKeyError: field '__slayer_column_0' is not a base field`.
- With regular columns, `customers."Full Name"` keys as `customers.Full_Name`; `"Order Total"` beside
  `"Order_Total"` raises `NameCollisionError`.
- A field named `x.y`, `a:b` or `__slayer_x`, a metric named `Total Revenue`, `1st` or `a.b`, and an alias
  `Grand Total` are refused at construction.

Structural causes, each one bug class:

1. A second reader of identifiers. `IDENTIFIER_RE` (`slayer/core/refs.py`) and `NAME_PATTERN`
   (`slayer/core/names.py`) decide what a plain column and a valid name are, beside the Mode B parser:
   `unquoted_identifier` (`slayer/core/field_expression.py`), `is_base_field_sql` / `physical_column_sql`
   (`slayer/core/models.py`), `FieldRef` and `field_ref_of` (`slayer/core/query.py`), `_reference_text`
   (`slayer/core/vocabulary.py`), `slayer/importers/physical.py`, `slayer/live_schema/schema_drift.py`.
2. Names travel as dot-joined text and are split again: `FieldRef.dataset`, `match_path`, the canonical ids of
   `slayer/inspect/service.py`, `slayer/memories/resolver.py`, `slayer/search/`, `slayer/engine/query_engine.py`.
3. The namer sanitises names (`_compose` and `_NON_WORD_RE` in `slayer/sql/naming.py`).

Principles that apply: system 8 (one reader of Mode B), 11 (fail at save time), 4 (SQL as AST); semantics
axiom 3 (logical names, physical once) and axiom 4 (Ossie superset); core 8 and 9; sql 3 (one naming authority)
and 9 (fail closed); engine 11 (stage names are query-local). No arc42 or model edit is needed.

Ossie sources: `tests/fixtures/ossie_corpus/core-spec/wide_table_semantics.md` §3.3, §3.7, §3.8;
`expression_language.md` (Namespacing and Identifier Resolution).

## Goals / Non-Goals

**Goals:**

- One name rule: a name is any non-empty string, carried as a segment and never re-split.
- One spelling function (`spelled_name` / `qualified_reference` in `slayer/core/names.py`, already used by
  the strict binding) writes a name into text; the one Mode B reader inverts it. The reader's contract for a
  reference: its segments, one quote flag per segment, each segment unescaped.
- `slayer/sql/naming.py` stays the one owner of result keys and emitted aliases and consumes that function.

**Non-Goals:**

- The `__slayer_` prefix stays reserved (DEV-2699).
- GraphQL names, custom aggregation, granularity, variable and datasource names keep their rules.
- SLayer SQL column names and the strict `ossie-l3` `name` / `sql_name` do not change.
- No stored-format migration.

## Decisions

1. **Result key of a non-regular name** is its reference in the model's spelling, quoted where needed
   (Ossie §3.8.2). Weighed: raw names joined by dots, which is not distinct once a name holds a dot and is not
   a reference. (user)
2. **Derived keys** compose from names as written and quote the derived segment. Weighed: keep sanitising and
   fail on collision with an alias remedy, which leaves two distinct fields colliding. (user)
3. **`__slayer_` stays reserved here**; DEV-2699 unreserves it. Weighed: unreserve in this change (reworks
   key paths, planner tokens and the scope checker, a different subsystem); keep reserved with no owner. (user)
4. **A JSON alias** is identifier text when it is one, else the exact name. Weighed: identifier text only.
   Ossie §3.3 and §3.7 leave a non-identifier alias undefined, so this is an extension; the strict binding
   keeps refusing it. (user)
5. **One spelling rule and one reader** replace every regex check. No alternative: system principle 8. (default)
6. **Stage names take any name**: a stage overrides a same-named dataset and must be able to name it. (default)
7. **Old emitted keys resolve as deprecated spellings until 3.0**, by the existing rule of
   `queries/measure-naming`. The alternative breaks saved multi-stage queries. (default)
8. **A field that fails to resolve fails only its readers**, which `models/semantic-model-documents` already
   requires of an entity SLayer cannot evaluate. (default)
9. **GraphQL, custom aggregation, granularity, variable and datasource names are out of scope**: none is an
   Ossie name. (default)
10. **A Tier-1 gate case** is added beyond the issue's DuckDB and SQLite acceptance, because quoting of
    physical columns and final aliases differs per database. (default)
11. **No name length limit**, per `models/stored-format`. (default)
12. **Paths are carried as segments**: `FieldRef` and `match_path` stop splitting dot-joined text; old
    `dataset` / `name` / `quoted` payloads are still read. (codex)
13. **Every base-reader check** goes through the one reader, `slayer/importers/physical.py` and dialect
    entries included. (codex)
14. **Four names stay apart**: native result key and stage column name change; SLayer SQL column name and
    strict `name` / `sql_name` do not. (codex)
15. **`slayer/sql/naming.py` stays the naming authority** and consumes the shared spelling function; no second
    sanitiser survives. (codex)
16. **The reader's contract** is stated (Goals). (codex)
17. **Alias edge cases**: an embedded quote, for metric, dimension and time-dimension aliases. (codex)
18. **Metric dependency graphs** match names as references do, not by `casefold()`. (codex)
19. **Old-key precedence**: the current meaning wins; an old key resolves only when nothing else does. (codex)
20. **Fold, then quote**; exact examples in `queries/measure-naming`. (codex)
21. **Canonical ids**: the datasource segment as written (it may hold hyphens and keeps its own rule), every
    other segment spelled by the name rule. An id stored raw-joined keeps resolving; memories are rewritten by
    their versioned load upgrade. Regular ids stay byte-identical. (codex)
22. **Wider tests**: parameterised cases per boundary, and store round trips, in place of one broad
    document. (codex)
23. **"Names must be storage-safe"**: rejected (codex). File names already percent-encode any name
    (`slayer/storage/stored_layout.py`), `models/stored-format` already requires any non-empty string, and the
    slash, NUL and whitespace rules bind datasource names only. Its "cached results" sub-point is rejected
    too: the cache key is the generated SQL.

## Risks / Trade-offs

- Response keys change for non-regular names → the upgrading page lists the change; in-query references to
  old keys keep resolving with a warning.
- A name is now allowed to hold `__`-joined path look-alikes or dots → collisions in stage columns are
  refused by the existing `NameCollisionError`, never resolved silently.
- Other Tier-1 databases restrict final alias characters → the existing alias mangling and identifier fitting
  apply; the Tier-1 gate case proves it per database.
- A quoted alias inside a JSON string has two spellings (`Grand Total`, `"Grand Total"`) → both key alike, and
  a name that itself starts and ends with a double quote must be written quoted.
