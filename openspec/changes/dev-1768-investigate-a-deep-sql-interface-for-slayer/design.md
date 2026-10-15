## Context

See proposal.md for motivation. The full programme design (all four issues) is in the DEV-1768
issue body. This change owns the language layer only and starts after DEV-2101 (Mode B as a
SQL-compatible pyparsing grammar in `core.syntax`, `"…"` = identifier, `OrderItem.nulls`) and
DEV-2102 (`SlayerQuery.extensions`, engine-side stored-edge reuse, query-declared INNER joins
as existence row filters) are merged into this branch.

Node principles that apply: system §3 items 1–4 (layering, model truth — `lang` imports only
`core`), 6 (sqlglot AST for generated SQL; `lang` generates no SQL), 9 (canonical paths), 10 (two
expression layers — slots are Mode B, `AS (…)` bodies of `EXTEND` / `MODEL` items are Mode A), 11
(versioned persistence — the printer never emits `version`), 12 (Pydantic), 15 (RLS fails closed —
everything goes through `SlayerQuery`); engine P1/P2 (typed pipeline, parsing is pure syntax),
P7 (no slack rewrites — implicit grouping is grammar, not a slack rule).

## Goals / Non-Goals

**Goals:** a pure, catalog-free printer; one statement model and one lowering shared later by the
BI adapter (DEV-2103); total coverage of `SlayerQuery`.

**Non-Goals:** BI-dialect handling (quoted catalog identifiers, `$N`, Metabase wrappers, probes —
DEV-2103); MCP / REST / CLI surfaces; any engine semantics change (all in DEV-2101 / DEV-2102).

## Decisions

1. **Package layout** `slayer/lang/`: `grammar.py` (pyparsing statement grammar reusing
   `core.syntax` expression elements), `statement.py` (Pydantic statement model: clauses with
   verbatim slot strings and source offsets), `lower.py` (statement → `SlayerQuery | list`),
   `printer.py` (`to_slayer_sql`), `naming.py` (SQL result names), `resolver.py` (protocol).
   Parsing (text → statement) is pure syntax; lowering consumes the resolver; printing needs
   neither.
2. **Verbatim slots** via pyparsing `original_text_for` over the shared expression element, so a
   slot is both validated by the Mode-B grammar and captured byte-for-byte. `{var}` sentinels
   (DEV-2101) are restored before the text is stored.
3. **Classification** parses each slot once with `core.syntax.parse_expr` and walks the result:
   any aggregation, transform, or `Ref` the resolver names as a saved measure ⇒ measure-valued.
   `GROUP BY` membership is decided before that test and wins.
4. **Resolver protocol**: one method, `is_saved_measure(path: str, *, source: str | None) -> bool`
   (`source` = the stage's root model or `None`). The engine implementation prefetches every model
   named in `FROM` / `JOIN` / `EXTEND` / dotted paths with one storage pass; stage outputs are never
   saved measures.
5. **Joins**: the model a join extends is the owner of the `ON` left-hand columns (root, a joined
   alias, or a stage); the converter only groups joins per owner into `extensions` entries in
   statement order. Stored-edge reuse and conflict rules live in the engine (DEV-2102).
6. **`IN (SELECT …)`**: stage name `__in_<n>` minted per statement, unique against every CTE,
   alias and model token in the statement; the join is INNER, so DEV-2102's existence semantics
   give a non-multiplying semi-join.
7. **Printer order**: `WITH` declarations (EXTEND, MODEL, then stages in list order), then
   `SELECT` dimensions, time dimensions, measures; `FROM`; `JOIN`s regenerated from root-owned and
   alias-owned extension joins whose target appears in the stage (other extensions stay in
   `WITH EXTEND`); `WHERE` (filters with no aggregation / transform, in order); `GROUP BY`;
   `HAVING` (the rest, in order); `ORDER BY`; `LIMIT` / `OFFSET`; trailing `WITH (…)`. A filter
   containing a top-level `AND` / `OR`, or already fully parenthesised, is printed inside one extra
   pair of parentheses so the conjunct split restores it exactly.
8. **Field-by-field print / convert table** (the round-trip contract, spec requirement "Every
   query prints canonically and round-trips"):

   | `SlayerQuery` field | Printed as |
   |---|---|
   | `name` (stage) | CTE name; final stage: `WITH (name = '…')` |
   | `source_model` str / `None` | `FROM <name>` / no `FROM` |
   | `source_model` inline `SlayerModel` | `WITH MODEL <name> (…)` + `FROM <name>` |
   | `extensions[*]` columns / measures | `WITH EXTEND <model> (…)` items |
   | `extensions[*].joins` | `JOIN` clauses (owner in the stage) else `WITH EXTEND` join items |
   | `dimensions` `ColumnRef` (+`label`) | `<path> [WITH (label = '…')]` |
   | `dimensions` `ComputedDimension` | `<expression> AS <name>` |
   | `time_dimensions` | `<gran>(<col>)` (custom granularity: `date_trunc('<gran>', <col>)`) `[WITH (label = …)]`; `date_range` → equivalent `WHERE` filter |
   | `measures` (`formula`, `name`, `label`, `description`, `type`, `meta`) | `<formula> [AS <name>] [WITH (…)]` |
   | `filters` | `WHERE` / `HAVING` conjuncts |
   | `order` (`column` / `raw_formula`, `direction`, `nulls`) | `ORDER BY <raw_formula or column> <dir> [NULLS …]` |
   | `limit` / `offset` | `LIMIT` / `OFFSET` |
   | `distinct_dimension_values` | explicit `GROUP BY` vs none |
   | `main_time_dimension`, `whole_periods_only`, `to_many_handling` | trailing `WITH (…)` when non-default |
   | `variables` | `WITH (variables.<k> = …)`: scalar literal, list as `(…)`, anything else as a JSON string literal |
   | `version` | never printed; conversion sets the current version |

   `MODEL` items cover every `SlayerModel` / `Column` / `ModelJoin` / `Aggregation` field:
   `sql_table` / `sql` → `SOURCE`; `columns` → column items (`type`, `db_type`, `primary_key`,
   `unique`, `description`, `label`, `hidden`, `format`, `granularity`, `allowed_aggregations`,
   `filter`, `meta`, profiling fields as `WITH (…)` options); `measures` → `MEASURE` items; `joins`
   → `JOIN <target> [AS name] ON … [WITH (…)]` items; `aggregations` → `AGGREGATION <name> AS
   (<formula>) [WITH (…)]` items; `filters` → `FILTER (<sql>)` items; scalar model fields
   (`data_source`, `default_time_dimension`, `description`, `hidden`, `access_tags`, `meta`,
   `query_variables`, `source_kind`) → model `WITH (…)`. Structured values are JSON string literals.
9. **Equality oracle for tests**: compare `model_dump(mode="json")` after (a) sorting `filters`
   and (b) rewriting each `date_range` into its equivalent filter on both sides.

## Risks / Trade-offs

- [Grammar keywords (`MODEL`, `EXTEND`, `SOURCE`, `MEASURE`) collide with real column names] →
  keywords are positional (recognised only at declaration starts); negative tests with columns
  named `model`, `extend`, `source`, `variables`, `with`.
- [pyparsing packrat speed on long statements] → `lru_cache` on statement parsing; a benchmark
  test on a 50-item statement with three CTEs.
- [Resolver prefetch misses a model reached only through a stored path] → the resolver loads
  lazily within the same storage pass for unseen dotted prefixes; covered by a FROM-less test.
- [Printing JOINs from extensions can reorder them] → statement order is preserved by
  `extensions` list order; round-trip tests cover multi-hop chains.

## Migration Plan

No stored data changes in this change. Rollback = revert; nothing persists SLayer SQL text.
