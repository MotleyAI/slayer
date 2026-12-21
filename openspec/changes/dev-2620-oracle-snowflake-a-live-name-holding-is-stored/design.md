## Context

Live names travel in SQLAlchemy's spelling: on Oracle and Snowflake an upper-case name is reported folded (`ORDERS$HIST` as `orders$hist`) and a lower-case one as a `quoted_name`. SLayer reads that spelling back to the name the database holds, and writes stored spellings, with a rule for which names the database reads unquoted. Four hand-kept copies of that rule disagree:

- `schema_names._PLAIN_PART_RE` (`[^\W\d]\w*`, no `$`) — the shared reader `denoted_live` and the shared writer `needs_quotes`;
- `oracle._PLAIN_IDENTIFIER` (`[^\W\d_][\w$#]*`) — only Oracle's `ALTER SESSION SET CURRENT_SCHEMA`;
- `snowflake._SAFE_SNOWFLAKE_IDENT` (`^[A-Za-z_][A-Za-z0-9_$]*$`) — Snowflake's `USE`, plus separate concerns (below);
- `importers/physical.live_exact_name` — no rule: folds any lower-case non-`quoted_name`.

Today `denoted_live_name('orders$hist', oracle)` gives `orders$hist` while `live_exact_name` gives `ORDERS$HIST`.

Principles that bind the change: system §3.15 *One schema identity* (every spelling read and written by SLayer's identifier rule; live names compared only by the database's name equality); sql §3.2 *Dialect quirks live only in `dialects/`*; system §3.4 / sql §3.1 (identifiers built as sqlglot AST). No arc42 or `.c4` edit: `importers → sql` is already licensed, and the spec stays under `models/table-names`.

## Goals / Non-Goals

**Goals:**
- One fact per dialect for what it reads unquoted; one reader of live names and one writer of stored and statement identifiers reading it.
- Every SQLAlchemy spelling SLayer builds (a typed or persisted schema spelling, a stored `sql_table` part) reads back by the one reader as the name SLayer's identifier rule reads.

**Non-Goals:**
- Postgres, Redshift and other dialects keep the generic fact; quoting a `$` name there names the same table.
- A lower-case reserved-word name whose `quoted_name` flag was lost: SQLAlchemy's own boundary, not made worse here.
- Oracle's `#`: `A#B` now stores unquoted; same table, no scenario.

## Decisions

1. **The structural fix over patching `_PLAIN_PART_RE`** (default). `SqlDialect.unquoted_name: ClassVar[re.Pattern[str] | None]` in `dialects/base.py` (the emission rule DEV-2654 added) — the names the database reads unquoted, read by the one reader and writer below and by emitted-identifier quoting; `None`: the generic `[^\W\d]\w*` (a letter or `_`, then letters, digits or `_`) and sqlglot's quoting alone. Oracle: its `_PLAIN_IDENTIFIER`; Snowflake: its `_SAFE_SNOWFLAKE_IDENT`, so Snowflake's emitted SQL also quotes a name it cannot read unquoted (`$x`, `#x`, a non-ASCII name). The module constants stay as each dialect's declaration (so the `test_dev2172` identifier-regex allowlist is unchanged); `_PLAIN_PART_RE` is deleted. Alternative — adding `$` to the generic regex — leaves the four copies free to disagree again and keeps Oracle's leading-`_` bug.
2. **One reader** (default). `denoted_live` folds a name iff it is not a `quoted_name`, holds no upper-case letter and matches `dialect.plain_identifier`. It agrees with SQLAlchemy on every name SQLAlchemy reports: SQLAlchemy folds only names whose lower-case form its preparer reads unquoted, a subset of each dialect's fact (Oracle `_X` and `A#B` are reported upper-case, so read exactly). `importers/physical.live_exact_name` is removed; its callers use `denoted_live_name` (same result on every reported name).
3. **One writer** (default). `needs_quotes` reads `dialect.plain_identifier`; Oracle's `apply_session_overrides` and Snowflake's `_use_identifier` build their identifier through it rather than their own regex.
4. **Snowflake's regex keeps its other concerns** (codex). `_SAFE_SNOWFLAKE_IDENT` is the Snowflake fact; its URL-safety check (`_plain_schema`), its warehouse/role/database field validation (`_validate_unquoted_identifier`) and its `GET_PATH` key rule (`_snowflake_path`) are separate concerns and keep using it as they do.
5. **Constructed names round-trip** (default, required by 1). `spelled_live_name` (typed and persisted schema spellings) and `table_live_parts` / `sql_table_parts` (stored `sql_table` parts; `table_live_parts` gains a `dialect`) return the text as written only when `denoted_live` reads it back as SLayer's identifier-rule reading and it is no quoted plain name the database would fold, else `quoted_name(<that reading>, True)` — Oracle unquoted `_x` reads `_X` and is carried as `quoted_name('_X')`. A quoted part stays a `quoted_name` of its text, so a quoted lower-case `"orders$hist"` stays apart from `ORDERS$HIST` (codex), and a quoted mixed-case `"Sales"` is one too: `needs_quotes` quotes a `quoted_name` the database would fold, so Oracle's `ALTER SESSION SET CURRENT_SCHEMA` and Snowflake's `USE SCHEMA` send it quoted, while an unquoted `Sales` still goes out as the database folds it (`database/execution`) (CodeRabbit; user: option A).
6. **The Oracle leading-underscore fix is specified** (user): option (b), the spec kept to `$` alone, rejected — a real query fix would ship unspecified.
7. **Quoted lower-case `$` names stay exact** — a scenario of its own (codex).
8. **Tests beyond the scenarios** (codex): SQLAlchemy's `normalize_name` pinned for the cases the reader relies on (Oracle and Snowflake `ORDERS$HIST` → `orders$hist`; Oracle `_X` → `_X`, Snowflake `_X` → `_x`; Oracle `A#B` → `A#B`); the round trip through `sql_table_parts`, `read_sql_table`, the importer's table columns and star expansion; importer column typing with a reflected `$` column; catalog-qualified Snowflake spellings (`DB$1."app$data"`, `DB$1.APP$DATA.ORDERS$HIST`) through `read_schema_location`, `persisted_schema_location`, `SchemaRef.qualify` and the emitted SQL.
9. **Rejected (codex)**: "the default pattern rejects a leading `_`" — `[^\W\d]` is a word character that is not a digit, so `_` is included.
10. **Docs** (default): one sentence under Snowflake's *Identifier casing* in `docs/database-support.md`.
11. **Stored-source spellings read the rule too** (found in implementation). `core/source_names.slayer_spelling` and `ossie_source.table_name` take the dialect's rule beside `fold`; a part is written bare only when both `PLAIN_PART` and the rule accept it, so Oracle's `"_X"` stays quoted and no other dialect's spelling changes.

## Risks / Trade-offs

- [New ingests of Oracle `#` and `_` names store a different spelling] → re-ingest keeps a stored spelling naming the same table ("A stored spelling of the same table is kept").
- [A constructed `quoted_name` reaches the Inspector where a plain name did before] → it carries the exact name, which SQLAlchemy passes through unchanged; the live Oracle and Snowflake scenarios cover it.
