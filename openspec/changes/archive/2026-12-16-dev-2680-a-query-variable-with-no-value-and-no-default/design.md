## Context

Two code paths decide today whether a model's Mode-A text binds, and both let an unbound placeholder reach the database:

1. `substitute_dataset_sql_surfaces` (`slayer/ir/variables.py`) returns the dataset unbound when no variable is in play and the dataset has no `{? ?}` block and no declared variables — the "variable-free executions treat braces as literals" contract documented in `docs/concepts/datasets.md`, stated in no spec.
2. `bind_read_datasets` (`slayer/engine/plan.py`) catches `VariableError` for every dataset but the population and keeps that dataset's whole unbound definition, which the generator then emits.

Measured on DuckDB before this change: a population filter `region = '{region}'` with no variables answers count 0; with an unrelated variable it raises `VariableError`; a bare `region = {region}` is a database `ConversionException`; `orders.customers.region` answers every region `null` with or without an unrelated variable; a joined `returns` filter `amount > {m}` is a database `BinderException`; an unread `customers` is correct.

Mode-A lexing today (`mask_placeholders` over `_VAR_PATTERN`, `slayer/core/query.py`) refuses every non-name brace pair ("Invalid variable name") whenever it runs, so removing the exemption alone would break variable-free models holding `'{1,2,3}'`, JSON text or DuckDB struct literals. Mode-B lexing (`core.syntax`) is SLayer-owned syntax and is unchanged.

Principles that apply: python.sql P9 (fail closed), P13 (one relation door), P4 (one Mode-A door); semantics Axiom 3.3 (every read of a model sees its filters); engine P3 (binding is resolved eagerly into the source bundle), P10 (a definition that cannot be analysed is unsafe, never "crosses nothing"); system P11 (a stored definition is refused at save only when every query fails — an undefaulted placeholder does not qualify, so saves keep succeeding); system P14 (carriers hold). No arc42 or model edit is needed.

## Goals / Non-Goals

**Goals:**
- One rule for Mode-A text: it always binds; a missing value refuses exactly the reads of the text that needs it, with the undefined-variable error, before any SQL renders or runs.
- One Mode-A lexer: only `{identifier}` is a placeholder; every Mode-A reader classifies brace text the same way.
- Parity on every surface (REST, MCP, Python client, GraphQL).

**Non-Goals:**
- Saved and query-extension measure formulas: their binding stays exactly as it is (DEV-2681 owns them).
- Typing probes (save-time `_render_probe_dataset`, query-time `unknown_types`): they read templates unbound but return no answer rows; the save-time probe keeps degrading to `{}` on an undefaulted placeholder.
- A stored-format upgrade: no stored text changes.
- A save warning for a GraphQL field skipped for `needs a variable`.

## Decisions

- **Mode-A lexing: identifier-only placeholders** (user). Options: Mode B's lexical rule plus a stored-format upgrade doubling non-name braces; or only `{identifier}` is a placeholder and other brace text is literal SQL. Taken: identifier-only, because Mode-A text is native SQL whose braces have native meanings, stored SQL stays verbatim and Ossie-valid, and only `{identifier}`-shaped literals (the issue's target) change meaning. Cost accepted: Mode A's "Invalid variable name" refusal goes, so `'{bad-name}'` is literal text.
- **Granularity: per surface** (user). Options: per model (any missing value refuses every read of the model) or per surface. Taken: per surface — a model's `sql`/`filters` refuse every read of its rows, a column's `sql`/`filter` refuses only reads of that column (directly or through a derived column) — the same rule DEV-2681 applies to saved measures. Consequence accepted: a population with an unread column missing a value now runs.
- **Remove the variable-free exemption for Mode-A surfaces only** (default; folded from Codex). The issue overrides the docs-only contract. The saved-measure pass keeps its current trigger, so measure behaviour is unchanged: an unread population measure lacking a value is refused today and stays refused (DEV-2681 owns changing it).
- **The failure rides on the bound object** (default; aligned with DEV-2681). Binding a stored dataset never raises: each Mode-A surface that cannot bind keeps its template, and its `VariableError` is held in a private attr `_binding_error` — on the bound `SlayerDataset` for `sql`/`filters`, on the bound `DatasetField` for a column's `sql`/`filter`/native expression. A stage or splice that rebinds a dataset under its own layers then carries its own failures, with no bundle map keyed by name to follow every rebind. DEV-2681 mirrors the same attr on measures. Rejected: a bundle-side failure map.
- **Refusal points** (default; folded from Codex). The population's `sql`/`filters` failure raises at bind time (always read, so the answer is the same, and nothing downstream sees unbound row-defining text). Any other dataset's `sql`/`filters` failure raises at the one relation door, `_emit_relation` (python.sql P13). A column's failure raises at the binder's evaluable gate, `_check_evaluable` (`slayer/engine/binding.py`), where a `load_warning` column is already refused when read; a derived column's definition binds its references through the same gate, so reading it refuses on the column it reads. Windowed columns the door materialises are checked at the door. Planning analyses treat a column with `_binding_error` as one whose definition cannot be analysed (engine P10). Rejected: the post-render `statement_reads` closure — it runs after SQL is built, so unbound text could fail a parse first with a generic error.
- **`strict_population` and the swallow-and-keep fallback in `bind_read_datasets` go** (default): one binding path for every dataset.
- **Rendered and query-backed datasets keep skipping `bind_dataset`** (default; folded from Codex). They carry no Mode-A text of their own: their stages bind under their own layers.
- **One Mode-A lexer contract** (default; folded from Codex). Binding, `extract_variable_refs` / `dataset_placeholder_names` (inspection demand), save-time `check_mode_a_placeholders` and `field_dependency`'s Mode-A readers all classify brace text through one lexer in `slayer/core/query.py`. A `{x}` in a comment stays a placeholder, refused at save as a non-literal position.
- **The undefined-variable message adds "For literal braces, write {{ and }}."** (default) — matches the spec rule for unsubstituted placeholders and helps models that relied on the exemption.
- **GraphQL parity** (user, with the plan). A root dataset's field-only undefaulted variable becomes a nullable input field; an unnameable (`__x`) one skips that field (and fields reading it) as a `kind="field"` member, not the dataset. DEV-2681 owns the per-kind demand split in `slayer/graphql/catalog.py`; this change flips the field kind — on that split if it has landed, otherwise minimally on the current catalog.
- **No save warning for a GraphQL field skip for `needs a variable`** (default): a dataset skip for an SQL/filter variable gets none today; `_meta` lists it.
- **Split with DEV-2681** (default, coordinated with that session): measures are DEV-2681's, Mode-A text is this change's; overlapping `graphql/*` MODIFIED requirements are reconciled by whichever change lands second.
- **Codex findings rejected**: "the plan keeps `test_invalid_variable_name_raises` unchanged" — rejected (codex), the plan aligns it; "nullable field-only variables contradict `graphql/schema`" — rejected (codex), this change modifies that requirement (a scenario for read vs not read was folded in).

## Risks / Trade-offs

- **Breaking for stored models relying on the exemption**: a variable-free `'{identifier}'` literal is now refused, with the `{{ }}` hint. Non-identifier brace text is unaffected.
- **Loosened checks**: Mode A no longer refuses a malformed placeholder name; `'{my-var}'` reaches the database as text. Accepted with the lexing decision.
- **Planning-time reads of unbound text**: an unread column's template stays in the bundle; every analysis must honour `_binding_error` (treat as unanalysable) rather than parse it. Tests cover bare placeholders on SQLite, where unbound text does not parse.
- **Concurrent change**: DEV-2681 edits the same functions (`substitute_dataset_sql_surfaces`, `bind_read_datasets`, `_check_evaluable`, the GraphQL catalog) and the same GraphQL requirements; the second to land merges and reconciles. DEV-2681 modifies, per its own plan: in `graphql/schema`, the `needs a variable` clause of "One object type and one aggregate type per dataset" and its scenarios "A metric that needs a variable" and "A variable GraphQL cannot name", "A root field takes the dataset's query variables" (scenarios "Required and optional variables" and "A reached dataset's metric variables are not fields"), and the save-warning "needs a variable" scenario wording; in `graphql/requests`, "A root field passes query variables" (scenario "A required variable is missing") and the saved-measure sentence and scenario "A metric with a variable through a relationship" of "A related dataset's variables get the answer of POST /query"; in `queries/variables`, "Saved measure formulas substitute on the models whose SQL surfaces substitute" (renamed) and "Saving a query-backed model requires every variable". Whoever lands second keeps the `DatasetField` `_binding_error` branch in `_check_evaluable`.
