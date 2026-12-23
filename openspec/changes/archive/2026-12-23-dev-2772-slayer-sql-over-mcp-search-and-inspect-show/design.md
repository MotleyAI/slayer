## Context

See proposal.md › Why. What the code does today, and what shapes the approach:

- **Two catalogs.** Statements resolve names in a `CatalogResolver`. MCP, REST, the CLI and Python use
  `StorageCatalog` (`slayer/engine/slayer_sql.py:44`), whose `models()` lists the semantic models plus one datasource
  model for the datasets no document declares. The Postgres wire and Flight SQL use `RelationSnapshot`
  (`slayer/facade/catalog.py:134`): one snapshot of `StorageCatalog` with its alias models dropped
  (`read_relations`, `:126-131`), plus aliases from `schema_aliases` (`slayer/facade/statements.py:299`). Those
  aliases are `public`, each `postgres_schema` and each datasource name, for both wires (one `read_store` serves
  both). `lang` already resolves alias models (`slayer/lang/lower.py:605-661`), but only when no model has the name:
  `owners = [models] or [aliases]` (`:639-640`).
- **Errors.** About 52 query-time error sites (mostly `slayer/engine/elaborate_env.py`), plus about 10 conditional
  ones, give free-text JSON-query advice. Locations are strings built from native public names, which are minted for
  an unaliased statement item (`slayer/engine/bind_inputs.py:1542`). `execute_slayer_sql` maps only pydantic
  `ValidationError` (`slayer/engine/slayer_sql.py:264`). `Conversion` exports `OutputColumn`s only, and the lowering's
  `_Item` record (`slayer/lang/lower.py:91`) is dropped.
- **Variables.** A statement's `{name}` passes into the native text unchanged, and the engine binds it with the four
  layers runtime > stage > outer > dataset defaults (`slayer/ir/variables.py:43`,
  `slayer/engine/query_engine.py:2165-2183`). A statement string literal has its braces doubled
  (`slayer/lang/bind.py:136-138`), so it never binds. The native bare-slot rule reads a numeric string as a number
  and refuses other text with "put the placeholder inside quotes".

Principles that apply:
- system §3.4 (database SQL as AST), §3.8 (one reader of Mode B), §3.13 (one SQL front end), §3.14 (carriers hold),
  §3.16 (minted names are never shown as roles);
- engine §3.1 (typed pipeline, no string rewriting of an earlier stage's output), §3.9 (every user-facing type error
  raises in the checker, as a `QueryTypeError`);
- core §3.5 (typed errors with a stable format), §3.6 (structured warnings, surfaced twice), §3.8 (input refuses what
  it does not read).

New principle: system §3.17, decision 6.

## Goals / Non-Goals

**Goals:**
- Name resolution, error rendering and variable binding each in one place, shared by every SQL door.
- A native query's behaviour and error text unchanged, byte for byte.

**Non-Goals:**
- Changing what `search` returns. Its ids already work once the alias lands.
- Advertising datasource names in any wire catalog.
- Changing a native query's variable rules (`queries/variables`) beyond binding a joined population's `on`
  (decision 7), the printer's output, or `native_names`.
- Rewording the class name or summary line of any error.
- Errors raised outside the checker's query typing: storage, ingest, dataset authoring and save-time checks.

## Decisions

1. **The datasource alias lives in `StorageCatalog`.** — (user)
   - `models()` adds one `CatalogModel(alias=True)` per datasource that holds datasets, named after the datasource
     and holding all of them. The time spine is read through it as well.
   - `RelationSnapshot.models()` returns the snapshot's models, the base catalog's datasource aliases, and the wire
     names from `schema_aliases`, which keeps only `public` and `postgres_schema`. `render_catalog` still lists models
     only. — (codex)
   - Rejected: the tools showing `<model>.<dataset>` while `FROM` stays as it is. That leaves the two catalogs
     disagreeing, and the agent has to translate every id.
2. **A same-named model is read first, per dataset.** — (codex)
   - `Lowering.dataset` reads `<name>.<dataset>` through the model of that name when the model holds the dataset, and
     otherwise through the alias of that name.
   - Narrowing by `data_source` filters models and aliases before this rule applies.
   - Today's rule (an alias only when no model has the name) would refuse `query.emp` whenever any datasource holds a
     model named `query`, and break "the ids the tools show work".
3. **Typed remedies and locations, one renderer per language, and a law.** — (default; structural)
   - `QueryTypeError` gains a typed remedy (an action kind plus the references it names) and a typed location (the
     native part kind plus its native identity: stage, entry list and index, or filter or order index). Both are
     added alongside the existing fields and survive pickling (`_rebuild_query_type_error`). `reworded()` is not used.
     — (codex)
   - `core.errors` keeps rendering the JSON text exactly as today, and goldens pin it byte for byte.
   - `lang` holds the SQL renderer.
   - Each converted raise site passes the typed values instead of free text. A site whose advice holds no
     JSON-query term keeps its text.
   - Rejected: rewriting message strings, or a per-class table in `lang`. Both leave two texts to keep in step by
     hand, and the class alone doesn't decide the advice (`TimeAxisError` has three).
   - A remedy's references are typed: a native entry (its kind and index) or a field path. The JSON renderer spells
     them as today; the SQL renderer spells an entry as the statement wrote it and a field path as `alias.field`.
     — (user)
4. **Back-references.** — (codex)
   - `Conversion` carries, for each native query it emits (stage name included), the statement part behind each
     entry it writes: dimensions, time dimensions, metrics, filters, the `HAVING` conjuncts and order entries,
     hidden filter-only values traced to their condition. This holds through CTEs, subqueries and set-operation inputs.
   - The SQL renderer maps an error's typed location through it. A location with no single part is left out; a
     minted name is never shown.
5. **Where refusals are re-rendered.**
   - `execute_slayer_sql` (run, dry run, explain), `describe_slayer_sql` and `_typed` catch `QueryTypeError` from the
     engine and raise the same error rendered for the statement.
   - The parameter-type probes in `_parameter_types` keep their deliberate silent fallback.
   - Every SQL door runs through these functions (`lang/entry-point`), so none renders on its own. — (codex)
6. **Principle 17**, added to `architecture/system.arc42.md` §3 verbatim: "17. **Errors speak the query's
   language**: a refusal names its place and its fix in the language its query was written in.
   [enforced: test:tests/test_law_errors_speak_query_language.py]" — (user, approved wording)
   - The law test checks three things: no `QueryTypeError` raise site passes free-text advice or a location naming a
     JSON-query key the statement doesn't spell; every remedy and location kind has a SQL rendering; and no SQL
     rendering names such a key.
7. **The engine's binder binds statement placeholders.** — (user)
   - `lang` leaves `{name}` in the native text and marks each native query it lowered without `native_names` as
     reading its placeholders as statement values.
   - For a marked query, the one binder (the `slayer/core/syntax.py` bind path behind `apply_variables_to_query`)
     spells a string value as a string literal, a number or boolean as itself, and a list only in the list slots.
     Precedence stays the engine's four layers.
   - The marker travels as part of the converted queries the engine runs. It is not a key a user's query object
     accepts, so it never becomes JSON-query input.
   - Rejected: `lang` binding before lowering, like `$1`. That needs the engine's variable layers (stage, outer,
     dataset defaults) re-implemented in `lang`.
   - The binder binds a joined population's `on` conditions too, for statements and native queries alike: they are
     Mode-B text. — (user)
8. **Unquoted `{name}` is a typed literal, and string literals stay verbatim.** — (user)
   - Chosen over `'{name}'` binding inside strings. This keeps SQL's rule that a quoted literal is never substituted
     (`?`, `:name`, `$1`), so statements whose strings hold braces keep working. It also matches apache/ossie#648,
     whose proposed placeholder is an unquoted `$name`, and the vendored spec, which defers parameterization
     (`relational_semantics.md` §13.2).
9. **A numeric string is text, as with `$1`.** — (user)
   - Chosen over number-if-numeric, which would silently bind `"007"` as `7` with no way to quote it.
   - The breaking delta is noted in proposal.md.
10. **The quoted look-alike warning.** — (user)
    - The warning kind is `variable_in_string`, one per variable name.
    - It is raised in `lang` while reading string literals, against the variable names the run receives plus its
      `WITH (variables = …)` names. Dataset defaults don't count: a statement's own literal can't mean those.
    - It is surfaced twice: as a Python warning and on the response (core §3.6).
11. **DEV-2731 closes on merge, not as a duplicate now.** — (user)
12. **`<datasource>.time_spine` resolves**, because `inspect` shows the spine by that id. — (default)
13. **`inspect` shows a dataset's semantic model** whenever a document declares the dataset, independent of
    instructions, through a name lookup separate from `_model_context`. — (codex) (default)
    - A dataset no document declares shows none, as in `datasets_summary`.
14. **Aliases stay unlisted** in every discovery surface. — (default)
15. **The look-back line** ("a look-back window still reads rows `WHERE` excludes") goes into `help:sql` and
    `docs/interfaces/slayer-sql.md` › Worth knowing, from the issue's notes. — (default)
16. **Ossie refusals stay as they are.** `OssieL2RefusalError` and `OssieQueryError` are not `QueryTypeError`s and
    are not re-rendered. The tests assert this. — (codex)
17. **The test matrix** covers: the alias clash with and without `data_source`, snapshot metadata on both wires,
    Flight, query-backed variables, `WITH (variables = …)`, `native_names`, CTE and set-operation locations, describe,
    `ossie`, pickling of every concrete error family, and a printer round trip for `{name}`, a regex brace, a quoted
    literal and an `IN` list. — (codex)
18. **Codex #3 is kept as written.** Codex said the alias rules differ between Postgres and Flight. They don't in code:
    `read_store` serves both wires, and `schema_aliases` gives both every name. Decision 1's test covers both wires.
    — rejected (codex)

## Risks / Trade-offs

- [The raise-site conversion misses a site] → The law test scans every `QueryTypeError` raise site, so a missed site
  fails CI.
- [JSON text drifts while converting a site to typed values] → Byte-identity goldens for every converted site,
  through the existing raise ledger (`tests/_dev1871_raise_ledger.py`) and the native-wording tests.
- [The statement-value marker leaks into a user's JSON query] → It is never a field of the query input schema. A test
  asserts that a JSON query carrying it is refused, per core §3.8.
- [A numeric string that used to compare as a number against a numeric column now compares as text] → DuckDB and
  Postgres cast it, as `$1` already shows. Stricter databases refuse it. The change is listed as breaking for
  statements, and `help:sql` says to pass a number.
- [An alias named like a model on another datasource surprises a reader] → The per-dataset rule and its scenario,
  plus `data_source` narrowing.
