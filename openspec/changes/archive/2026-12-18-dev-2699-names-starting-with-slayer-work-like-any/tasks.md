## 1. Tests first

- [x] 1.1 Write a failing test for every scenario of the six delta specs; verify each fails for the reason its scenario names (a refusal, a warning, wrong rows or a duplicate column), not for a setup error
- [x] 1.2 Write `tests/test_law_minted_names.py`: an AST scan of `slayer/` that fails on any string literal containing `__slayer_` outside the minting module; verify it fails today and lists the current sites
- [x] 1.3 For "A declared name equal to each generated name of a query", collect the generated names by recording what the minting door returns during each corpus query, never by hard-coding spellings; keep the corpus to one small query per kind of generated name; verify it runs on DuckDB and SQLite
- [x] 1.4 Align the existing tests design decision 12 lists, exactly as listed there; verify no other existing test is changed in logic

## 2. The minting door and typed hops

- [x] 2.1 Add the minting module to `slayer/core` (design decision 2); verify unit tests cover a free base, a taken base, a taken base and suffix, and case-insensitive comparison
- [x] 2.2 Replace the anchor, spine and product string tokens in `core/keys.py` and `core/relationship_walker.py` with typed hops; a path is a tuple of names and hops; verify `basedpyright` shows no new error and the "Relationships named like generated hops" tests pass
- [x] 2.3 Verify display text, result keys and SQL alias text derived from a typed hop equal today's for every golden baseline

## 3. The name rule and the load path

- [x] 3.1 Remove the prefix rule from `name_rule_problem` (`core/names.py`) and from the Mode B grammar (`core/syntax.py`); verify the stored-format, identifier-case and expression-grammar tests for authoring and parsing pass
- [x] 3.2 Find every cause of an inert load (`storage/semantic_models.py`, `storage/array_agg_documents.py`); remove the path if the prefix was its only cause, else keep it for the other cause only; verify the stored-format scenario "A reserved-prefix name loads inert" (its title is pinned by OpenSpec; its body now says it loads live) passes and say in the PR description which it was
- [x] 3.3 Remove the query-variable refusal, its typed error and the prefix filters in `core/query.py`, `engine/query_engine.py`, `graphql/members.py` and `graphql/names.py`; verify the GraphQL schema delta tests pass
- [x] 3.4 Verify ingestion and the Cube, dbt and Ossie importers accept a `__slayer_` name ("Every authoring surface accepts the internal prefix")

## 4. A dataset's fields

- [x] 4.1 Source and measure readers (`core/models.py`): mint against the dataset's field names and carry the column, its quoting and the reader kind as data on the field; `read_by_reader` and the checks in `storage/ossie_render.py`, `engine/field_dependency.py` and `engine/binding.py` read that data; verify the `__slayer_source_amount` scenario passes
- [x] 4.2 Portable-definition readers (`engine/definitions.py`): mint against the dataset's fields and replace the name regex over messages with the reader mapping; verify the `__slayer_column_0` scenario passes
- [x] 4.3 Row identity and list position (`sql/naming.py`, `sql/dialects/base.py`, `engine/compile/stages.py`, `sql/generator.py`): one function gives a dataset's name for each, called by every site that adds, keys or reads it; remove the unused `is_row_identity`; verify the `__slayer_row_id` and `__slayer_position` scenarios pass
- [x] 4.4 Window fields (`engine/definitions.py`), regroup cell and mask fields (`engine/compile/stages.py`): mint against the fields of the dataset they join; verify the corpus scenario covers each
- [x] 4.5 `engine/joined.py` `_readable` reads the field's role instead of its prefix; verify a declared `__slayer_` field of a joined relation's operand is projected

## 5. Dataset identities

- [x] 5.1 Stage, spliced-stage, joined-relation and set-relation identities (`engine/stage_ordering.py`, `engine/plan.py`, `engine/query_engine.py`): mint once against the bundle's declared dataset names and the stage lists, and feed that one mapping to displays, respelling, dependency analysis and SQL generation; verify the `__slayer_stage_s` scenario passes
- [x] 5.2 List-child identities (`core/relationship_walker.py`): mint against the declared dataset names; the child cache on the parent keys on the minted name; verify the list-child scenario passes

## 6. Emitted SQL and text

- [x] 6.1 Window, nested-window, producer and identity columns (`sql/naming.py`, `sql/field_expansion.py`, `sql/generator.py`): allocate once per relation against the names in scope and carry the mapping to every definition and read; verify the `__slayer_w_running` scenario passes and no golden changes
- [x] 6.2 Untrusted-projection columns, profiling key aliases (`engine/query_engine.py`), the spine alias and every dialect-local alias (`sql/dialects/`): mint against the names in scope of the statement part that declares them; verify the law test passes for `slayer/sql`
- [x] 6.3 `sql/scope_check.py`: `_star_exports` receives the minted column names instead of testing the prefix; verify `tests/test_scope_check.py` passes
- [x] 6.4 Text placeholders (`core/ossie_validity.py`, `storage/ossie_render.py`, `storage/legacy_grammar.py`, `lang/lower.py`, `sql/sql_expr.py`, `sql/template_type.py`, `sql/sql_template.py`, `sql/mode_a_variables.py`, `cube/refs.py`): mint against the names in the text; verify "Placeholders compare without case" passes
- [x] 6.5 GraphQL variables (`graphql/translate.py`): mint against the schema's dataset variables and the client's variables; verify "A dataset variable named like a translator variable" passes

## 7. Harnesses and docs

- [x] 7.1 Add system principle 16 to `architecture/system.arc42.md` with the wording of design decision 7, verbatim; verify `la-arch-check` passes
- [x] 7.2 Apply the Axiom 1 edit of design decision 8 to `architecture/semantics.arc42.md`, verbatim; verify `la-arch-check` passes
- [x] 7.3 Update `docs/concepts/datasets.md`, `docs/concepts/references.md`, `docs/concepts/semantic-models.md`, `docs/reference/cli.md`, `docs/reference/graphql.md` and `docs/upgrading/stored-format.md`; verify a search of `docs/` for `__slayer_` finds no text calling the prefix reserved or inert

## 8. Gates

- [x] 8.1 Verify `tests/test_law_minted_names.py` passes and every golden SQL baseline is unchanged
- [x] 8.2 Verify the local test scope passes, `ruff check slayer/ tests/` is clean, `basedpyright` shows no new error, and the enforcement bundle (`la-arch-check`, `likec4 validate`) passes
- [x] 8.3 Verify `openspec validate dev-2699-names-starting-with-slayer-work-like-any --strict` passes
