## Context

See proposal.md for the motivation. The state this design starts from:

- About 60 internal names carry the `__slayer_` prefix, in six namespaces shared with user names: a dataset's fields, relationship path tokens, dataset identities, emitted SQL identifiers, expression and SQL text, and query variables.
- The names are kept apart from user names only by refusing the prefix in the one name check (`core/names.py`), in the Mode B grammar (`core/syntax.py`) and for query variables (`core/query.py`).
- A few sites read a role back from a spelling: `keys.token_anchor` and the `SPINE_TOKEN` comparisons; `models.read_by_reader` and the reader checks in `storage/ossie_render.py`, `engine/field_dependency.py` and `engine/binding.py`; `engine/joined.py` (`_readable` hides every prefixed field); `sql/scope_check.py` (`_star_exports` trusts a prefixed name); `core/query.py` and `graphql/members.py` (prefixed query variables are dropped); `engine/definitions.py` (a regex finds reader names in messages).
- Fresh naming already exists in places: `naming.identity_token`, `naming._joined_column`, `sql/mode_a_variables.py`, `sql/sql_template.py`.

Symptom, cause and grounding: the refused name is one instance of a structural cause, internal names sharing namespaces with user names under a reserved spelling. Core principle 4 forbids "a reserved name bending an existing kind's contract"; the fix removes the reservation instead of narrowing it.

Principles that bind this change: core P4, P8, P9; system P4 (minted identifiers enter SQL as identifier nodes), P11 (no new query-time failure), and the new system P16.

## Goals / Non-Goals

**Goals:**

- No role is read from a name's spelling anywhere in `slayer/`.
- Every internal name is distinct from every declared name it can meet, by construction.
- Emitted SQL, result keys and messages are unchanged for a model that declares no `__slayer_` name.

**Non-Goals:**

- An undeclared physical column that shares a spelling with a minted column projected beside a star (`SELECT rows.*, … AS __slayer_row_id`). SLayer does not know undeclared columns without the live schema; the collision exists today and stays. (user)
- Other reserved words: `agg`, `metric`, `time_spine`, the `source` qualifier, GraphQL's own names.
- Any stored-format migration.

## Decisions

1. **How internal names stay apart: typed path hops, fresh minting elsewhere.** (user) Options weighed: fresh minting everywhere; typed path hops with fresh minting elsewhere; typed everywhere in memory (own key kinds for hidden fields, a typed dataset id); escaping user names at the load boundary. Taken: the second. A path token sits in a frozen key and is read with no context (`token_anchor`), so only a type can carry its role; a field or a dataset identity always has its owner in hand, so minting against the owner's names is complete there. Escaping was dropped because it gives a name two spellings that every output path must decode.

2. **One minting door.** A new module in `slayer/core` holds the only `__slayer_` literal and one pure function of a base and the taken names: it returns the prefixed base, or that with a numeric suffix until no taken name equals it, comparing without case. Because it is pure, a site that must recompute a name (the row identity where a key is built and where the relation is numbered) gets the same name from the same owner; where the taken set is not the same at both sites, the name is allocated once and the mapping is carried. (default; folds codex findings 2, 3, 4)

3. **Namespaces and their taken sets.**
   - *Path tokens*: anchor, spine and product hops become typed elements of a path in `core.keys`; a path is a tuple of names and typed hops. Display text and SQL alias text come from the hop's type and keep today's spellings.
   - *A dataset's fields* (source and measure readers, portable-definition readers, window fields, row identity, list position, regroup cell and mask fields): minted against the dataset's field names, and its fields' physical column names where the name is emitted as a column. The role is data on the field; every check that tested a prefix reads that data.
   - *Dataset identities* (stage, spliced stage, joined relation, set relation, list child): minted once against the declared dataset names of the query's bundle and its stage lists; the one mapping feeds displays, respelling, dependency analysis and SQL generation.
   - *Emitted SQL identifiers* (window, nested-window, producer and identity columns, untrusted-projection columns, profiling key aliases, dialect-local column and table aliases, the spine alias): allocated once per relation or statement part against the names in scope there, and the mapping is carried to every definition and read.
   - *Text placeholders* (Mode B stand-ins in `core/ossie_validity.py`, `storage/ossie_render.py`, `lang/lower.py`, `sql/sql_expr.py`; legacy-grammar tokens; Cube markers; the type-probe table; `sql/mode_a_variables.py`; `sql/sql_template.py`): minted against the names in the text they are placed in.
   - *Query variables* (`graphql/translate.py`): minted against the query variables of the datasets the schema is built from and the client's variables.
   (default; folds codex finding 5)

4. **`scope_check` is told what was minted.** `_star_exports` stops trusting a name by its prefix and receives the column names the statement minted. (default; codex finding 6)

5. **Query variables are in scope.** (user) Options: include, or leave the variable reservation. Taken: include, so no reservation is left and the law test needs no exception. A `__slayer_` variable then falls under the existing GraphQL rule for every variable starting with `__` (exposed with a default, `needs a variable` without).

6. **No reversible variable mapping for GraphQL.** rejected (codex): finding 1 asked for a mapping between external and saved variable names because GraphQL cannot name a variable starting with `__`. The schema spec already defines that case for every `__` variable, so no mapping is needed. Its other half, allocating against dataset and client variables, is decision 3.

7. **System principle 16, enforced by a law test.** (user) Options: a system principle with a law test, or no principle. Home weighed: `system` or `core`; taken `system`, because mint sites span seven nodes and an element's principles bind only its descendants. Wording, to add to `architecture/system.arc42.md` §3: "16. **Internal names are minted, never reserved**: a name SLayer mints is distinct from every declared name it can meet, and its role is data, never read from its spelling. [enforced: test:tests/test_law_minted_names.py]" (user, approved wording). The law test is an AST scan of `slayer/` that fails on any string literal containing `__slayer_` outside the minting module.

8. **Axiom 1 edit.** In `architecture/semantics.arc42.md`, Axiom 1, the sentence ending "only as an internal generated-SQL join alias (`__slayer_` prefix reserved)." becomes "only as an internal generated-SQL join alias." (user, approved wording)

9. **Spellings are kept.** An internal name takes a suffix only when a declared name it can meet has its spelling, so goldens do not change. (default)

10. **One name rule.** Query names and aliases lose the refusal with dataset, field, metric and relationship names, since all go through `name_rule_problem`. (default)

11. **Ingestion and importers accept the names.** No skip remains for the prefix. (default)

12. **Existing tests that pin the old behaviour are aligned.** (user) `tests/test_models.py` (two prefix-rejection tests accept), `tests/test_syntax.py` and `tests/test_dev2101_grammar_parse.py` (a `__slayer_` identifier parses), `tests/test_stored_format_names.py` (the four `reserved-*` cases load live and are authored), `tests/test_reserved_query_variables.py` (the variable saves; file renamed), `tests/gql/test_names.py` and `tests/gql/test_member_types.py` (the reserved-variable tests follow the delta specs), `tests/test_cube_boundaries.py` (a cube named `__slayer_x` imports; the test is removed if no name is refused any more), `tests/test_create_ingest_idempotent.py` and `tests/test_ingest_internal_tables.py` (the `__slayer_reserved` table is ingested; each test keeps its purpose with another cause of a skip), and tests building a path with the string tokens (the typed hop replaces the string).

13. **More docs than first listed.** `docs/concepts/semantic-models.md` and `docs/upgrading/stored-format.md` also describe the prefix as reserved or inert. (codex finding 7)

14. **`mode_a_variables` moves to the door**, which compares without case. (codex finding 8)

15. **Change id.** The branch name gives an id with consecutive hyphens, which OpenSpec refuses; runs of `-` are collapsed to one, and the `la:pr` skill's rule gained "and collapse runs of `-` to one". (user, approved wording)

16. **Four scenario titles keep their old wording.** OpenSpec keys a scenario by its title and refuses a MODIFIED requirement that drops one, so "A reserved-prefix name loads inert", "Authoring a reserved-prefix name is refused" (`models/stored-format`), "A stored dataset with a reserved variable" and "A reserved variable gets no stand-in" (`graphql/schema`) keep their titles while their bodies state the new behaviour. The body is normative. (default)

## Risks / Trade-offs

- [A mint site is given an incomplete taken set, so a collision survives] → The law test forces every internal name through the door, where the taken set is a required argument; the "declared name equal to each generated name" scenario collects the names actually minted for a corpus and declares each one.
- [A name is minted twice from different taken sets and the two results differ] → Decision 2: recompute only from the same owner, otherwise allocate once and carry the mapping.
- [A typed hop reaches code that treats every path element as text] → Paths are typed as names or hops, so `basedpyright` reports each such site; kind dispatches fail closed (core P4).
- [The inert-load path has another cause than the prefix] → Task 3.2 checks before removing it; it stays for any other cause.
- [The undeclared-column collision stays] → Non-goal, recorded above.
