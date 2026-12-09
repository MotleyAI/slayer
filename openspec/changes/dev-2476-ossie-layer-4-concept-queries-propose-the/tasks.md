## 1. Tests (pr-tests; every spec scenario becomes a test, failing until implemented)

- [x] 1.1 Feasibility, written and run FIRST against today's engine with hand-written query dicts (no ontology code): (a) a stage whose population is a `union` set query, used as the source and as the target of an `extensions` relationship; (b) a filter negating an existence test across a to-many query-local relationship; (c) a root-less query over generated stages joined by `extensions`; (d) a to-one `extensions` relationship with a declared, untrusted cardinality from a stage of distinct keys to a stage of distinct (key, value) pairs, read as a dimension and inside `count`, `sum` and `avg`. Verify each passes; if one cannot be expressed, STOP and raise it as a plan question (design.md Risks).
- [x] 1.2 Corpus: vendor into `tests/fixtures/ossie_formula/`, with provenance, `examples/people.*` from apache/ossie at `10eaa49e` and upstream's formula-parser fixtures from apache/ossie-converters at `f0afd86617ed34cb2eac207b4148469fed9aa0d5`, with each formula's recorded verdict (design.md decision 30). Verify the provenance test passes.
- [x] 1.3 Fixture: the vendored flights ontology, semantic model and mapping in datasource `flights` over small in-process SQLite and DuckDB tables: duplicate manufacturer rows, a `ROUTE.dest_airport_code` absent from `AIRPORT`, an airport no flight departs from, an airport with a NULL name, two diverted flights, NULL delays; variants declaring keys. The SAP trio likewise. Small test ontologies for `taxed_at`, `annual_income`, `Card`, the ternary `Item.sold_in_for`, `ancestor_of` and `Route.flights`. Unit tests, never marked `integration`.
- [x] 1.4 Grammar: the "One reader of the formula language" scenarios; precedence; every vendored upstream formula with verdict "read"; the four forms upstream's examples use; unparseable input. Verify they fail only for the missing reader.
- [x] 1.5 `requires` compatibility: the "Reading requires through the formula reader changes no check" scenarios, including the classification matrix and byte-equal flights and SAP findings, domains and not-checked lists captured before the change.
- [x] 1.6 Rule reading: one test per scenario of "Row rules", "Aggregate rules", "Rules derive a concept", "Several rules are unioned" and "A rule that is not evaluated has a typed reason", plus role-name variables, `path(Role)` binding, exchanged sides of `==`, a rule reading a derived concept, and each reason at both levels.
- [x] 1.7 Concept queries: one test per scenario of "A query names an ontology", "References read concepts and their members", "A concept query behaves as a query over datasets named like the concepts" and "An ontology reads as data through its mappings", each value compared with its hand-written query on SQLite and DuckDB; add duplicate links, an unmatched link, `NOT` over a unary relationship, time dimensions, order and limit, variables, quoted names, colliding and length-fitted result keys.
- [x] 1.8 Errors and reporting: "A concept query that cannot be read fails with a typed error", "Rule readings are reported and never refuse a save" on MCP, REST, CLI and the Python client, the `ontology-use` deltas (inspect readings, `not_evaluated` findings, force-clean) and the `ontology-documents` delta.
- [x] 1.9 Rewrite and access: "A concept query is rewritten into an ordinary query" and "A concept query reads only what its caller may see", including `explain` and `dry_run` output, error text and warnings for a caller who cannot see `AIRCRAFT`.
- [x] 1.10 Stored queries, refinement, conformances and SLayer SQL: "Stored queries, refinement and conformances" and the `lang/extensions` delta; the printer round trip (`tests/test_slayer_sql_round_trip.py` pattern) for a concept query and a concept stage list.
- [x] 1.11 Law tests named by the arc42 principles: `tests/test_law_concept_queries_are_ordinary.py` (the rewrite's output holds no `ontology` field and reads only datasets and stages; `slayer/sql`, `slayer/database`, `slayer/ir` and the engine's planner import nothing of the rewrite) and `tests/test_law_rules_exact_or_refused.py` (every rule form the classifier rejects is reported and refuses a query reading it).
- [x] 1.12 Codex review of the tests against this change's specs; fold findings.

## 2. Architecture (approved wording in design.md decision 8; apply verbatim)

- [ ] 2.1 Add the §1 sentence, §3 principles 5–6 and the §4 sentence to `architecture/python.ontology.arc42.md`. Verify `la-arch-check` and `npx -y likec4@1.47.0 validate architecture` pass once the code lands. If measured import edges differ from `architecture/model.c4`, stop and ask before editing the model (design.md decision 29).

## 3. Core

- [x] 3.1 `core/syntax.py`: the formula grammar as one pure-syntax entry point returning a formula tree; verify 1.4.
- [ ] 3.2 `core/query.py`: the `ontology` field on the query object, refused on a set query and on a refinement; `core/errors.py`: `ConceptQueryError` and the reason enum; verify the input cases of 1.7, 1.8 and 1.10.
- [x] 3.3 Move `requires` reading onto the formula tree (the plain subset, the single path, the check predicate), removing the Mode B reading of `requires`; verify 1.5 and the existing DEV-2475 tests.

## 4. Ontology node

- [ ] 4.1 Rule reading: name resolution, variable typing, classification of every `derived_by` entry into a row rule, an aggregate rule, a derived-concept rule or a reason, with dependency order and recursion detection; verify the pure half of 1.6.
- [ ] 4.2 The readable view of an ontology under a `StoredUse`: objects and link sources per concept and relationship from the existing mapping walk, with the mapping-level reasons; verify 1.6 and the "reads as data" cases of 1.7.
- [ ] 4.3 The rewrite: a concept query (or a list entry) to ordinary query-list entries — concept and link stages, unions with their wrapping stage, `extensions` relationships, respelled references, result keys, typed errors; text written by the canonical writer only (design.md "How the rewrite is shaped"); verify 1.7 and 1.9.
- [ ] 4.4 `not_evaluated` in `OntologyFinding`, produced for ontology saves, mapping saves and `validate_datasets`; verify the pure half of 1.8.

## 5. Engine, storage and SLayer SQL

- [ ] 5.1 Engine: run the rewrite on the submitted list before stage ordering, population inference and binding, after a refinement is merged, from the caller's `ontology_use`; verify 1.7, 1.9 and the refinement and stored-query cases of 1.10.
- [ ] 5.2 Storage and the access-filtered view: ontology and mapping saves and edits return the `not_evaluated` findings through `warnings_out`; stored queries holding `ontology` persist as written; verify 1.8 and 1.10.
- [ ] 5.3 `validate_datasets` lists `not_evaluated` findings; verify 1.8.
- [ ] 5.4 `slayer/lang`: read and print the trailing setting `ontology` (only with `native_names = TRUE`); verify 1.10 and the existing printer and round-trip suites.
- [ ] 5.5 Population inference: a root-less query whose items anchor at sibling stages infers over those stages as datasets (`slayer/engine/population/inference.py`); verify 1.1(c), the root-less case of 1.7 and the aligned refusal tests.

## 6. Surfaces

- [ ] 6.1 Inspect: `derived_by` entries and their readings in the concept graph, markdown and json; verify 1.8.
- [ ] 6.2 MCP `query` schema field description for `ontology` within the description budget, REST, CLI and Python client pass the field and report the findings; verify 1.7, 1.8 and the tool-surface tests.

## 7. Docs

- [ ] 7.1 `docs/concepts/ontologies.md`: a "Queries by concept" section (the field, how concepts and members read, the evaluated rule forms, every reason, access, stored queries); replace "Queries do not read them"; the last line points to the compliance page. `docs/interfaces/ossie-compliance.md`: the "Layer 4" section, and `README.md`: the one line, both verbatim from design.md decision 6. `docs/interfaces/slayer-sql.md`: the `ontology` setting. `docs/reference/mcp.md`, `rest-api.md`, `cli.md`, `python-client.md` and the MCP help topics as they cover the query object. Verify every touched page is in the `zensical.toml` nav and `tests/test_doc_examples.py` passes.

## 8. Gates

- [ ] 8.1 Local test scope per the `/la:pr` flow, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), and the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`) all pass.
