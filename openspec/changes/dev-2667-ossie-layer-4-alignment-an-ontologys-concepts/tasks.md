## 1. Tests first (pr-tests)

- [x] 1.1 Recognition and writing tests (spec: Ontology and mapping documents are recognised by Ossie's keys). Cover:
  - every vendored ontology example saves as an ontology;
  - `edit_ontology` add, replace and remove of a concept by `name`, on the Python storage API and MCP: the stored text lists it under `concepts` with `name`, and the rest of the text is byte-unchanged;
  - a relationship edit still takes `{concept, relationship}`;
  - the compact concept graph names each concept in `name`.

  Verify: they fail on the current code.
- [x] 1.2 Old-shape tests (spec: The ontology shape before Ossie 0.3.0 is refused). Cover:
  - a save through the storage API, client, CLI, REST and MCP is refused with the one reason naming both renames, and nothing is stored;
  - an import of a folder holding an old-shape ontology refuses it and imports the rest;
  - a stored old-shape ontology, written straight into the YAML and SQLite backends, is listed, inspectable with the reason, reported unloadable on load, deletable, and refused on edit; a mapping targeting it is unresolved naming it; its stored bytes are unchanged after loads.

  Verify: they fail now.
- [x] 1.3 Verbalization tests (spec: Ontologies are checked when saved, the three new scenarios), plus:
  - a unary relationship (`{Concept}` only);
  - a second pattern checked on its own;
  - a pattern with no placeholder (every role missing);
  - `{_}`.

  Assert the rule directly; the vendored validator predates apache/ossie #1014. Verify: they fail now.
- [x] 1.4 Mapping-pair tests (spec: At most one mapping relates a semantic model and an ontology). Cover:
  - a second mapping refused, with the refs differing only in identifier case, naming the stored one; the same refusal on import and on an edit that changes a ref;
  - a replace under the mapping's own name accepted;
  - another datasource accepted;
  - embedded `ontology_mappings` with two maps of one semantic model refused whole, with nothing stored;
  - stored duplicates, written straight into a backend, each unresolved naming the others.

  Verify: they fail now.
- [x] 1.5 `people.*` tests (design decision 3), seeded on SQLite and DuckDB:
  - `test_every_example_is_accepted` and the byte round-trip include the trio;
  - concept queries over `Employee.reports_to` through the `manager` role name, the filtered unary flag, and the `ExitEvent` compound identifier;
  - `Employee.reports_up_to` refused naming `recursive` with no database read;
  - the self-report `requires` rule as a data check, finding a seeded violation.

  Verify: they fail now.
- [x] 1.6 Corpus alignment in the tests:
  - `tests/_dev2474_fixtures.py` `example()` reads `EXAMPLES`; check every caller;
  - remove the DEV-2667 strict xfails (`tests/test_dev2474_export.py`, `tests/test_dev2474_document_text.py`, `tests/test_dev2474_upstream_oracle.py` and its `_RENAMED_KEYS`);
  - the oracle driver picks the ontology schema by a root `concepts`.

  Then rename the old keys in inline ontologies across the ontology tests and fixture builders (`component()`, `ontology_text()`, …). Correct the synthetic `verbalizes` patterns the new rule refuses (such as the `{_}` builder), keeping every expected result. Verify: only keys and pattern text change in existing tests (any other change goes to the user for approval first).

## 2. Keys (slayer/ontology)

- [ ] 2.1 Name the root key and the concept-name key once in `slayer.ontology` and route every reader and writer through them (design decision 5): `Ontology.of`, `ontology_problems` and its helpers, `document_kind`, `ontology_reasons`, `edited_ontology` and its helpers, `ontology_render`, `StorageBackend.save_ontology_text`, `slayer/osi/importer.py`. Update the `edit_ontology` MCP field descriptions. Verify: 1.1 passes, and no other site in `slayer/` names `"ontology"` as a document key.
- [ ] 2.2 The shared old-shape reason (design decision 6), used by the save path, the importer, stored-ontology loading (a new `load_ontologies`, read by `ontology_use`), inspect, datasource scopes and mapping resolution. Verify: 1.2 passes, and storage's `tests/test_law_load_never_writes.py` still passes.

## 3. Checks

- [ ] 3.1 The verbalization rule in `ontology_problems` (design decision 10). Verify: 1.3 passes.
- [ ] 3.2 The mapping-pair check in the mapping save path, plus duplicates already stored reported unresolved (design decisions 7 to 9). Verify: 1.4 passes.

## 4. Corpus and packaged schema

- [ ] 4.1 Copy `tests/fixtures/ossie_corpus/ontology/ontology.json` to `slayer/ontology/schemas/ontology.json`. Verify: `test_the_packaged_schemas_are_the_vendored_ones` passes for every schema.
- [ ] 4.2 Delete `tests/fixtures/ossie_pre_freeze/`, its `living-architecture.yaml` exemption (and any pyproject exclusion naming it), and `tests/test_ossie_pre_freeze_copy.py`. Verify: no reference to `ossie_pre_freeze` remains (`git grep`), `poetry run la-arch-check` passes, and 1.5 and 1.6 pass.

## 5. Docs

- [ ] 5.1 Write the new keys in `docs/concepts/ontologies.md`, `docs/reference/mcp.md`, `docs/concepts/search.md` and `docs/osi/osi_import.md`. Add one sentence to `docs/concepts/ontologies.md` saying an old-shape document is refused, and update `docs/interfaces/ossie-compliance.md`'s Layer 4 statement if it names these gaps. Verify: `git grep` shows no `- concept:` ontology entry or root `ontology:` list in `docs/`.

## 6. Finish

- [ ] 6.1 Run the local test scope (`la-affected-tests --base <PR base>` plus every test reading the corpus or ontology fixtures), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline) and `poetry run la-arch-check`. Verify: all pass.
