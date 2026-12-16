## 1. Tests (pr-tests)

- [ ] 1.1 `tests/test_ossie_schema_drift.py`: for each vendored schema (`ontology/ontology.json`, `ontology/mapping.json`), a document of exactly its `required` root keys with `version: 0.3.0.dev0` passed to a wrapped `validate_document` is captured as a case; fails before 2.1
- [ ] 1.2 `tests/test_ossie_schema_drift.py`: an `ontology`-rooted document without `concepts` passed to a wrapped `validate_document` is not captured; fails before 2.1
- [ ] 1.3 `tests/test_ossie_schema_drift.py`: the stored harvest holds at least one `concepts`-rooted and one `concept_mappings`-rooted case declaring `0.3.0.dev0`, and every case is one of the two (no exact counts); fails before 2.2
- [ ] 1.4 Align the two approved tests from `ontology` to `concepts` roots (`test_wrap_captures_ontology_and_mapping_cases_with_their_referenced_files`, `test_schema_validation_outside_validate_document_captures_ontology_cases`); leave `test_wrap_captures_copies_of_semantic_model_documents_only` as is
- [ ] 1.5 New `tests/test_dev2685_ontology_floor_checks.py`, one test per spec scenario added to `ontologies/ontology-documents`: n-ary `OneToOne` and unary `ManyToOne` refused naming relationship, arity and multiplicity; binary `OneToOne`, ternary `ManyToOne` and unary with no `multiplicity` accepted; each empty form (`"   "`, `-- todo`, `/* c */`, `;`) refused at all five sites (document `requires`; concept `derived_by`/`requires`; relationship `derived_by`/`requires`) naming owner, key and position; `Order.nr > 0 -- positive` accepted; a refused save stores nothing (through storage, not only `ontology_reasons`); fails before 3.x
- [ ] 1.6 Calibration: `tests/test_dev2474_upstream_oracle.py` is unchanged; after 2.2 and before 3.x it fails exactly on `2f961afed395` and `8d6f24a9dd76`

## 2. Harvest

- [ ] 2.1 `scripts/ossie_harvest_plugin.py`: `is_ontology_case` is true iff the dict has root `concepts` or `concept_mappings`; update the module and function docstrings; 1.1, 1.2 and 1.4 pass
- [ ] 2.2 Re-harvest at the pin: clone apache/ossie into the scratchpad, check out the `commit` in `tests/fixtures/ossie_corpus/provenance.yaml` (772bcd4), run `poetry run python scripts/ossie_schema_drift.py --harvest <checkout>`; verify `harvested/*.yaml` and `provenance.yaml` are unchanged, `harvested/ontology/` holds 185 cases (71 ontology + 114 mapping) and `f5e95efb5018.yaml` is gone; 1.3 passes; `git add` the new case files by name

## 3. SLayer checks

- [ ] 3.1 `slayer/ontology/ontology.py` `ontology_problems`: multiplicity arity (`OneToOne` with arity != 2; `ManyToOne` with arity < 2; only an explicit `multiplicity`), messages as design.md Decision 6
- [ ] 3.2 `slayer/ontology/ontology.py` `ontology_problems`: empty rule entries at the five sites, emptiness as upstream `expression_is_empty` (default-dialect `sqlglot.parse` yields only `None`; a parse error is not empty), messages as design.md Decision 6; 1.5 and `tests/test_dev2474_upstream_oracle.py` pass

## 4. Docs and finish

- [ ] 4.1 `docs/concepts/ontologies.md` (the paragraph on rules not evaluated, ~line 95): one sentence that an entry holding nothing (whitespace, comments or semicolons only) is refused on save, as upstream refuses it
- [ ] 4.2 Local test scope per `/la:pr` (incl. `tests/test_ossie_schema_drift.py`, `tests/test_dev2474_upstream_oracle.py`, `tests/test_dev2685_ontology_floor_checks.py` and the ontology tests `la-affected-tests` prints), `poetry run ruff check slayer/ tests/ scripts/`, `poetry run basedpyright` (no new errors), `poetry run la-arch-check` all green
