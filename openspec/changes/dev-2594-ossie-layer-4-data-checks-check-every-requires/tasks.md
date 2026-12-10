## 1. Tests first (pr-tests)

- [ ] 1.1 Write `tests/test_dev2594_rule_checks.py` (SQLite and DuckDB, `make_exec_engine`/`documents_engine` fixtures from `tests/_dev2476_fixtures.py`): every scenario of › Rules are checked against the data — the seven flights rules clean (no violation, none listed), no airports, arrival before departure, a missing link, an aircraft of another carrier, a route back to its own airport, `Employee <> manager`, a subtype's objects, a subject with several links, two mappings, row-level security; verify they fail before implementation
- [ ] 1.2 Write `tests/test_dev2594_not_checked_reasons.py`: › Every rule not checked is listed with its reason — each reason (`unknown_name`, `dataset_field`, `not_functional`, `outside_subset`, `not_mapped`), `query_failed` with the database message, `unresolved_mapping`, a hidden dataset naming nothing hidden, `ancestor_of` still `not_evaluated`; verify they fail
- [ ] 1.3 Write `tests/test_dev2594_value_rules.py`: SAP `LENGTH(...)` rules checked per position with samples (› A rule over a function), the domain/annotation changes (› A checked rule that is no domain), NULL still no violation; verify they fail
- [ ] 1.4 Write `tests/test_dev2594_two_valued.py`: › Conditions are two-valued (NOT and OR over a missing link, `NULLIF` operand), entity comparison and bound-role path scenarios of › Row rules derive a relationship, each against its hand-written query; the `NOT` probe must fail on the merge base
- [ ] 1.5 Write `tests/test_dev2594_ossie_text_no_deprecation.py`: saving the flights mapping, a concept query filtering `Flight.diverted` and `validate_datasets` emit no `DeprecatedSpellingFutureWarning` and no deprecated-spelling payload; verify it fails
- [ ] 1.6 Add the inspect scenario (› Requires readings in the concept graph) and the every-surface `rule` finding scenario (Python, REST, CLI, MCP) to the existing surface tests; verify they fail
- [ ] 1.7 Ask the user's approval, naming each file and change, to align the tests pinning the old behaviour: `tests/test_dev2475_not_checked.py` (flights list → none listed; typed reasons), `tests/test_dev2476_requires_compat.py` and `tests/fixtures/dev2476_requires_before/` (the removed requirement), `tests/test_ontology_not_checked_listed.py` (its document example becomes checkable), `tests/test_dev2475_annotations.py` (`not_checked` example), and any prose-`reason` assertion; then align them
- [ ] 1.8 Codex-review the tests against this change's specs

## 2. Compiler (slayer/ontology/rules.py, slayer/core/syntax.py)

- [ ] 2.1 Two-valued atoms: every comparison, `IN` and fact carries `<operand> IS NOT NULL` for each operand; verify 1.4's two-valued tests and the DEV-2476 suites pass
- [ ] 2.2 Entity comparisons and facts with entity arguments compare every identifying value; paths from a bound role variable continue from its bound path; verify 1.4
- [ ] 2.3 `requires` readings: one reading per entry with its level (document, entity, value, relationship), its compiled check or a typed reason (role substitution for relationships, `EXISTS`/aggregates without `GROUP BY` at document level, single-variable conditions for value types); verify unit tests over the flights, SAP and People ontologies
- [ ] 2.4 Mapping expressions and formulas are read without recording legacy spellings; verify 1.5

## 3. Checks (slayer/ontology/, slayer/engine/query_engine.py)

- [ ] 3.1 `rule` check plans per ontology from `readable(use, ontology)`: concept queries for the violations (count; up to five identifier samples; document level one row when the formula fails), built as trees and written by the canonical writer; verify 1.1
- [ ] 3.2 Value checks widened to every compiled single-variable condition, per mapped position, trees not f-strings; required-link plans written from trees too; verify 1.3 and the DEV-2475 data-check suites
- [ ] 3.3 Typed `not_checked`: `ConceptQueryReason` gains `query_failed` and `unresolved_mapping`; every not-checked finding carries `reason` + `detail`, rules once per ontology; `_ontology_findings` reports a failed check as `query_failed`; verify 1.2
- [ ] 3.4 `OntologyFinding`: `rule` check kind and its `summary`; not-checked summary "… is not checked (`reason`): `detail`"; verify 1.1, 1.2 and `tests/test_ontology_checks_report_only.py`

## 4. Inspect and annotations

- [ ] 4.1 Field annotations: checked non-domain rules in `domains`, `not_checked` only for rules not checked; verify 1.3
- [ ] 4.2 Ontology inspect shows each `requires` entry as checked or with its ontology-only reason, in markdown and json; verify 1.6

## 5. Docs and gates

- [ ] 5.1 `docs/concepts/ontologies.md` › Checks against the data: the checked forms per level, the two-valued reading, what stays not checked and the typed reasons; update every `validate_datasets` reference (REST, MCP, CLI, Python) naming `rule` and the typed reasons, and `slayer/memories/help_content` if it describes the checks; verify `zensical.toml` nav unchanged or updated
- [ ] 5.2 Run the local test scope (`la-affected-tests --base main` plus the DEV-2474/2475/2476 ontology suites), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check` and `openspec validate dev-2594-ossie-layer-4-data-checks-check-every-requires --strict`; all green
