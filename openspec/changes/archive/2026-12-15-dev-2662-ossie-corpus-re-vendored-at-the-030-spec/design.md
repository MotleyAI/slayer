## Context

See proposal.md for the motivation. Current state:

- `scripts/ossie_schema_drift.py` defines the managed set (`MANAGED_FILES`, `MANAGED_DIRS`, `_is_managed`) for `--vendor`. Its drift check (`main()`) walks only the provenance `files`, so a vendored file upstream deleted is a 404 (exit 2), and an upstream addition is invisible.
- The default `--vendor` also writes the schema copies the package ships (`slayer/ontology/schemas/`).
- The gate's reader (`tests/_ossie_case_scripts.py`) knows `executeLower` and `executeExpand`. Upstream's new Layer 3 scripts use `executeJson`, which fails collection.
- Plan-time probe (upstream `c1ea0dd`, 2026-12-14): the in-process gate suites gave 92 failures and 16 collection errors. With the corpus vendored in place and the packaged `ontology.json` held, the 175 corpus- and ontology-reading test files gave 593 failures and 49 errors. About 450 of those come from ontology feature tests whose fixtures are upstream's renamed Layer 4 examples. Refreshing the packaged `ontology.json` fails 703 ontology tests; refreshing `ossie-schema.json` alone fails only its identity check.

## Goals / Non-Goals

**Goals:**
- One-commit corpus at upstream `main` HEAD, after the freeze, with the drift check exiting 0 at `--ref <that commit>`.
- Every gap visible as a strict expected failure naming its layer issue, and ontology feature coverage kept live.

**Non-Goals:**
- Fixing any layer gap (DEV-2663, DEV-2664, DEV-2665, DEV-2666, DEV-2667).
- Re-pinning to the RC1 or release tag (DEV-2669).
- Fixing the pre-existing BigQuery nightly failure (DEV-2669).
- The packaged `ontology.json` refresh (DEV-2667).
- Comparing a JSON-binding case's `expression` and `sql_name` (DEV-2666, with the JSON binding surface).

## Decisions

1. **Layer 4 feature tests read a SLayer-owned pre-freeze copy (user).** The alternative was strict-xfailing about 450 ontology feature tests against DEV-2667, which would leave ontology regressions invisible until then. The copy lives in `tests/fixtures/ossie_pre_freeze/` and holds the `044de3f` bytes of exactly the files the ontology fixture helpers load, with its own `provenance.yaml` (commit and blob shas). It is exempt in `living-architecture.yaml` like the corpus, and the drift check does not cover it.
   - **Rule:** a test whose subject is an ontology feature, and that uses an example only as a fixture, reads the copy.
   - A test whose subject is "the vendored corpus loads, validates or round-trips" stays on the corpus, with strict xfails naming DEV-2667.
   - DEV-2667 points the fixtures back at the corpus and deletes the copy.
2. **The scoped re-vendor is removed (user).** `--only`, `vendor_scoped` and the provenance `scoped` key go. The one-commit corpus is enforced by a test, not by convention.
3. **The drift check takes `--ref REF`, defaulting to `main` (user).** The acceptance check is `--ref <pinned commit>`; the 0.3.0 release tag will be the long-standing pin (DEV-2669).
4. **Ontology arc42 principle 1's enforcing test carries strict xfails naming DEV-2667, with no arc42 edit (user).** The affected checks are `tests/test_dev2474_upstream_oracle.py` `test_every_example_passes_the_vendored_validator` (the `flights.ontology.yaml`, `flights.yaml`, `sap_business_partner.ontology.yaml` and `foaf_owl_import.yaml` params) and `test_every_example_is_accepted`. The principle is target-state, and DEV-2667 restores it.
5. **The drift check compares the managed set from upstream's git tree (default; structural fix).**
   - **Symptom:** a 404 reads as a fetch failure.
   - **Cause:** two definitions of the managed set, which have to agree by hand.
   - **Mechanism:**
     - One `GET /repos/apache/ossie/git/trees/<REF>?recursive=1` lists the blobs. `_is_managed` (the same rule `--vendor` uses) selects the managed paths.
     - These are compared with the provenance shas, reporting added, removed and changed files, plus listed files missing locally (codex).
     - A changed file is fetched raw at `REF` and diffed; the schema is compared in canonical JSON.
     - A truncated tree or any HTTP or URL error exits 2.
   - **Messages:** `Upstream added <path>`, `Upstream removed <path>`, `Upstream <path> drifted from <local>:` plus the diff, and `Vendored <path> is missing from the corpus`.
   - **Auth:** `GITHUB_TOKEN`, when set, is sent as a bearer token on api.github.com requests, and the workflow passes `github.token`.
   - **Rejected alternative:** treating a 404 as "removed". That patches only the symptom; additions stay invisible.
6. **Vendor at upstream `main` HEAD at implementation time (default).** The issue says "at or after the freeze"; the head at planning was `c1ea0dd`. The actual commit is recorded in `provenance.yaml`.
7. **The packaged `ontology.json` is held at its pre-freeze bytes (default; codex, exception made explicit in the spec).** It is restored right after `--vendor`. `tests/test_dev2474_document_text.py::test_the_packaged_schemas_are_the_vendored_ones[ontology.json]` is a strict xfail naming DEV-2667.
   - The packaged `ossie-schema.json` and `mapping.json` follow the corpus.
   - The mixed state (new core schema, old ontology schema) is exercised by the existing ontology suite: the probe passed with only the identity check failing. Extra mixed-state tests were rejected (codex).
8. **The reader reads `executeJson` (default; codex, comparison defined).**
   - **Parsing:** the expected `{_| … |_} : string` text is parsed as JSON into `columns[name, expression, sql_name]` and `rows`. An error expectation is an error line, as for `executeLower`.
   - **Case shape:** a `WideCase`. The header is the `name` list in order; the rows are each `rows` object read in column order, with JSON `null` as NULL and JSON numbers compared by logical type. `expression` and `sql_name` are kept on the case for DEV-2666.
   - **Gate:** the case runs under `ossie-l3` like any wide-table case. Today the names differ, so each case is a gap naming DEV-2666, which points the check at its JSON-binding surface.
   - **Rejected alternative:** leaving these scripts unreadable. The specs require an unreadable script to fail the gate.
9. **Corpus-pinning tests are aligned in place (default).** That covers counts, the `NOT_EVALUABLE` / `REFUSED` / `UNRESOLVED` / `UNPARSEABLE` manifests, the declaration tables, and the Layer 1 spec-table manifest, wherever SLayer's behaviour is already the specified one. The specs sanction manifest updates. A test whose logic, rather than its data, must change goes to the user for approval in that stage. The probe shows one: the corpus oracle's dialect-text choice for documents with no ANSI entry, e.g. `harvested/9899247a0a77.yaml` `SUM(amount // 100)`.
10. **No check fails at collection (codex).** A module-level corpus read that fails on the new corpus is fixed, or moved into the test body so its strict xfail applies. A test asserts the gate suites collect with no error.
11. **The Layer 3 compliance claim follows the declarations (default).** A claim against a revision the gate no longer measures would be false. `docs/interfaces/ossie-layer-3.md`'s "SLayer knows of no deviation" points to the compliance page's planned list. The scenario that pinned `a09_aliases` to `area`, `revenue` now reads the expected header, because upstream rewrote `a09`.
12. **Server cells are calibrated by a dispatched run (default).** After vendoring, `ossie-compliance.yml` is dispatched on the branch (`corpus=vendored`), and each newly failing server cell is declared a gap. A strict xfail on an engine where the case passes would fail the nightly run. Failures that already exist on `main` (BigQuery, DEV-2669) are not declared here.
13. **New requirements attach to `compatibility/ossie-compliance` (default).** It is an existing cross-cutting spec, so no new capability is added. The ontology specs are untouched; DEV-2667 owns them.
14. **Attribution of gaps:**

    | Issue | Layer | Covers |
    |---|---|---|
    | DEV-2663 | Layer 1 documents | structured `source`, extended metadata, opaque `OSSIE_SQL_2026` entry, multi-file models |
    | DEV-2664 | Layer 1 expressions | GREATEST/LEAST, `invalid.txt` refusals, DAYOFWEEK/DATEDIFF/ROUND, Layer 1 spec-table rows |
    | DEV-2665 | Layer 2 | `compliance/query`, `relational_semantics.md` |
    | DEV-2666 | Layer 3 | `filters`, result bindings, the JSON binding, new codes, `wide_table` cases |
    | DEV-2667 | Layer 4 | ontology keys, ontology and mapping examples, packaged `ontology.json`, harvested ontology cases |

    A failure no issue owns: stop and ask the user.
15. **Rejected (codex): refusing absent managed directories and non-blob entries.** `_head_blobs` already refuses any managed entry that is not a regular file. A managed directory upstream deletes is a legitimate removal: the vendor follows upstream, and the drift check reports it.

Architecture: the change is in `scripts/` and `tests/`, outside the model, plus packaged data under `python.ontology`. It changes no imports and makes no model or arc42 edit. Ontology principles 2 to 6 stay enforced through the fixture copy. No `system.arc42.md` §3 principle binds, because no production Python changes.

## Risks / Trade-offs

- [Upstream moves between plan and implementation] → vendor at HEAD then, and recalibrate from the new corpus. The plan-time numbers are guidance only.
- [The fixture copy outlives DEV-2667] → DEV-2667's acceptance requires every vendored example to load, which forces the switch back. The copy's `provenance.yaml` names its pre-freeze commit.
- [GitHub API rate limits on the drift workflow] → token auth. An exhausted limit is exit 2 and never misread as drift.
- [Strict xfails asserting a broad error class (`AssertionError`) can mask a different failure of the same class] → each xfail's reason names the issue and the construct. The layer issues remove them one by one.
