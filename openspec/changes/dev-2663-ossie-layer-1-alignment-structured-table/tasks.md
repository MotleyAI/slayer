## 1. Tests (pr-tests)

Base for `la-affected-tests`: `origin/egor/dev-2662-ossie-corpus-re-vendored-at-the-030-spec` while PR 769 (DEV-2662) is open, else `origin/main`.

- [ ] 1.1 Vendoring: re-pin `tests/fixtures/ossie_pr827/provenance.yaml` to `bb216ab` and vendor `examples/tpcds_split/` and `examples/tpcds_semantic_model.yaml` from it (design decision 20). Verify the blob shas match `gh api repos/apache/ossie/git/trees/bb216ab?recursive=1`.
- [ ] 1.2 Remove every DEV-2663 strict xfail: `tests/test_osi_schema.py` (`test_every_schema_def_is_classified`, `test_schema_properties_are_modelled[Field]`, `[Metric]`), `tests/test_dev2243_corpus.py` `GAPS` (all four documents), and `tests/test_dev2243_import.py[dataset_sources.yaml]`. Align `_expression_text` to the new candidate order (decision 21). Verify each now fails for its construct.
- [ ] 1.3 `models/table-names` scenarios: a part holding a dot (DuckDB), exact case (Postgres via `pytest-postgresql`), structured vs string naming one table, an unsupported kind refused, renaming the table of a structured source, an unrelated edit keeping the source, ingestion writing strings. Add round-trip tests for quoted parts, literal dots, case and an unchanged save (codex 1). Verify each fails today.
- [ ] 1.4 `models/extended-metadata` scenarios: upstream's spec example round-trips; a wrong-kind property and an unknown value are refused; MCP and REST set and show the attributes; a model-scoped metric label reaches result metadata; a refused assignment leaves the entity unchanged.
  - Add a hidden metric unlisted in inspect, search, `datasets_summary`, REST, GraphQL and the facade catalog, yet queryable.
  - Add a stored-query extension naming a hidden field, with an access-hidden one still refused (codex 9).
  - Add a no-result-change matrix: per key, the same SQL and rows (codex 10).
  - Verify each fails today.
- [ ] 1.5 `models/semantic-model-documents` scenarios:
  - `display_name` vs `label`;
  - an `OSSIE_SQL_2026` entry running by translation;
  - `ANSI_SQL` tried before `OSSIE_SQL_2026`;
  - the vendor metric naming another dataset loading not evaluable (c5158), with model-metric rules not refusing over a non-portable entry (codex 3);
  - an opaque entry skipped by the portable rules;
  - vendor qualifiers reported as warnings.
- [ ] 1.6 `models/field-expressions` scenarios: an `OSSIE_SQL_2026`-only field runs from a document and is refused through the dataset tools with the `sql` hint; a metric's `OSSIE_SQL_2026` entry is never its portable form; the `OSSIE_SQL_2026` entry is never respelled or dropped on re-render.
- [ ] 1.7 `models/stored-format` scenarios:
  - constructs round-trip, with the new ones added;
  - a released field's `hidden` moves to core on save;
  - every `A model's layout is switched explicitly` scenario: split→flat, flat→split→flat, mixed→split (codex 7), the datasource model, crash recovery, and two concurrent writers (codex 8).
- [ ] 1.8 `models/stored-upgrade` scenarios: a 2.3 document keeps its labels, `slayer storage upgrade` persists them idempotently, a later import is not copied, the first write persists the copy, and a released standalone dataset writes `display_name` only. Every case asserts that a load never writes.
- [ ] 1.9 `importers/osi-import` scenarios: a split folder; upstream's `tpcds_split`; out-of-folder and missing references; a version mismatch reported once; a stray dataset document; a clashing file name renamed, with its `iri` rewritten.
- [ ] 1.10 `importers/osi-export` scenarios: split export; split export → import → export reproducing the files; an existing file never overwritten; a hidden field and a labelled metric exported in core.
- [ ] 1.11 Metric metadata through every surface: create, edit, load and save of `DatasetMetric` and `ModelScopedMetric` `label`, `hidden`, `group_labels` and `desired_direction` on Python, REST, MCP, CLI and the client (codex 5).
- [ ] 1.12 Run the scope of 1.1–1.11 and confirm each new test fails for its planned reason.

## 2. Implementation (pr-implement)

- [ ] 2.1 Source: type `source` as `str | TableSource` in `slayer/core/semantic_model.py` and `slayer/osi/models.py`, with one reader in `slayer/sql/ossie_source.py` for both shapes. Remove every `str(...)` cast. The save path keeps the shape, and the digest covers it (decision 15). Verify 1.3 and the `_STRUCTURED_SOURCE` corpus checks.
- [ ] 2.2 Opaque entries: remove every `OSSIE_SQL_2026` special case listed in design Context, and add the new candidate order (decisions 11–14). In `ossie_validity`, skip opaque entries and make non-portable qualifier findings warnings. Verify 1.5, 1.6 and the `_OPAQUE_DIALECT` corpus checks.
- [ ] 2.3 Extended metadata: document models; the `DatasetField`, `DatasetMetric` and `ModelScopedMetric` attributes; one mapping table for load, save and render; `SLAYER` payload field `hidden` and metric label read-only (decision 7); `meta.osi_label` (decision 8). Verify 1.4 and `tests/test_osi_schema.py`.
- [ ] 2.4 One listing-visibility predicate for fields and metrics, applied in inspect, search, `datasets_summary`, REST, GraphQL and the facade. Lift the extension-field hidden refusal (decisions 9 and 19). Verify 1.4.
- [ ] 2.5 Surfaces: MCP, REST, CLI and client parameters for the new attributes and for `layout`. Verify 1.4, 1.7 and 1.11.
- [ ] 2.6 Layout switch as an explicit conversion in `stored_layout.py` and `folder_documents.py`, one journalled write (decision 16). Verify 1.7.
- [ ] 2.7 `DatasourceConfig` version 5 and the label copy (decision 3). The check reads the stored config version. Verify 1.8.
- [ ] 2.8 Split import (`slayer/osi/importer.py`, content classification, PR 827 resolution, file-name clash handling; decision 17). Verify 1.9.
- [ ] 2.9 Split export (`slayer/osi/exporter.py`, CLI `--layout`, Python `layout=`; decision 18). Verify 1.10.
- [ ] 2.10 Regenerate the format-freeze corpus (`tests/fixtures/format_freeze/build.py`) so it covers the new constructs, and verify `tests/test_format_freeze_corpus.py`.
- [ ] 2.11 Docs:
  - `docs/configuration/storage.md`: both layouts, the choice rule and the switch; fix the lock path.
  - `docs/concepts/semantic-models.md`.
  - `docs/concepts/datasets.md`: `display_name` vs `label`, the new attributes, the opaque entry (lines 176 and 213).
  - `docs/upgrading/stored-format.md`: the label copy, `hidden`; fix `expression.dialects`.
  - `docs/upgrading/2.0.md:859`.
  - `docs/interfaces/ossie-compliance.md`: remove the closed gaps.
  - The CLI reference for `import-osi`, `export-osi` and `layout`.
  - Keep `zensical.toml` nav current. Verify with `grep` for `.locks/` and `expression.dialects`.
- [ ] 2.12 Local test scope (`la-affected-tests` against the base above, plus the corpus, format-freeze and stored-format suites), ruff, basedpyright and `la-arch-check` all green.

## 3. Landing (pr-review)

- [ ] 3.1 PR with a green full tier, based on `egor/dev-2662-ossie-corpus-re-vendored-at-the-030-spec` while PR 769 is open, else `main`.
