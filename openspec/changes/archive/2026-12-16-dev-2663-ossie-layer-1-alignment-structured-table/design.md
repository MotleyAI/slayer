## Context

See proposal.md for the motivation. Current state (plan-time survey):

- **Layouts.** Both built-in stores already load and save flat and split model documents.
  - The resolver and splitter are in `slayer/storage/stored_layout.py`: `resolve`, `Workspace.plan`, `file_name`, `iri_of`.
  - The datasource model is forced split (`stored_layout.py:658`). `create_semantic_model(datasets=…)` creates split models. Saved, created-from-content and imported texts are stored verbatim.
  - There is no layout switch. `slayer import-osi` refuses a dataset document (`slayer/ontology/documents.py:23`) and checks a split model document unresolved (`slayer/osi/importer.py:567`). `export_osi` always merges into one flat document.
  - The vendored PR 827 schemas (`tests/fixtures/ossie_pr827`, pinned at `724d6f5`) are byte-identical at `bb216ab`.
- **Source.** `source` is typed `str` in `slayer/core/semantic_model.py:93` and `slayer/osi/models.py:97`, with `str(...)` casts at `slayer/osi/exporter.py:87`, `:168` and `:617`, and in `slayer/osi/importer.py:538`.
  - Strings are read by `slayer/sql/ossie_source.py` (`parse_source`, `source_table`) and written by `ossie_source`.
  - `core_source`, `stored_source` and `_names_source` are in `slayer/storage/document_mapping.py:305-328`, and digests in `slayer/sql/ossie_dialects.py:126`.
- **`OSSIE_SQL_2026`.** The token is special-cased in:
  - `slayer/core/field_expression.py` (`portable_text`, `running_form`);
  - `slayer/storage/document_mapping.py` (`portable_form`);
  - `slayer/storage/semantic_models.py` (`_runnable_metric`);
  - `slayer/sql/ossie_dialects.py` (`select_expression`, `reader_for`);
  - `slayer/core/ossie_validity.py` (the `superseded` flag and the portable rules);
  - `slayer/core/portable_sql.py` (respelling entries);
  - `slayer/storage/ossie_render.py:570` (dropping entries);
  - `slayer/storage/agg_field_migration.py`;
  - `slayer/storage/model_metric_rules.py` (`_texts` and the reference walks);
  - `slayer/osi/importer.py:120` (`_metric_text`);
  - `DatasetMetric._require_portable_text` (`slayer/core/models.py:785`).
- **Labels.** SLayer's display label is mapped to and from Ossie field `label` (`semantic_models.py:190`, `document_mapping.py:562`, `ossie_render.py:630`). The metric label and field `hidden` live in the `SLAYER` payload (`slayer/core/slayer_extension.py`).
  - In 2.x, a field label set through the tools was written to core `label`, and a `SLAYER` entry only when the entity had SLayer-only content (`v2.3.0` `document_mapping.py:136`, `:254`).
  - The current stored format (DEV-2463, DEV-2547) has not shipped in any release; `v2.3.0` does not contain it.
- **Hidden.** Field `hidden` is listing-only: it is read by inspect, search, REST, GraphQL and the facade. It also refuses a stored query's extension field (`slayer/storage/extension_fields.py:173`). Metrics have no `hidden`. `visible_model_metrics` (`model_metric_rules.py:361`) hides model metrics that read hidden datasets.

## Goals / Non-Goals

**Goals:**
- One reader per concept: one source reader for both shapes; one definition of "portable" (top-level `sql` only); one mapping table between SLayer attributes and Ossie keys; one listing-visibility predicate for fields and metrics.
- Close every DEV-2663 strict expected failure (`tests/test_osi_schema.py` ×3, `tests/test_dev2243_corpus.py` `GAPS`, `tests/test_dev2243_import.py[dataset_sources.yaml]`).

**Non-Goals:**
- apache/ossie PR 712 (case-insensitive dialect and vendor names): not merged. PR 1004: open and non-normative.
- Query-time dataset-surface constructs (DEV-2464). The upstream multi-file resolver expected failure (DEV-2484). Layer 1 expression semantics (DEV-2664).
- Structured sources from SLayer's own writers (decision 5).
- dbt and Cube mappings to the new attributes, such as Cube `folders` → `group_labels` (decision 4).

## Decisions

1. **Layout rule (user).**
   - New models SLayer creates are split: the datasource model and `create_semantic_model(datasets=…)`. Saved, created-from-content and imported texts keep their shape, an existing model keeps its shape, and a dataset added to a model follows its shape.
   - A per-model `layout: flat | split` on create and edit semantic model, on every surface, the datasource model included, converts a stored model.
   - Rejected: flat by default (B), which turns an ingested datasource model into one large file and reverses DEV-2484's motivation. Rejected: a store-wide setting (C), since layout is a per-model property and C still needs a conversion path.
2. **Split import and export (user).** Both directions. Export defaults to `flat`, whose output is unchanged. Rejected: import only (B), which loses the layout on a round trip; neither (C), which leaves SLayer unable to import the shape it proposed upstream.
3. **Labels of documents stored before this release (user; reopened, then gated by datasource).**
   - SLayer's display label is Ossie `display_name`; Ossie `label` is a categorization with no SLayer meaning (spec.md:331-332).
   - For a datasource whose config is below version 5, a field `label` with no `display_name` is copied into `display_name` in memory, keeping `label`. `slayer storage upgrade`, or the datasource's first document write, persists the copy for every document and sets `DatasourceConfig.version` to 5 in one journalled folder write.
   - Rejected: moving `label` (loses an author's categorization). Rejected: gating on an old `SLAYER` payload (a 2.x document can carry SLayer-set labels with no `SLAYER` entry). Rejected: a permanent `display_name`-else-`label` fallback (non-Ossie for every future import).
   - The check reads the stored config version, before the in-memory config migration runs.
4. **Extended-metadata attributes (user).**
   - First-class on `DatasetField`: `group_labels`, `default_aggregation`, `default_time_granularity`, plus the existing `hidden` and `label`.
   - On `DatasetMetric` and `ModelScopedMetric`: `label`, `hidden`, `group_labels`, `desired_direction`. `ModelScopedMetric` gains `label` too (codex).
   - All are settable on every surface and shown by inspect and search. Importers are unchanged. Rejected: carry-only (B); only metric `hidden` first-class (C).
5. **SLayer's writers emit string sources (user).** Ossie does not prefer either shape: PR 704 and `docs/spec_changes.md` call it additive. apache/ossie-converters still requires string sources (ossie-converters#180 is open). Rejected: structured for every new source (B); structured from live names only (C), a rule chosen by origin.
6. **Extended metadata never change results (default, Ossie spec.md §Extended Metadata: "MUST NOT change query results").** `default_aggregation` does not feed `allowed_aggregations`, `default_time_granularity` does not feed `granularity`, and nothing in binding, planning or SQL generation reads them.
7. **Core keys, not `SLAYER` (default; stored-format: "each Ossie construct is stored as Ossie defines it").**
   - Field `hidden` and the metric label leave the `SLAYER` field and metric payloads, and are written as `extended_metadata.hidden` and `display_name`. The payload stays at version 4: that shape never shipped, and the format-freeze corpus is regenerated in the new shape.
   - A payload that holds them (version 3 from 2.x, or a version 4 written by a pre-release build) is still read, and a save of the entity writes them in core.
8. **Ossie `label` is shown read-only (default).** It goes into `meta.osi_label` beside `meta.osi_ai_context`, so inspect and search show it and a save never writes it back.
9. **The hidden-field refusal in stored-query extension fields is lifted (default, Ossie spec.md §Hidden: "can still be queried and referenced by name"; codex: access-hidden stays refused).**
10. **Closed vocabularies (default, Ossie schema enums and `additionalProperties: false`).** An unknown value, an unknown key and a property on the wrong kind of entity are refused at load, save, import and assignment (core P9).
11. **`OSSIE_SQL_2026` entries are opaque (default; Ossie spec.md §Dialects and line 1080, upstream `validate.py` :2240, :2306 and #884).**
    - The portable rules skip them.
    - A non-portable dataset-metric qualifier that names another dataset, or an unknown name, is a warning. A qualifier that is a declared field, or a path starting with `source`, is accepted.
12. **An opaque entry still runs as a readable dialect entry (default; codex finding 2 rejected in part).**
    - Read with SLayer's reading of Ossie SQL, it is a candidate of the "any readable entry" step, after `sql` and `ANSI_SQL`, with no priority of its own.
    - Ossie lets an implementation ignore an opaque dialect, but the issue says "treated like any other dialect", and SLayer translates every readable dialect entry. Ignoring it would break stored fields that run today.
    - Saving, through the dataset tools, a field whose only form is such an entry is refused like any non-native entry, saying to write it in `sql`.
13. **No migration for `OSSIE_SQL_2026`-only entries (default).** Ossie's reinterpretation applies to every `0.3.0.dev0` document. The stored upgrade rewrites only unambiguous earlier syntax. Query results are unchanged, because the entry still runs.
14. **Model-metric rules read only runnable texts (codex).** Reference, cycle and save-time model-metric checks read `sql` and the entry the metric would run, never refusing over a non-portable entry's text. A metric whose only runnable form names an unreachable dataset loads and is reported not evaluable (corpus `harvested/c5158d8027e8.yaml`).
15. **Structured source (default, Ossie spec.md §Source).**
    - The document entity is the carrier (system P14), so `SlayerDataset` gets no shape field.
    - One reader turns both shapes into the table a query reads. Save rewrites `source` only when the table or query it reads as changes, and then keeps the stored shape. The digest covers either shape.
    - An unsupported `kind` is refused. There is no part-count check beyond what string sources get. Tools show `sql_table` minimally quoted.
16. **Layout switch is an explicit conversion (codex).** `flat` clears every reference and deletes its dataset documents. `split` materializes every dataset and references it. Both run as one journalled folder write planned after the lock is taken.
17. **Split import keeps file names (default; PR 827: "the file names are the splitter's choice").** A name the datasource folder already holds for another document gets a store-derived name with its `iri` rewritten. The resolved document is unchanged, and every rewritten `iri` points at its final file (codex).
18. **Split export never overwrites (default; spec.md §Migrating: "never silently … overwrite a file when splitting").** It is YAML only, and file names follow the stored file-name rule.
19. **Metric `hidden` uses the listing predicate fields use (codex).**
    - One predicate is applied in inspect, search indexing and rendering, `datasets_summary`, REST, GraphQL offered members and the facade catalog.
    - `visible_model_metrics`' transitive hiding through hidden datasets is unchanged. Access filtering stays separate (storage P2).
20. **Vendoring (default).**
    - `tests/fixtures/ossie_pr827` is re-pinned to `bb216ab`; its two schemas are byte-identical, so only the provenance changes.
    - The PR's `examples/tpcds_split/` and `examples/tpcds_semantic_model.yaml` are vendored beside them, for the split-import scenario.
21. **The corpus oracle follows Ossie (default).** `tests/test_dev2243_corpus.py` `_expression_text` encodes the old rule, with an `OSSIE_SQL_2026` entry before `ANSI_SQL`. It is aligned to the new candidate order, as a consequence of Ossie's rule.
22. **Touched docs are brought up to date (default).**
    - The lock path in `docs/configuration/storage.md`: the code uses `semantic_models/<ds>/.write.lock`.
    - `expression.dialects` in `docs/upgrading/stored-format.md`.
    - The storage path in `docs/upgrading/2.0.md:859`.
23. **Codex finding 4 rejected.** Codex proposed migrating only `SLAYER` payload labels. Field labels have always been stored in core `label`, so that rule would drop every SLayer display label.
24. **Codex findings 1, 3, 5–10 folded** (decisions 4, 9, 14–19, plus the test matrix in tasks.md).

**Architecture.**
- Principles that bind: system §3 P4 (sqlglot AST: a structured source becomes a `Table` of quoted identifiers), P6, P11 (closed vocabularies refused at save), P14 (the document holds the source shape), P15 (source parts travel as parts); core P8 and P9; storage P2, P3 and P3.1; importers P1.
- The work stays inside `core`, `sql`, `storage`, `engine`, `importers` and `surfaces`, along existing arrows. No model or arc42 edit is expected; the enforcement bundle confirms it.
- The new spec `models/extended-metadata` sits under the cross-cutting `models` group.

## Risks / Trade-offs

- [The first write after the release touches every labelled document of a datasource] → It is one journalled write, idempotent, and run once. `slayer storage upgrade --dry-run` shows the diff.
- [A document imported into a datasource that has not yet been upgraded] → The first write runs the copy before storing the import, so the import is never copied.
- [Refusing a tool-saved `OSSIE_SQL_2026`-only field] → The error says to write the text in `sql`. Documents keep loading by translation.
- [Changing the unreleased version-4 payload shape in place] → No release wrote it. Payloads that still hold the old keys keep reading.
- [GraphQL does not offer hidden members] → This is today's rule for hidden fields, kept for metrics. Every other query surface answers them by name.
