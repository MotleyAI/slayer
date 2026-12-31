## Context

See proposal.md — Why. Four sites send or parse an `sql`-mode dataset's source for the database outside a query, each reading `dataset.source_query(dialect)` raw:

| Site | Code | Today |
|---|---|---|
| Drift trial | `schema_drift._live_columns_for_sql_dataset`, `_source_tables_resolve`, `_sql_trials`, `_collect_sql_diffs` | runs the raw template; the refusal reads as drift |
| Ingest re-typing | `ingestion._retype_sql_datasets` | skips any source with a placeholder |
| Save-time trial | `query_engine.validate_sql_dataset_source` | skips any source with a placeholder |
| Unknown-type probe | `engine/unknown_types._probe` | parses the raw template; the probe fails |

Queries bind the same text through `substitute_dataset_sql_surfaces` (`slayer/ir/variables.py`) with `bind_mode_a` (`slayer/sql/mode_a_variables.py`), as `engine/plan.bind_dataset` does.

Principles that apply: live_schema P2 (one treatment per model source), system P11 (fail at save time), system P4 (database SQL built as AST — the trial wrappers are unchanged, only their input text changes), system P2 (model truth — every import used is already declared: `sql -> core`, `sql -> ir`, `engine -> sql`, `live_schema -> sql`). No arc42 or model edit.

## Goals / Non-Goals

**Goals:**
- One function decides how a source runs without variables; every site above reads it.
- A placeholder never makes a dataset read as drifted.

**Non-Goals:**
- Binding a trial with a failing query's runtime variables: only the dataset's own `query_variables` are read.
- Checking what stands inside a block whose variable has no default: no trial sees it (inherent in "blocks collapsed").
- Trial-running field expressions or filters; only the source is run, as today.
- Changing `query_engine._render_probe_dataset`, which binds a whole dataset (fields included) for the type probe.

## Decisions

1. **One bound-source function for every site, over patching the drift trial alone.** The symptom is one instance of four sites disagreeing with the query path; live_schema P2 requires one treatment. `(default)`
2. **The save-time trial runs on the bound source and refuses on a reachable rejection**, over keeping the skip for every parameterized source. Weighed: a failure under the defaults is not strictly "fails every query", and some saves that pass today will be refused; against that, a default that breaks the source breaks every query not overriding it and is itself stored definition (system P11). `(user)`
3. **Ingest re-typing covers a parameterized source that binds**, per `sql`-mode parity with table mode. `(default)`
4. **A source that cannot be bound is skipped and reported as a report-only `source_not_checked` finding, never as drift.** Rejected: filling a probe literal such as `0`, which gives false drift on typed comparisons. The finding follows the existing `not_checked` precedents (range keys, ontology). `(default)`
5. **Binding reads the dataset's own defaults only**, as the issue words it ("as a query does without variables"). `(default)`
6. **The function lives in `slayer.sql`**, beside `bind_mode_a`: the one node both `engine` and `live_schema` import that may import `core` and `ir`. `(default)`
7. **At ingest an unbindable source is skipped without an error entry**: the ingest error list is for failures, and `validate_datasets` reports the dataset. `(default)`
8. **The unknown-type probe is a fourth site and reads the bound source**; over a source that cannot be bound the field stays unknown, as after a failed probe. `(codex)`
9. **The new finding is wired into every closed list of report-only kinds** — `REPORT_ONLY_FINDINGS`, `DriftReportEntry`, the CLI's `_FINDING_KINDS` and `_finding_line` — with tests for the CLI text, the JSON shape and cleanup skipping it. `(codex)`
10. **One bound-source result per dataset is carried through `_sql_trials`, `_collect_sql_diffs` and `_source_tables_resolve`**, so the trial key is the bound text both where a trial is stored and where it is looked up (`DriftSnapshot.sql_trials` included). `(codex)`
11. **A dataset carrying `source_dataset_origin` is returned unbound by the function**, as `bind_dataset` leaves it; one unit test on the function. `(codex)`
12. **No drift, ingest or save tests for `source_dataset_origin`.** `rejected (codex)`: the field is in-memory only (`exclude=True`), so no stored dataset reaching those sites carries it.
13. **No model edit for a `sql → core` edge.** `rejected (codex)`: `architecture/model.c4` already declares `sql -> core` and `sql -> ir`.

## Risks / Trade-offs

- [A save that passed is refused: a parameterized source broken under its defaults] → It is listed as BREAKING in the proposal; the refusal carries the database's error as for a plain source.
- [A column read only inside an uncollapsed block is unchecked] → Stated in the spec's binding rule; `source_not_checked` is not raised for it, since the source does bind.
- [A default valid as a literal but rejected by the database for its type] → Reported as today's failed trial; it fails every query not overriding it.
