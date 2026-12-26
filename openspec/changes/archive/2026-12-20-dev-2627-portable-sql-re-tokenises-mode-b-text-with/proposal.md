## Why

`core/portable_sql` writes the `OSSIE_SQL_2026` text SLayer stores and exports. It respells `INTERVAL` arithmetic as `DATEADD(unit, n, x)` and `x::type` as `CAST(x AS type)`, finding both by walking `sqlglot.tokenize(text)` and composing the new text itself. That makes it a second tokeniser and a second writer of Mode B, which system principle 8 forbids ("parsed only by `core.syntax`, which also writes …; no consumer re-tokenises or composes it"). Its token heuristics also miss forms the grammar reads — scaled and parenthesised intervals, multi-word and array cast types — which the existing requirements already say SHALL be written as `DATEADD` / `CAST`.

## What Changes

- `core.syntax` records the source spans of the interval arithmetic it folds into `date_add` and of each `::` cast it folds into `Cast`, and owns the one writer that respells them, keeping every other byte as written.
- `core/portable_sql` delegates to that writer; it no longer tokenises or composes Mode B text. Its public functions and their callers are unchanged.
- Every form the grammar reads as interval arithmetic or a `::` cast is respelled, including `x + INTERVAL '1 day' * 2`, `x + 2 * INTERVAL '1 day'`, `x + (INTERVAL '1 day')`, `x::TIMESTAMP WITH TIME ZONE` and `x::INT[]`, which were previously stored and exported unchanged.
- The Mode B one-reader law test drops its known-violation list.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `models/semantic-model-documents`: "Portable SQL SLayer writes is valid OSSIE_SQL_2026" gains a scenario for scaled and parenthesised intervals.
- `queries/expression-grammar`: "Ossie's grammar refusals hold under the strict conformances" gains a scenario for multi-word and array `::` cast types.

## Impact

- Code: `slayer/core/syntax.py` (span recording in the arithmetic and cast folds; the portable-spelling writer), `slayer/core/portable_sql.py` (delegates; drops its `sqlglot` token logic).
- Callers unchanged: `storage/base`, `storage/document_mapping`, `storage/ossie_render`, `storage/semantic_model_edits`, `osi/importer`.
- Tests: `tests/test_dev2172_one_mode_b_reader.py` (known-violation list removed), `tests/test_dev2394_portable_sql_unit.py` (the scaled-interval case moves from kept to respelled).
- Stored documents: a field or metric written with a newly covered form is stored and exported as `DATEADD` / `CAST` on its next save; no stored-upgrade step.
- No architecture model or arc42 change.
