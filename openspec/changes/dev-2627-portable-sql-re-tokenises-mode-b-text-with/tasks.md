## 1. Tests (pr-tests)

- [ ] 1.1 Unit tests of the `core.syntax` portable-spelling writer for every form in design.md › Decisions 5 and 9 (literal, signed, subtracted, chained, scaled — both factor orders, literal and non-literal factor —, parenthesised intervals; `::` casts to one-word, parameterised, multi-word and array types, cast chains); verify they fail before the implementation
- [ ] 1.2 Nesting tests: `(a + b)::date + INTERVAL '1 day'`, `x::date::text + INTERVAL '1 day' + INTERVAL '2 hours'`, a cast inside a scaled factor, an interval inside a `CAST` operand, inside `FILTER (WHERE …)`, `CASE` and a call argument (design.md › Decision 4)
- [ ] 1.3 Boundary-byte tests per design.md › Decision 11, plus `{var}` placeholders and unparseable text returned unchanged
- [ ] 1.4 Align `tests/test_dev2394_portable_sql_unit.py` exactly as design.md › Decision 9 states (user-approved)
- [ ] 1.5 Remove `MODE_B_TOKENIZE_VIOLATIONS` and its uses from `tests/test_dev2172_one_mode_b_reader.py`; verify `test_sql_tokenizers_read_only_dialect_sql` fails while `core/portable_sql.py` still tokenises
- [ ] 1.6 End-to-end tests for the two new scenarios (semantic-model-documents "A scaled or parenthesised INTERVAL is stored as DATEADD"; expression-grammar "A :: cast to a multi-word or array type is written as CAST") through the dataset-tool save path on DuckDB / SQLite, beside the existing ones in `tests/test_dev2394_portable_writer.py`

## 2. Implementation (pr-implement)

- [ ] 2.1 Add the portable-reader `_STATE` slot and the span side table in `core.syntax`; record operand spans (`pp.Located` on the arithmetic operand) and the nodes `_fold_arith`, `_scaled_interval` and `_fold_casts` produce, per design.md › Decision 3; recording is a no-op when the slot is `None`
- [ ] 2.2 Add the public writer in `core.syntax` (outermost-first recursive rendering, design.md › Decisions 4–6) and verify 1.1–1.3 pass
- [ ] 2.3 Make `core/portable_sql.portable_sql` delegate to it and drop the `sqlglot` imports and token logic; verify 1.4–1.6 pass
- [ ] 2.4 Verify `tests/test_grammar_reading_cost.py` stays green with the new `Located` wrapper

## 3. Gates

- [ ] 3.1 Run the local test scope (`la-affected-tests --base main` plus `tests/test_dev2394_*`, `tests/test_dev2547_*`, `tests/test_dev2175_osi.py`, `tests/test_opaque_dialect_entries.py`, `tests/test_grammar_reading_cost.py`) and fix failures
- [ ] 3.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check` all green
