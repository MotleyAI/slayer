## 1. Tests (pr-tests)

- [x] 1.1 MCP `query` markdown tests for the scenarios "An exact count in MCP markdown" and "Exact currency and float values in MCP markdown" (cells equal the csv cells; the attributes notes still list the format); verify they fail on the current code
- [x] 1.2 Add formatted-column cases (integer, float without precision, currency, percent formats holding `275165`, `0.13912`, decimal `12345678901234567890.12`, `2**70`, NaN, Infinity, NULL) to `tests/test_dev2172_value_codec.py::test_same_text_on_every_text_path` and its JSON twin, per "A column with a number format keeps the same value on every path"; verify the text cases fail on the current code
- [x] 1.3 inspect Data Profile test for "inspect's data profile is exact" (an integer-format field profiled by sum, value 275165); a regression pin: it already passes on the current code, whose prefix-stripped profile columns miss their formats
- [x] 1.4 Python test for "Python markdown opts in to display formats" (`to_markdown()` vs `to_markdown(formatted=True)`); verify it fails on the current code
- [x] 1.5 Ask the user's approval to align `tests/test_cli_table_number_format.py` (it pins the formatted table default), then align it to "Currency measure in table and JSON output" and add tests for "--formatted table output", "--formatted JSON output" (object shape and `--conformance ossie --result-binding sql`) and "A SQL statement takes --formatted"; verify they fail on the current code

## 2. Implementation (pr-implement)

- [ ] 2.1 `SlayerResponse.to_markdown(*, formatted: bool = False)` in `slayer/engine/query_engine.py`: default cells via the codec text form, `formatted=True` via `formatted_rows()`; verify 1.1–1.4 pass
- [ ] 2.2 `slayer query --formatted` in `slayer/cli.py` (query and `--sql` forms): table exact by default, formatted with the flag; under `--format json` each formatted numeric cell becomes the JSON string of its display text in both shapes, with display text from `core.format` only (system §3.9); verify 1.5 passes
- [ ] 2.3 Regenerate the CLI reference with `scripts/gen_cli_reference.py`; verify `tests/test_docs_guards.py` passes

## 3. Docs (pr-implement)

- [ ] 3.1 `docs/reference/mcp.md`: exact values in the opening example and the SQL example; rename "Get exact numbers" to "Get rows as JSON"; remove the "markdown rounds big numbers" bullet; verify by reading the page
- [ ] 3.2 Re-run each result table's query on the demo and paste exact values into `docs/index.md`, `docs/getting-started/index.md`, `docs/getting-started/mcp.md`, `docs/getting-started/cli.md`, `docs/examples/04_time/time.md` and `docs/examples/09_lightning_talk/lightning_talk.md`; verify `grep` finds no `K`/`M`-shortened result cell left in `README.md` or `docs/`
- [ ] 3.3 Re-run `docs/examples/09_lightning_talk/lightning_talk_nb.ipynb` in place (`jupyter nbconvert --to notebook --execute --inplace`), keeping `to_markdown()`; verify its outputs show exact values
- [ ] 3.4 Verify `tests/test_doc_examples.py`, `tests/test_doc_examples_without_population.py` and `tests/test_docs_guards.py` pass

## 4. Gates

- [ ] 4.1 Run the local test scope (`la-affected-tests --base main` plus the docs and notebook tests), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline) and `poetry run la-arch-check`; verify all green
