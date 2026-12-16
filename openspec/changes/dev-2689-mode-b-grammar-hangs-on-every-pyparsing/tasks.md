## 1. Tests (pr-tests)

- [x] 1.1 Before any grammar change, measure today's grammar (lock at 3.3.3) at recursion limit 1000 on Python 3.11, 3.12 and 3.14: max nesting of parentheses, calls, `CASE`, `coalesce`, and max chain lengths of `NOT`, `OR`-joined comparisons, unary minus, `**`, `||`. Pin today's values as the scenario minimums; if a Python version measures below the spec's numbers (32 / 29 / 26 / 25; 800 / 800 / 800 / 400 / 400), stop and raise the spec edit. Verify: numbers recorded in the test file's constants.
- [x] 1.2 Before any grammar change, record today's message for each dangling operator (`AND`, `OR`, `+`, `*`, `**`, `||`, `=`), each before `)`, inside `FILTER (WHERE …)` and at the end of the text, and pin them. Verify: the tests pass on today's grammar at 3.3.3.
- [x] 1.3 Add a new grammar-reading test file covering the spec's linearity (count operand attempts via pyparsing's debug-action hook on the operand element at sizes n and 2n, restored after; shapes: nested parentheses, nested calls, a chain of each arithmetic operator, `AND`/`OR`/`NOT` chains, mixed casts + comparisons + `IN`/`BETWEEN`/`LIKE` in boolean chains incl. `a::int = 1`, `a::int is null`, `a::int::text = b::text`), depth, chain-length and dangling-operator scenarios, at recursion limit 1000 via a fixture like `tests/test_dev2264_not_evaluable.py`'s. Verify: depth/chain/dangling tests pass on 3.3.3; the linearity tests fail on pyparsing 3.3.4 (overlay: `pip install --target <scratch>/pp-3.3.4 pyparsing==3.3.4`, run with `PYTHONPATH=<scratch>/pp-3.3.4`).
- [x] 1.4 Bump `poetry.lock` to pyparsing 3.3.4 (`poetry update pyparsing`), so the new linearity tests fail for the hang before the fix. Verify: `poetry run python -c "import pyparsing; print(pyparsing.__version__)"` prints 3.3.4 and the linearity tests fail.
- [x] 1.5 Add `tests/test_ci_workflows.py` assertions for the floor step: exactly one, only on the Python 3.11 / shard 1 leg of `unit-test-latest-deps`, the floor read from `pyproject.toml`, and its test paths (the 13 grammar files listed in 3.1 plus the new file). Verify: they fail before 3.1.
- [x] 1.6 Fix `tests/test_dev2280_numeric_semantics.py:92`: `duckdb.sql(...).fetchone()` → `.fetchall()[0]`. Verify: the file passes on the locked duckdb and with duckdb 2.0.1 overlaid.

## 2. Grammar (pr-implement)

- [x] 2.1 Merge `origin/main`; if PR #780's `pyparsing = ">=3.3.3,<3.3.4"` landed, set it back to `">=3.1"` (no upper bound). Verify: `pyproject.toml` reads `pyparsing = ">=3.1"`; `poetry lock` is consistent at 3.3.4.
- [x] 2.2 Replace `_concat_level`'s `infix_notation` with the flat sequence and arithmetic precedence table (design decision 1), reusing the existing fold functions unchanged and folding prefix runs iteratively. Verify: the grammar test files pass.
- [x] 2.3 Replace `_PREDICATE`'s `infix_notation` with the flat sequence and predicate precedence table (design decision 1). Verify: the grammar test files pass.
- [x] 2.4 Make a dangling operator fail its whole level (design decision 3). Verify: the dangling-operator tests pass.
- [x] 2.5 Remove every remaining `infix_notation` reference and its comments from `slayer/core/syntax.py`. Verify: no `infix_notation` in `slayer/`.
- [x] 2.6 Verify parity across releases: run the grammar test files and the new file with pyparsing 3.1.0, 3.2.5, 3.3.3 and 3.3.4 overlaid (see 1.3) and record the wall time of each run for the PR description. Verify: all pass; times within noise of each other.

## 3. CI (pr-implement)

- [x] 3.1 In `.github/workflows/latest-deps.yml`, add one step to `unit-test-latest-deps`, only for Python 3.11 / shard 1, after the unit tests: read the pyparsing floor from `pyproject.toml`, `pip install pyparsing==<floor>`, and run `tests/test_syntax.py tests/test_dev2101_grammar_parse.py tests/test_legacy_grammar_corpus.py tests/test_cast_type_grammar.py tests/test_dev2476_formula_grammar.py tests/test_dev2439_window_syntax.py tests/test_list_membership_syntax.py tests/test_mode_b_placeholder_parse.py tests/test_syntax_literal_comparisons.py tests/test_dev2187_syntax_readers.py tests/test_dev1737_date_functions_parse.py tests/test_time_points_parse.py tests/test_dev2458_parse.py` plus the new test file. Verify: the 1.5 assertions pass.
- [x] 3.2 Update `.github/workflows/README.md`'s `latest-deps.yml` row for the floor step. Verify: `tests/test_ci_workflows.py` passes.

## 4. Finish (pr-implement)

- [x] 4.1 Run the local test scope (`la-affected-tests --base main` plus the grammar test files), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline) and the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`). Verify: all green.
- [ ] 4.2 PR description records the cross-version timing from 2.6 as evidence for the issue's first acceptance criterion.
