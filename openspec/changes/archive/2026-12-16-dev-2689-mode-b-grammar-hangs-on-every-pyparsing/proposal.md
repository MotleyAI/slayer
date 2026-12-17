## Why

The Mode-B grammar builds its two operator levels with `pp.infix_notation`, whose cost depends on the pyparsing release: only 3.3.3's iterative implementation is fast, while every other release in the allowed `>=3.1` range (3.3.4, released 2026-12-16, included) re-parses each operand exponentially, so `sum(amount) + 1` takes over 10 s and fresh installs and latest-deps CI hang.

## What Changes

- The grammar owns its operator precedence: each of the two levels (arithmetic, predicate) reads a flat operand/operator sequence and one precedence table in `core.syntax` folds it, so reading cost and nesting depth are the same on every pyparsing release. Trees, error messages, nesting depth and chain lengths stay exactly what pyparsing 3.3.3 gives today.
- `pyproject.toml` keeps `pyparsing = ">=3.1"` with no upper bound (relaxing PR #780's interim `<3.3.4` pin if it lands first); `poetry.lock` moves to pyparsing 3.3.4.
- `latest-deps.yml` reruns the grammar tests with pyparsing at its declared floor in one leg.
- `tests/test_dev2280_numeric_semantics.py` stops calling `Relation.fetchone()`, which duckdb 2.0.1 removed, so latest-deps can go green.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/expression-grammar`: adds the requirement that reading Mode-B text does not depend on the pyparsing release — same reading, linear work, today's nesting depth and chain lengths, and today's messages for a dangling operator.

## Impact

- Code: `slayer/core/syntax.py` (the `_concat_level` and `_PREDICATE` levels only).
- Dependencies: `pyproject.toml`, `poetry.lock` (pyparsing 3.3.4).
- CI: `.github/workflows/latest-deps.yml`, `.github/workflows/README.md`, `tests/test_ci_workflows.py`.
- Tests: a new grammar-reading test file; `tests/test_dev2280_numeric_semantics.py`.
- No API, storage or user-facing syntax change.
