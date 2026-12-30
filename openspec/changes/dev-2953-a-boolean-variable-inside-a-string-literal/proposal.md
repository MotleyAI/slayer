## Why

A `{name}` placeholder inside a string literal contributes its value's text, and for a boolean that text is Python's: `'x{n}'` with `n = true` gives `xTrue`. `queries/variables` does not say what a boolean's text is.

## What Changes

- A boolean variable inside a string literal contributes `true` or `false`, on every surface that binds variables as literals: Mode B expressions, SLayer SQL statements and Mode-A model text.
- Queries and stored models that compared a string literal holding a boolean variable against the text `True` / `False` now compare against `true` / `false`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/variables`: the two requirements on binding inside a string literal (Mode B, Mode A) state a boolean's text.

## Impact

- `slayer/core/syntax.py`: the one writer of a scalar variable value's text.
- `docs/concepts/filters.md`: the variables section.
- No API, storage or dependency change.
