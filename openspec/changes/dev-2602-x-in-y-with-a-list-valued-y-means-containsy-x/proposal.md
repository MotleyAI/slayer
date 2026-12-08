## Why

`collect` returns a list, and the natural way to ask whether a value is in one is `x in collect(...)`, yet Mode B refuses any `in` right-hand side but a literal list, a placeholder or a string. List membership can only be written `contains(y, x)` or `x = ANY(y)`, and both silently become a substring test when `y` is TEXT.

## What Changes

- `x in y` / `x not in y` with an unparenthesised right-hand side mean `contains(y, x)` / `not contains(y, x)`, a recorded non-Ossie spelling like `x = ANY(y)`.
- `x in y`, `x not in y` and `x = ANY(y)` are list-only: a right-hand side SLayer does not type as a list (TEXT, a number, an unknown type) is a typed `ListTypeError` naming the spelling. **BREAKING**: `x = ANY(text)` was a substring test and is now refused.
- `x in (y)` with one non-literal item stays refused; its error points to `x in y`. Every parenthesised, bracketed, placeholder and single-string `in` form keeps its meaning.
- Canonical and SLayer SQL text write a list-membership call as `x in y`, so canonicalised stored text keeps the list-only meaning; result keys follow `contains(y, x)`.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/expression-grammar`: `IN` distinguishes a parenthesised value list from an unparenthesised list expression; the `x in (y)` hint.
- `queries/list-functions`: `x in y`, `x not in y` and `x = ANY(y)` are list-only spellings of `contains`.

## Impact

- `slayer/core/syntax.py`: the `in` right-hand side grammar, the list-membership marker on the parse node, the text writers.
- `slayer/engine/binding.py` (scalar binding) and the list typing in `slayer/engine/elaborate_env.py`: the list-only refusal.
- Docs: `docs/concepts/filters.md` (List fields), `docs/concepts/references.md` (lists).
- Out of scope: string functions over non-TEXT arguments (DEV-2605).
