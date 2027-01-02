## Why

The SLayer SQL printer (`slayer.lang.to_slayer_sql`) refuses a query dimension `fill(k, V)` whose `V` is not
syntactically a field, so `lang/printer` › "Every native query prints as one statement" has an exception
(DEV-2961). The printer decides this with its own syntactic copy of a rule the engine owns, and the copy is wrong
for a parenthesised field: `fill(k, (customers.id))` runs, but prints a statement that does not convert back.

## What Changes

- The printer writes every filled dimension: `fill(k)` as `k WITH FILL`, `fill(k, V)` as `k WITH FILL FROM V` for
  every `V`, written as the query writes it. Its fill refusal is removed.
- A `GROUP BY` key reads `WITH FILL FROM` as a `PER` key does: a parenthesised query, else one expression. A
  `FROM` that is no column the statement reads is refused at binding with the typed error a `PER` key already
  gives, by one check for both keys. `GROUP BY k WITH FILL FROM 1` moves from the syntax error to that typed error.
- `lang/printer` no longer names a fill exception, and the round-trip harvest no longer excepts DEV-2961.

Not changed: what a fill means, which `V` the engine accepts (a field), `PER` syntax, the JSON query's own error,
the printer's refusal of a native set query and the MCP fallback to the JSON query (both DEV-2570's).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/extensions`: "WITH FILL fills a GROUP BY key" — what follows `FROM`, what prints, and where a wrong `FROM`
  is refused.
- `lang/printer`: "Every native query prints as one statement" and "A printed query converts back to an equivalent
  query" lose the fill exception.

## Impact

- `slayer/core/syntax.py` (the `GROUP BY` key's fill reader), `slayer/lang/printer.py`, `slayer/lang/lower.py`,
  `slayer/lang/bind.py` (one shared fill-field check).
- `tests/test_slayer_sql_group_fill.py` (one aligned case), the printer and round-trip tests, the harvest's list of
  excepted families.
- Lands after DEV-2841 and before DEV-2570.
