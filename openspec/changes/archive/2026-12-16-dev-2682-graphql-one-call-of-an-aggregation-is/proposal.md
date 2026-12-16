## Why

The GraphQL translator identifies one call of a function under `aggregate` by writing the call into a path
segment as text (`trimmed_mean({"high": 100.0})`): `call_segment` writes it, `split_segment` reads it back with
`partition("(")` and `json.loads`. It is correct only because no field name holds a parenthesis; every path
segment goes through the parser, and six places must agree on the encoding by hand. A call also has two shapes:
text with arguments, a plain name without.

## What Changes

- A typed, frozen, hashable key for one call — its function and its arguments in name order — replaces the text
  encoding. Equal argument sets give equal keys, as today: a null argument is no argument, a number is a float.
- `Selected`, `Resolved`, the `orderBy` leaves, the `where` aggregate, the translated columns and the shaped rows
  carry the key; every function segment below `aggregate` is a key, with or without arguments. No code parses or
  writes a path segment; `call_segment` and `split_segment` are removed.
- The field choices of a function's field parameter are derived once, when the function is offered, and read from
  there by the stand-in typing and the schema's field enums.
- No behaviour change: the schema snapshot, every response and every existing test stay as they are.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — a pure refactor; the change sets `skip_specs: true`.

## Impact

- `slayer/graphql/catalog.py`, `translate.py`, `types.py`, `names.py`, `members.py`.
- New unit tests under `tests/gql/`. No API, schema, response, storage or dependency change.
