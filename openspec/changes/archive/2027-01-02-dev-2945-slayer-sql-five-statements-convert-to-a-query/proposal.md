## Why

A JSON query printed as a SLayer SQL statement must convert back to a query that generates the same SQL
(`lang/printer` › A printed query converts back to an equivalent query). The round-trip harvest finds six places
where it does not (DEV-2945); two of them change what the statement means. Each is a second reader that disagrees
with the one a native query uses.

## What Changes

- A window that `GROUP BY` names is a grouping key whatever else the `SELECT` holds; beside `HAVING` it is no longer
  moved after the grouping (other rows today).
- `LIMIT 0` and `OFFSET 0` convert to the query's `limit` and `offset` of zero; `OFFSET 0` is no longer dropped.
- A select alias is the converted query's alias whatever characters it holds; it is replaced only when it repeats an
  earlier alias without regard to case.
- A field read outside an aggregate is grouped when it sits inside an expression equal to a grouping key. A scalar
  over a grouping expression stays one value per group instead of becoming a key, and `ossie` no longer refuses a
  covered field, in a plain select item or beside an aggregate.
- `WITH EXTEND` on a composite dataset extends the dataset as the statement reads it, so a relationship keyed on a
  field the composite exposes converts.
- A field named `*`, written quoted, is a name wherever a statement reads it; it is no longer the row wildcard.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `lang/printer`: the round-trip requirement gains the six statements as scenarios.
- `lang/query-results`: a window `GROUP BY` names is a grouping key; a written row limit converts as written.
- `lang/result-names`: an alias is the converted query's alias.
- `lang/conformance`: a select item covered by the grouping keys is one value per group, under both conformances.
- `lang/extensions`: `WITH EXTEND` extends a composite dataset as the statement reads it.
- `lang/relations`: a quoted `*` is a name.

## Impact

- Code: `slayer/lang/staging.py`, `slayer/lang/native.py`, `slayer/lang/lower.py`, `slayer/lang/bind.py`,
  `slayer/lang/staged_joins.py`, `slayer/lang/printer.py`, `slayer/engine/slayer_sql.py`.
- Generated SQL of statements whose aliases are not plain identifiers: the column label is now the alias itself.
  Response column names are unchanged.
- `ossie` accepts statements it refused: a field inside a grouping expression, outside an aggregate.
- No API, storage or dependency change. No architecture model or arc42 change.
