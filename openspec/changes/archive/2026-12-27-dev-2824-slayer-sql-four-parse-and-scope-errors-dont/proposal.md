## Why

Four common mistakes in a SLayer SQL statement — a misspelled relation, a keyword where a relation name stands, a
misspelled column, an unknown function — fail without pointing to the fix, and the last one points to the wrong
clause: `SELECT DATEPART('month', ordered_at), COUNT(*) FROM orders GROUP BY 1` is refused at `GROUP BY`, sending the
agent to change a correct grouping. The engine's own "did you mean" matching is case-sensitive, so even the JSON route
never guesses `date_part` for `DATEPART` or `sum` for `SUMM`.

## What Changes

- One close-match rule for every "did you mean" in SLayer SQL and the JSON route: the closest candidate ignoring letter
  case, at one similarity cutoff, no guess below it; the candidate shown in its declared spelling, spelled as the query
  writes it.
- Candidates are only names the caller can see: never a dataset invisible to the caller's access tags, never one
  outside the statement's `data_source`. A hidden dataset, field or measure may be the guess but is never listed.
- SLayer SQL unknown relation: a guess; a bare miss lists the non-hidden datasets in scope when there are few (≤ 20); a
  `<model>.<dataset>` miss lists that model's non-hidden datasets.
- SLayer SQL keyword at a relation position (`FROM order`): the syntax error suggests double-quoting it when a dataset
  has that name, else the relation guess.
- SLayer SQL unknown column: a guess beside the listing; the listing drops hidden members.
- SLayer SQL unknown function: refused at its call, placed at its clause, before any check of that clause, with a
  case-insensitive guess.
- JSON route: unknown function, field and metric guesses ignore letter case; unknown-reference listings drop hidden
  members.

## Capabilities

### New Capabilities

### Modified Capabilities
- `lang/relations`: an unknown relation and an unknown column carry a guess; listings drop hidden names; only names
  the caller can see are suggested.
- `lang/statements`: a keyword at a relation position suggests quoting or a guess; an unknown function is refused at
  its call before any clause check.
- `aggregations/functional-form`: the unknown-function error's close match ignores letter case.
- `models/extended-metadata`: an error's listing is a listing — hidden members are left out of it; a guess may name one.
- `queries/saved-measures`: the unresolvable-dotted-name error's guess ignores letter case.

## Impact

- `slayer/core/names.py` (the one guess helper), `slayer/core/errors.py` (`suggestion` / `relation_word` on the SLayer
  SQL errors), `slayer/core/syntax.py` (the refused relation token).
- `slayer/lang/catalog.py` (`CatalogResolver.check_call`), `slayer/lang/bind.py`, `slayer/lang/lower.py`,
  `slayer/lang/scope.py`.
- `slayer/engine/binding.py` (helper adoption, hidden-free listings, the shared callable vocabulary),
  `slayer/engine/slayer_sql.py` (`StorageCatalog.check_call`, the keyword-relation suggestion),
  `slayer/facade/catalog.py` (`RelationSnapshot.check_call`).
- Every SQL door (MCP, REST, CLI, Python client, Postgres wire, Flight SQL) through the one conversion path. No import
  arrow added; no architecture harness change.
