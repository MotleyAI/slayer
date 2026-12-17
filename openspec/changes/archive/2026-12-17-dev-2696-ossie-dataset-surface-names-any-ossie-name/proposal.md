## Why

Ossie allows any non-empty string as a name. SLayer still fails on many of them (DEV-2696, part of target 2 on
DEV-2451: every valid Ossie document loads with the same meaning):

- A field whose expression is a quoted non-regular source column (`"Order Total"`, `"1st"`, `"x.y"`), or an
  expression over one, fails every query that reads it, and every query on a dataset related to it.
- Metric names must match `[A-Za-z_]\w*`; dataset, field and relationship names holding `.` or `:` load inert.
- Query aliases are restricted to the same pattern.
- Result keys rewrite names (`Order Total` to `Order_Total`, `1st` to `e_1st`), so distinct names collide.
- Referencing one metric twice in different case (`rev`, `REV`) raises `MetricCycleError`.

These share three causes: a regex reader of identifiers beside the Mode B parser, names carried as dot-joined
text that is split again, and a namer that sanitises names.

## What Changes

- A dataset, field, metric, relationship, query alias or stage name is any non-empty string. Such names load
  live, can be authored on every surface and are referenced double-quoted. A name starting with `__slayer_`
  stays reserved (DEV-2699 unreserves it).
- A field whose expression is one quoted source column is a base field; expressions over such columns evaluate.
- A field that cannot be resolved fails only the queries that read it.
- **BREAKING** The result key of a non-regular name is its reference in the model's spelling, quoted where
  needed (`customers."Full Name"`, before `customers.Full_Name`). Derived keys and stage column names keep
  names as written. Keys of regular names do not change. Old keys keep resolving as deprecated spellings
  until SLayer 3.0.
- A JSON `alias` is identifier text when it is one, else the exact name.
- Metric dependency analysis matches names as references do, so two case spellings of one metric are one metric.
- Entity references in inspect, search and memories spell names by the same rule.
- Docs: the datasets, references and queries concept pages, the Ossie pages and the upgrading page.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/identifier-case`: any non-empty string is a name; entity references spell names by the reference
  rule; metric dependencies match names as references do.
- `queries/references`: result keys spell names as references do; a query alias is any name; stage columns
  keep names as written; keys emitted before this change resolve as deprecated spellings.
- `queries/measure-naming`: declared names enter a derived name as written.
- `models/stored-format`: only a name with the reserved prefix loads inert.
- `models/field-expressions`: a quoted non-regular source column is a physical reader; an unresolvable field
  fails only its readers.

## Impact

- `slayer/core` (names, references, query and dataset models, field expressions), `slayer/engine` (definition
  resolution, binding), `slayer/sql/naming.py`, `slayer/storage` (semantic models, importers' physical readers),
  `slayer/inspect`, `slayer/search`, `slayer/memories` (entity references; a versioned memory load upgrade).
- Response keys change for names that are not regular identifiers.
- No architecture model or arc42 edit. No stored-format migration: names are already stored as written.
