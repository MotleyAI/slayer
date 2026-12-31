## Context

See proposal.md › Why. Each of the six is a second reader that must agree with the native one by hand
(`architecture/system.arc42.md` §3, principle 13, One SQL front end). The fix in each case removes the second reader.
Principles that bind the change: system 4 (AST-built SQL), 8 (one reader of Mode B), 13, 16 (internal names are
minted: a fresh alias only on a real clash), 17 (a refusal names each field as written). No arc42 or model edit.

Where each cause sits, on `1154d0c5b`:

| # | Cause |
|---|---|
| 1 | `slayer/lang/staging.py` `restaged()` counts every window as one read over the groups |
| 2 | `slayer/lang/native.py` `Native.dump` drops a falsy `offset` |
| 3 | `slayer/lang/lower.py` `native_aliases` replaces every alias `is_regular_name` rejects |
| 4 | `slayer/lang/lower.py` `grouping_keys` tests each column against the keys, never an enclosing expression; in two branches |
| 5 | `slayer/engine/slayer_sql.py` `StorageCatalog.extended` overlays the stored composite; `dataset()` reads `table_of(resolution)` |
| 6 | `slayer/lang/bind.py` `_reference`, `staged_joins.py`, `printer.py` test `parts[-1] == "*"`; `_joined_path` rebuilds a reference without its quoted flags |

## Goals / Non-Goals

**Goals:**
- The six statements convert to the query they were printed from; 1 and 6 return its rows.
- One reader per rule: one grouping-key cover predicate, one wildcard predicate, one reading of a composite.

**Non-Goals:**
- How names and aggregates are read (DEV-2841), and the call count the harvest inflates in
  `tests/test_law_stage_dataset_parity.py` (DEV-2841). DEV-2841 merges first; nothing of it is redone here.
- Printing set queries (DEV-2570).
- Making the harvest workflow a blocking check.
- Row equality of the Oracle alias test (`tests/dialects/test_oracle_library.py`): only its emission is checked.
- Changing the SQL generated for `"offset": 0`.

## Decisions

1. **The cover rule reaches both branches of `grouping_keys`** `(user)`. Options: one predicate for value items and
   aggregate items / the value branch only. Taken: both. The cause is the missing rule, and the value-only fix leaves
   the same rule answered two ways; `ossie` stops refusing what standard SQL accepts.
2. **Item 1 is fixed in the converter** `(default)`. The statement already converts to the original query without
   `HAVING`; the printer's form is right.
3. **A key window beside a window over the groups still restages, the key held with the groups** `(default)`.
   Refusing it would break a statement that runs today.
4. **`OFFSET 0` is fixed in the converter** `(default)`. Dropping `OFFSET 0` in the generator instead would change SQL
   the GraphQL door and goldens pin.
5. **A fresh alias only on a case-insensitive repeat of an earlier alias, or for a stage column reading as a dotted
   path** `(user)`. `lang/result-names` already names the result column; a valid native query never holds such a repeat, so
   the round trip is unaffected. A stage column cannot carry such a name until DEV-2962, so a stage the
   converter emits gives such a column a fresh name instead of breaking statements that run today; the final query
   keeps its alias.
6. **`extended()` reuses the reading `dataset()` builds** `(default)`, rather than relaxing the relationship-key
   check for composites: the native engine extends the composite's reading too.
7. **`lang` uses core's `wildcard_ref`** `(default)` instead of its own test on the last segment.
8. **This change merges after DEV-2841** `(user)`. On `1154d0c5b` the tests the issue names also fail under the
   harvest for causes DEV-2841 owns, so until DEV-2841 is on `main` "the harvest is clean" can only mean clean of
   these six causes. Once `origin/main` holds DEV-2841 it is merged in, and the harvest over those tests must then
   report no problem at all, the three composite cases of `tests/test_law_stage_dataset_parity.py` included.
9. **The groups stage of a restaged statement lowers through the same key-window reading; `ROLLUP` over a key window
   and `GROUP BY ALL` are pinned by tests** `(codex)`. Under `GROUP BY ALL` a windowed item stays no key, as today.
10. **Native texts spell an alias through core's one name speller** `(codex)`: an order entry, a filter and a stage
    column reference. Alias comparison and response names stay raw.
11. **A reference `lang` rebuilds from parsed names keeps their quoted flags** `(codex)`, so a quoted `*` past a
    relationship or a join stays a name.
12. **Cover is equality of bound trees, with no new canonicalisation** `(codex)`; pinned for a `date_trunc` key, a
    `WITH FILL` key and a row key. The fill case runs under `slayer` only: `ossie` refuses `WITH FILL`.
13. **Rejected `(codex)`: "resolve the composite before overlaying"** — it restates decision 6.

## Risks / Trade-offs

- [An alias the engine cannot carry as a stage column name] → the native query with that alias is the reference: the
  converted query must generate its SQL. A failure the native query shares is out of scope and is raised, not worked
  around.
- [`ossie` accepts more] → only statements whose ungrouped columns all sit inside a grouping key; the refusal
  scenario for a column outside every key stays.
- [Generated SQL labels change for statements with non-identifier aliases] → response column names are unchanged;
  goldens pinning the old minted label are re-blessed in the same change.

## Migration Plan

None: no stored format, API or setting changes.
