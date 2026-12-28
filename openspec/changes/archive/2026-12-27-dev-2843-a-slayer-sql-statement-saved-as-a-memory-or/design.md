## Context

- A statement is accepted wherever a query is saved (DEV-2771). `stored_queries` (`slayer/engine/slayer_sql.py`)
  returns the conversion's queries and drops the rest; each surface then stores only those.
- The stored JSON query is not the raw conversion: a save normalises it afterwards (`qualified_input`,
  `_pin_populations` with the dataset's name and datasource, canonical spellings), reading the catalog.
- No code path changes what a stored query means: there is no rename and no stripping of a deleted entity inside a
  stored query. What changes the stored JSON is its form: upgrades on load (the `SlayerQuery` migration chain, then
  granularity renames, bucket rewrites, literal typing, extension inlining and reference qualification in
  `slayer/storage/base.py`), a whole-query replacement by an edit, and the access view withholding a memory's query.
- A dataset's stages live in `SourceStructure` of its `SLAYER` payload (`extra="forbid"`); a memory is a plain
  SLayer document (`extra` ignored).
- `SearchService` holds no engine; the MCP server post-processes its hits (`printed_hits`). `query_payload` and
  `query_markdown` (`slayer/inspect/learnings.py`) are synchronous and call the printer.

Principles that bind this change: system 11 (fail at save time), 13 (every SQL door converts through `lang`),
14 (carriers hold, never re-check), 17 (errors speak the query's language); storage 3.1 (a load never writes).
No arc42 or model edit is needed: `surfaces`, `search`, `memories` and `storage` already have an arrow to `engine`.
The new capability `lang/stored-statements` sits in the `lang` spec group, already mapped in
`cross_cutting_specs`; the storage requirement is added to `models/stored-format`.

Symptom: a saved statement reads back in the printer's form. Structural cause: only one of two representations is
stored and the reverse conversion cannot be exact; once both are stored they must agree, so one function writes the
pair and one function checks it.

## Goals / Non-Goals

**Goals:**
- A statement saved as a memory or a dataset query is returned character for character by a `sql`-flavour `inspect`
  and `search`.
- The shown statement is never silently different from the stored query.
- Stores written before this change load, read and save byte for byte as before.

**Non-Goals:**
- How a saved statement runs compared with a direct run: `{name}` binding, scalar-subquery guards, result column
  names and order (DEV-2838, widened with this change's probe findings).
- A memory holding a multi-stage or set query (DEV-2845; DEV-1937 for the search side).
- The printer's output for a query stored without text (DEV-2841).
- Showing the text to a `json`-flavour agent.

## Decisions

1. **Stale text: one door plus a check on read.** Options: (A) one door only, the text trusted once stored; (B) one
   door, and each read that shows the text converts it again and compares; (C) the text is the source of truth and
   the JSON query is derived. Taken: B. Only B holds "the shown statement converts to the stored query" against a
   converter change in a later release and against a catalog change, which no write path sees. C was set aside
   because a catalog change would silently rebind a saved query and every run would convert first. (user)
2. **A mismatch shows the text with a warning, never the printer's form.** The printer's output under
   `native_names` is not usable, so falling back to it would replace the author's text by something worse. The
   warning says why and names saving the statement again as the fix; `format="json"` also carries the stored JSON
   query. (user)
3. **A read never re-creates the JSON query from the text.** A mismatch has three causes (a converter fix, a
   catalog change, a text that no longer converts) and re-creating is right for the first only; a read cannot tell
   them apart, and a load never writes. Saving the statement again is the explicit way. (user)
4. **Exposure.** REST, the CLI and the client return the text as a field of the dataset and the search hit; a
   `json`-flavour MCP server does not, since its agent is taught query objects only. (user)
5. **A save giving both the text and JSON stages is refused when they disagree**, naming both fixes. Options: refuse
   / the text wins / the JSON wins; the last two each discard something the caller wrote. (user)
6. **Run differences are out of scope**; DEV-2838 was widened to cover the dropped guard and the result columns.
   The fix there cannot read its data from the stored text, which may be stale while the JSON query runs. (user)
7. **A memory still refuses a statement with CTEs or a set operation**; DEV-2845 filed. (user)
8. **Dataset text in the `SLAYER` entry under payload version 6, written only when a text is held**, as
   `models/stored-format` requires of a shape change and as version 5 did for range keys. The alternative, an
   unversioned optional key as `document_index` was added, contradicts that requirement's wording. (default)
9. **`Memory.query_statement` with no `Memory` version change**, as `description` was added: an absent key reads as
   unset, and a version change would report every stored memory as needing an upgrade. (default)
10. **Names**: `source_statement` beside `source_queries`; `query_statement` beside `query` on the memory and the
    search hit. (default)
11. **The text is stored untrimmed.** "As written" admits no normalisation. (default)
12. **Plain document reads are not checked.** `GET /datasets/{name}`, `datasets show` and `get_dataset` return the
    stored document and have no warnings slot; a stale pair sent back is refused by the save. (default)
13. **`inspect` outside MCP stays the JSON rendering**: it is the renderer of the `json`-flavour MCP `inspect`. On
    those surfaces a memory's text is reached through a search hit. (default)
14. **The access view withholds and restores the text with the query** (`_Withheld`, `_save_memory_row`). (default)
15. **One function converts and normalises, for saving and for checking**, given the dataset's name and datasource
    (a memory: none). The check therefore runs in the reader's context: under another datasource priority or access
    view the same stored text can match for one caller and warn for another, which is true of what the text would
    mean if that caller ran it. (codex)
16. **Search hits are checked where an engine is at hand**: the MCP server, which holds the engine, checks each
    hit's text before printing it; `printed_hits` alone cannot tell a true text from a stale one. (codex)
17. **The statement travels with its stages from the entry point to the save.** `stored_queries` and
    `statement_queries` return the text with the queries, and each caller assigns both, so "a JSON query given
    alone removes the text" is decided by what the caller gave. (codex)
18. **Every `SourceStructure` writer and every memory row writer carries the text**: `dataset_payload`,
    `ossie_render._source`, the YAML and SQLite memory rows, `_rewrite_memory_dropping_entity`, the access view's
    row merge. (codex)
19. **The upgrade law is pinned by a frozen store written by this release**, not by replaying earlier upgrade
    steps: no stored text predates this change, so the earlier steps never meet one. A second scenario saves
    statements that exercise each load-time rewrite and reopens the store. (default)
20. **A statement given as `source_queries` together with a different `source_statement` is refused**, as the
    disagreeing pair of decision 5 is. (default)

## Risks / Trade-offs

- [A false mismatch from the comparison's form, e.g. unset against default values] → compare the two as the store
  writes them, through the one normalising function; the "A load keeps the text true" scenario covers each
  load-time rewrite.
- [Each shown stored statement costs one conversion] → storage reads only, no database; compact views show no query
  and convert nothing.
- [An older release reads a version-6 payload as unknown and ignores the dataset's `SLAYER` entry] → the same as
  for version 5; only datasets saved from a statement are written so.
- [An older release drops `query_statement` when it re-saves a memory] → the memory then reads as one saved from
  JSON; nothing disagrees.
- [DEV-2819 changes how some statements convert] → harmless if it is released with or before this change; later,
  texts stored in between would warn.
- [DEV-2771 is unmerged and two modified requirements are its additions] → see tasks 7.1.
