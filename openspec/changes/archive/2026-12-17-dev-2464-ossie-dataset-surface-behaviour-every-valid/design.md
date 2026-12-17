## Context

See proposal.md for the motivation. Plan-time survey (2026-12-16, on this branch, which carries DEV-2452):

- **Corpus.**
  - `tests/test_dev2243_corpus.py` covers 168 documents (YAML only), with 1277 tests passing and the 2 strict xfails of DEV-2484.
  - Every pin it holds (REFUSED, UNRESOLVED, UNPARSEABLE, NOT_EVALUABLE) is required or permitted by the vendored spec:
    - dialect-only expressions are opaque (core-spec/spec.md:342-358, "never stands in for it");
    - Layer 3 rejections: `E_AMBIGUOUS_MEASURE_GRAIN` and `E_UNAGGREGATED_FINER_GRAIN_REFERENCE` (wide_table_semantics.md:269-273, upstream cases e11, e13 and e14);
    - unqualified model-metric fields (spec.md:906-908);
    - `AGG` on a column that is not a measure (spec.md:548).
- **The false warning.** `document_upgrade._relationships` pops an empty `relationships` list, which is valid (no `minItems`; spec.md:121). The upgraded copy then differs from the input, `decompose` sets `upgraded`, and 122 harvested documents warn "in an older format".
- **Field translation.** `document_mapping.runnable_field` translates the first readable entry (`ANSI_SQL`, then document order) with sqlglot. sqlglot reads an unknown call as `Anonymous` and passes it through, so a `SNOWFLAKE`-only `SOME_SF_UDF(fx)` on DuckDB reaches the database.
- **Metric translation.** `semantic_models._runnable_metric` calls `ossie_dialects.translated_portable`. The order is `ANSI_SQL` verbatim, then the own-dialect entry verbatim, then the first readable entry rendered as Snowflake (Ossie's portable reader). The text is checked only when queried, which raises `UnknownFunctionError`.
- **Unused code.** `ossie_dialects.select_expression` has no caller.
- **Established rulings this change builds on:**
  - DEV-2663 decision 12: every readable entry is translated, `OSSIE_SQL_2026` with no priority.
  - `models/field-expressions`: a field runs its own-dialect entry verbatim, and a metric evaluates its `sql`.

## Goals / Non-Goals

**Goals:**
- A current-form document is a fixed point of the in-memory upgrade, checked over every document SLayer vendors.
- The corpus test's pins are the spec's, each named by its clause.
- No translated expression reaches the database, or SLayer's expression reader, with a function nobody vouches for.

**Non-Goals:**
- The other items of the original DEV-2464 scope:
  - DEV-2695: input keys, older spellings, composite keys;
  - DEV-2696: names;
  - DEV-2697: exact types;
  - DEV-2698: `ai_context`, `is_time`.
- Running vendor functions in a metric's own-dialect entry (decision 11).
- An upstream-`main` run (decision 3).
- `examples/flights.yaml`, an ontology document covered by the DEV-2474 tests (decision 10).

## Decisions

1. **Split DEV-2464 (user, option B).**
   - DEV-2464 keeps issue items 1 and 5.
   - The other items moved to children of DEV-2244, each listed in DEV-2451's target-2 table and each with its own worktree: DEV-2695 (items 2 and 8), DEV-2696 (item 6), DEV-2697 (item 7) and DEV-2698 (items 3 and 4).
2. **The corpus pins stay (default, Ossie).** Each is required or permitted by the clauses cited in Context. The manifest names each pin's clause.
3. **The weekly upstream-`main` run in the issue's old acceptance is superseded (default).** DEV-2669 ruled that no run reads upstream; the nightly `ossie-compliance.yml` runs the corpus suites on the vendored freeze.
4. **A metric evaluates its `sql`; an entry runs only by translation (default, Ossie).** `sql` "is the only portable form. An entry in `nonportable_dialects` never stands in for it" (spec.md:356-358), and an entry's "semantics are undefined to Ossie itself" (spec.md:342-343). A metric cannot reach the database verbatim, so preferring its own-dialect entry would read vendor SQL with Ossie's semantics, a meaning neither Ossie nor the database gives it.
5. **A field runs its own-dialect entry first, verbatim (default; the existing spec).** This is upstream's documented converter behaviour, and the entry runs with its database's own meaning. expression_language.md:803 only asks for a deterministic choice.
6. **Translation stays but fails closed (default; sql P9, DEV-2663 decision 12).**
   - **Fields:** a candidate read in a dialect other than the datasource's own is skipped when it calls a function its reader does not recognise (sqlglot `Anonymous`). Candidates that do not parse are skipped too.
   - **Metrics:** every candidate, `ANSI_SQL` included, is skipped unless its translated text parses in SLayer's expression reader and names only functions SLayer knows (codex finding 1). Whether a metric is evaluable therefore never depends on the datasource.
   - **Rejected (codex finding 2):** checking fields against SLayer's function library. A field's translated text is database SQL (`field-expressions` › "a dialect entry is the database's own SQL"), and that check would refuse translations that run today, such as `TRY_TO_DOUBLE` becoming `TRY_CAST(… AS DOUBLE)`.
7. **The metric candidate order is the code's: `sql`, `ANSI_SQL`, the own-dialect entry, then the rest in document order (default).** The spec text is aligned to the code.
   - **Rejected (codex finding 3):** document order. It would change which entry a stored metric with several entries evaluates, and so possibly its value.
8. **An upgrade step rewrites only an earlier form (default; the structural fix).**
   - The symptom is the empty `relationships` list. The cause is an upgrade step that normalises valid current content, while the "upgraded" flag is derived from inequality.
   - The fix is to make each step a no-op on current content, enforced by a fixed-point test over every vendored and format-freeze document. That stops the whole class, not one key.
   - Grounding: storage P3/3.1, and `semantic-model-documents` › "Ossie's version and SLayer's stored version never collide" (a document without a `SLAYER` entry reads as current).
9. **One typed error (default; core P4, P5).** An unreadable dialect (DAX, MDX) and a candidate list emptied by skips both make the entity one SLayer cannot evaluate yet. It uses the existing structured load-warning path (`inspect`, `datasets_summary`, search, `slayer import-osi`; codex finding 6), and `UnevaluableEntityError` carries the same reason, listing every skipped candidate. A tool save of such a definition is refused (system P11), as it is today.
10. **`examples/flights.yaml` stays with the DEV-2474 ontology tests (default).** `examples/minimal.json` joins the corpus test (codex finding 4).
11. **Not done: running vendor functions verbatim in a metric's own-dialect entry (default).** Ossie gives that entry no meaning (decision 4).
12. **Codex findings 4, 5 and 7 folded (codex).**
    - The corpus glob explicitly selects `.json`.
    - An explicitly present `relationships: []` is preserved.
    - Scenarios cover a DAX/MDX-only metric, several skipped candidates with complete diagnostics, and an own-dialect field entry calling a function sqlglot does not recognise (`jaccard`).
    - A readable entry that does not parse in its dialect makes the document invalid (upstream `validate.py` and SLayer's validity check), so no valid document reaches that skip; it stays as a defensive skip.

**Architecture.**
- Binding principles:
  - system 4 (AST), 8 (translated metric text is parsed only by `core.syntax`) and 11 (documents load inert, authored saves are refused);
  - sql 2 (the translation check lives in `slayer/sql/ossie_dialects.py`) and 9 (fail closed);
  - storage 3 and 3.1 (translation in memory only; a load never writes);
  - core 4, 5 and 6.
- The spec attaches to the existing cross-cutting `models` group.
- No `.c4` or arc42 edit: the work stays in `sql`, `storage` and `core` along existing arrows, and the enforcement bundle confirms it.

## Risks / Trade-offs

- [A stored field that ran through an unverified translation becomes inert] → Its query used to fail with a raw database error unless the target happened to define the function. That only happens when the datasource is not the dialect the entry was written for. The load warning names the entity and the fix (portable `sql` or an own-dialect entry).
- [A metric translated from `ANSI_SQL` that named a function SLayer does not know now loads inert] → It used to fail with `UnknownFunctionError` at query time. Now it fails earlier, with the reason and the same typed family.
- [The fixed-point test fails on a document of the freeze corpus that DEV-2452 regenerates] → Both changes merge in order (DEV-2452 first); the test runs over the merged corpus.
- [The PR's base] → This branch carries DEV-2452 (PR #783). This PR targets `main` once #783 merges.
