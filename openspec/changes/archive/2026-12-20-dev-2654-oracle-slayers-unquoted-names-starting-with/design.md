## Context

See proposal.md › Why. Current state:

- sqlglot 30.17's `Generator.identifier_sql` quotes an identifier iff it is quoted, `Dialect.can_quote(identifier,
  identify)` says so, its lower-cased name is in the generator's `RESERVED_KEYWORDS`, or it starts with a digit on a
  dialect whose identifiers cannot. SLayer never passes `identify`, so `can_quote` is called with `identify=False`.
  Its text is never case-normalised for an unquoted identifier SLayer renders.
- `slayer/sql/reserved_keywords.py`'s `install_reserved_keywords` already mutates every targeted sqlglot generator class
  process-globally (called from `slayer/sql/dialects/__init__.py` and `slayer/sql/scope.py`), so reserved words are
  quoted, verbatim, on every render path: on Oracle `order` renders `"order"`.
- `slayer/sql/dialects/oracle.py` already holds Oracle's plain-identifier rule, `_PLAIN_IDENTIFIER =
  [^\W\d_][\w$#]*`, used by `apply_session_overrides`.
- Every `__slayer_`-prefixed name now comes from one minting door, `slayer/core/minting.py`'s `mint` (system P16:
  `__slayer_<base>`, else `__slayer_<base>_<n>`). The structural aliases are still constants at many sites
  (`_outer`, `_stage_inner`, `_cm_*`, `_wm_*`, `_ranked_*`, `_val_<i>`, `_base`, `_types`, …, across the generator,
  `database/client.py`, `importers/column_types.py`, `sql/type_probe.py`, `engine/unknown_types.py`, …). Many
  statements render with a plain `tree.sql(dialect="oracle")`, outside `_finish_statement`.
- Probed on main after the 2026-12-20 merge: a `first` aggregation's Oracle SQL still holds `_outer`, `_base`,
  `_cm_orders__amount_first`, `_ranked_key`, `_ranked_rn`, `_ranked_src`, `_val_0`, `_val_1` unquoted; a grouped
  query ordered by a rank holds `_outer`. The query-window columns (`__slayer_w_*`) are already read quoted.
- Probed live on sqlglot 30.17: wrapping the Oracle dialect class's `can_quote` to also answer "quote" for a name not
  fully matching `_PLAIN_IDENTIFIER` renders `_x`, `_outer` and `WITH _cm … _cm.a` as `"_x"`, `"_outer"`, `"_cm"`;
  `b`, `x$y`, `ünï`, `"Abc"` are unchanged; Postgres and Snowflake output is unchanged. `$x` / `#x` do not parse from
  SQL text, so they reach emission only as AST-built names.

Applicable principles: `python.sql` P1 (AST end to end, rendered once — untouched), P2 (dialect quirks live only in
`dialects/` — the declaration and the installer both sit there), P3 (one naming authority — no minted name changes),
P8 (one reserved-keyword set — not extended: legality is not a keyword), P9 (fail closed — the installer raises when
sqlglot lacks the hook it wraps); system P4 (SQL built as AST — untouched), P16 (internal names are minted, never
reserved — untouched: no minted name or minting rule changes; quoting is emission only). No harness (arc42 / `.c4`)
edits.

## Goals / Non-Goals

**Goals:**
- Make an unreadable unquoted identifier impossible by construction on every Oracle render path, at the one point
  sqlglot decides quoting.

**Non-Goals:**
- Renaming minted names, or any dialect-specific naming in `slayer/sql/naming.py` or `slayer/core/minting.py`.
- An identifier-legality check in the scope-closure validator.
- Modelling pre-12.2 Oracle or any other dialect's legality rule (no other dialect is known to need one).

## Decisions

1. **Fix at sqlglot's quoting decision, not at the name sources** (default). The symptom is one instance of a class:
   "an identifier the target cannot read unquoted is emitted unquoted". Renaming at the sources needs edits at 40+
   sites across five packages and recurs with each new minted name; a pass in `_finish_statement` /
   `rewrite_statement` misses the statements rendered outside it (probes, validation wraps, counts). Hooking the
   generator covers every render path, mirroring the existing `install_reserved_keywords` precedent.
2. **A declaration on `SqlDialect` plus one installer in `slayer/sql/dialects/__init__.py`** (default). `SqlDialect`
   gains a class-level declaration of the names the database reads unquoted (`None`: no rule beyond sqlglot's);
   `OracleDialect` declares `_PLAIN_IDENTIFIER`, which `apply_session_overrides` keeps reading. The installer, beside
   `install_reserved_keywords`, wraps the sqlglot dialect class's `can_quote` for each SLayer dialect that declares a
   rule: quote iff the original `can_quote` says so or the name does not fully match the rule. Keeps P2 (no
   `if dialect == …` outside `dialects/`). Alternative rejected: a SLayer-owned sqlglot dialect subclass under a new
   name — every `dialect="oracle"` string consumer (parsing, Ossie rendering, validators) would have to change.
3. **Cover every name Oracle cannot read unquoted, not only `_`-leading ones** (user). Uses Oracle's own rule already
   in `oracle.py`; a `_`-only copy would be a second, narrower rule and leave the rest of the class standing. The
   issue's "Done when" names `_` only; this is an approved extension.
4. **Quote exactly as written, no case folding** (default). `_outer` → `"_outer"`, not `"_OUTER"`. Matches how reserved
   words are already quoted on Oracle (`"order"`), and stays correct where a minted name is defined quoted and read
   unquoted. Every name this touches failed with ORA-00911 before, so no statement that ran changes meaning.
5. **Idempotent, loud installation** (codex). Installing twice (both import sites, module reloads in tests) wraps
   `can_quote` once: the installer marks its wrapper and skips an already-wrapped class. If the sqlglot dialect class
   has no `can_quote`, the installer raises at import rather than silently not quoting.
6. **Verification by AST, not tokens** (codex). The unit test re-parses the emitted Oracle SQL and walks every
   `exp.Identifier`: each unquoted one must fully match Oracle's rule. Token scans cannot tell identifiers from
   function names and keywords.
7. **One render-level test proves every direct render path** (codex, partly folded). Because the fix is in sqlglot's
   quoting decision, a test rendering a plain AST via `tree.sql(dialect="oracle")` — the names in every position
   (column, qualifier, table alias, derived-table alias, CTE name) — proves it for every `tree.sql` call site; a
   per-call-site matrix would re-test the same decision. Plus one SLayer non-query statement (a type probe) end to end.
8. **Regression cases** (codex). The render-level test covers `_`, `$`, `#` and digit-leading names, mixed case,
   Unicode letters, already-quoted names, and function names (not quoted); a byte-identity check over the other
   dialects SLayer targets.
9. Rejected (codex): "`x$y` and `ünï` are quoted already by `can_quote`". That holds only under `identify="safe"`,
   which SLayer never passes; the live probe renders both bare. Its suggested regression cases are kept (Decision 8).
10. **No scope-validator legality check** (default). The validator's job is scope closure; Decision 1 makes an
    unreadable unquoted name impossible at the writing point.
11. **Change id** (default). `openspec` refuses an id ending in `-`, so the branch's trailing `_` is dropped:
    `dev-2654-oracle-slayers-unquoted-names-starting-with`.
12. **Not a change to the minting door's prefix** (default). Main's `mint` now spells every `__slayer_` name in one
    place, but a prefix with no leading `_` would cover only those names. It would leave the structural aliases
    (`_outer`, `_ranked_*`, `_val_<i>`, `_types`, …) and user-written names (Decision 3) unreadable, and it would
    change every dialect's SQL, against "Other dialects are unchanged". Decision 1 stands.
13. Rejected (codex, 2026-12-20, user): "a name defined quoted (`"foo"`) and read unquoted resolves to another object;
    quote every case-sensitive spelling". This plan does not touch a name Oracle reads unquoted; that mismatch is a
    separate class, refused in tests by the scope validator, which folds names per dialect (`scope_check.py`).
14. **The requirement binds only databases that declare an unquoted-name rule** (codex, user). Only Oracle declares
    one; a database that declares none keeps sqlglot's quoting. Approved spec wording, verbatim (user, approved
    wording): "Every identifier in SQL that SLayer emits for a database that declares the names it reads unquoted — a
    column, a qualifier, a table, derived-table or CTE alias, or a CTE name, whether SLayer minted it or a user wrote
    it — SHALL be one that database reads. A name that database cannot read unquoted SHALL be emitted quoted, …" and
    "Oracle declares its rule: a name is read unquoted only when it starts with a letter of any script and continues
    with letters, digits, `_`, `$` or `#`; every other name SHALL be quoted on Oracle. A database that declares no rule
    keeps sqlglot's quoting. A name a database reads unquoted SHALL be emitted as it is today, and no dialect's emitted
    SQL SHALL change other than by quoting a name that database cannot read unquoted."
15. Rejected (codex, 2026-12-20, user): "test every non-query statement path end to end". As Decision 7: each is an AST
    rendered through the one sqlglot quoting decision; no f-string-built statement holding a minted name exists in
    `slayer/`.
16. **Scope binding after folding is already covered** (codex, user). The autouse `_enable_scope_validation` fixture runs
    the scope validator (with `normalize_identifiers`) on every emitted statement, so the 1.5 shape tests check it on
    the final Oracle SQL; tasks 1.5 notes the reliance.
17. **A `SELECT` without a `FROM` reads `dual` on Oracle** (user, found at pr-implement). Oracle before 23ai refuses a
    `SELECT` with no `FROM` (`ORA-00923`, probed live on 21 XE: the semi-join shape's `_base` placeholder CTE
    `SELECT 1 AS "_placeholder"`); 23ai accepts both. As Decision 1, fixed at the render point, not at the source:
    `SqlDialect` declares whether a `SELECT` needs a `FROM` (`False` default, Oracle `True`), and one installer beside
    Decision 2's wraps the sqlglot generator's `exp.Select` transform for each declaring dialect, adding
    `FROM (SELECT 1 AS "<minted>" FROM dual)` to a `SELECT` without one, its one column minted (system P16) against
    every name in the statement, at any depth (statement, CTE body, set-operation branch, subquery). Idempotent and
    loud as Decision 5. Not a bare `FROM dual` (`DUMMY` captures an outer `dummy`), nor an unaliased `SELECT 1` (its
    column `"1"` captures an outer `"1"`); probed live on 23 and 21 XE.

## Risks / Trade-offs

- [sqlglot renames or stops calling `can_quote`] → the installer raises if the attribute is missing; the render-level
  unit test fails if quoting stops applying.
- [Process-global mutation affects unrelated in-process sqlglot use] → only Oracle-targeted rendering changes, and only
  for names Oracle rejects unquoted: strictly more correct, as with `install_reserved_keywords`.
- [Text-level edits after rendering (identifier fitting) produce an unquoted illegal name] → fitting keeps a
  quoted name quoted; the four shapes' AST check runs on the final, fitted text.
- [Existing tests pin unquoted Oracle text] → aligned with per-file approval at pr-tests.
