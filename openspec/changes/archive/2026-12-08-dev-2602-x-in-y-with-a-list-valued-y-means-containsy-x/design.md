## Context

The `in` right-hand side grammar (`_IN_LIST` in `slayer/core/syntax.py`) admits a parenthesised or bracketed list, a placeholder or a single string, then refuses. `x = ANY(y)` is already a parse-time rewrite to `contains(y, x)` recorded as a non-Ossie spelling. `contains` over a list is membership; over TEXT it is a substring test (`queries/list-functions`), so `x = ANY(text)` silently means substring today. Field types are known when a parsed call is bound (`_bind_scalar` in `slayer/engine/binding.py`); the existing list typing (`check_list_operands`, `coerce_list_arguments` in `slayer/engine/elaborate_env.py`) runs on bound keys.

Principles that apply: system §3.8 (one reader and writer of Mode B: all parsing and text writing stays in `core.syntax`), §3.10 (one typing: reuse `list_valued`), §3.11 (fail at save time), python.core §3.1 (a key carries only identity), §3.4 (one key kind per meaning: reuse `contains`), §3.5 (typed errors: `ListTypeError`), semantics §2.4 (Ossie superset: an unparenthesised `IN` right-hand side is invalid Ossie, so no Ossie-valid input changes). No model, arc42 or `index.yaml` change; both modified specs are already mapped.

## Goals / Non-Goals

**Goals:** `x in y` / `x not in y` as list-only spellings of `contains`; `x = ANY(y)` list-only too; the list-only meaning survives every text round-trip.

**Non-Goals:**
- Plan-time typing of string functions over non-TEXT arguments (DEV-2605).
- Importers: they keep writing `contains(a, v)` for an imported `v = ANY(a)`.
- A stored-definition upgrade for `x = ANY(text)`.

## Decisions

1. **A non-list right-hand side is refused (list-only), not a substring test.** Alternative: a pure synonym of `contains`, giving `in` over TEXT a substring meaning beside the period/value meaning of `x in '…'`. `in` keeps one meaning and a typo fails loudly; the issue's own test expects a refusal. (user)
2. **`x = ANY(y)` is list-only too.** Alternative: only `in`. One mechanism for both rewrites onto `contains` fixes the bug class; the only behaviour lost is `= ANY` over TEXT as substring, a bug. (user)
3. **String functions over non-TEXT arguments stay out of scope**, filed as DEV-2605. (user)
4. **The marker is a dedicated, non-identity field on the parse `ScalarCall`, never on `ScalarCallKey`.** Not `written`, which already carries aggregation-shadowing meaning. Excluded from `__eq__` / `__hash__`, so `x in y` equals `contains(y, x)` as a node. Every tree rewrite (negation, path re-rooting, root-relative rewrite, placeholder binding) carries it; `model_copy` keeps it. python.core §3.1 forbids it on the key. (default, codex)
5. **One list-only check, at scalar binding.** A helper in scalar binding (`slayer/engine/binding.py`, which does not import the checker `elaborate_env`) receives the bound first argument, the field-type function and the written spelling, decides with `list_valued`, and raises `ListTypeError`; `_bind_scalar` calls it for a marked call before any list coercion. Saved-definition checks bind, so they reach it; no second copy of the rule. A post-binding check cannot see the marker (Decision 4). (default, codex)
6. **An undecidable type is refused** (fail closed), consistent with the list-only guarantee. (default)
7. **Text writers.** CANONICAL, STATEMENT and IDENTITY rendering write a marked call as `x in y` (`not x in y` when negated), re-parsing to the marked tree, so canonicalised stored text keeps the list-only meaning. `= ANY` marked calls are written `x in y` too: one canonical spelling. A right-hand side whose text an earlier `IN` form would take (parenthesised, bracketed, placeholder, string) is written `x = ANY(y)` instead. LEGACY (the result-name seed) writes `contains(y, x)`, so existing `= ANY` result keys are stable and `x in y` names like `contains`. Dropping the marker in text would reopen the substring hole through canonicalisation. (default, codex)
8. **The new right-hand side is `_concat_level`, the last alternative before the refusal**, as `= ANY(…)` and the comparison operators read their operand; every existing form matches first. `x in (y)` never reaches it: the parenthesised-list alternative matches first and its action raises the refusal (verified: `'x in (y)'` raises today), so no guard is needed; tests pin `x in (y)`, `x in (y + z)` and `x in f(y)`. (default; codex guard rejected with this evidence)
9. **The spelling is named `IN <list>`**, matching `IN […]` and `= ANY(…)`. (default)
10. **The `x in (y)` hint applies to exactly one non-literal item**; several keep today's message. (default)
11. **The spec deltas distinguish the parenthesised value list from the unparenthesised list expression** in `queries/expression-grammar`, and put list-only typing in `queries/list-functions`; tests cover `not in`, a stored `= ANY` over TEXT refused after save/load, and derived-field canonicalisation keeping the marker. (codex)

## Risks / Trade-offs

- [A stored `x = ANY(text_col)` now fails] → accepted (Decision 2); it surfaces at save time where list typing runs then, else at query time with a remedy naming `contains`.
- [A rewrite path rebuilds a `ScalarCall` from scratch and drops the marker] → tests on each text writer and on derived-field canonicalisation; the marker is a model field, so `model_copy` keeps it.
- [`x in y` and `contains(y, x)` in one query have different IDENTITY text, so they are told apart before binding] → harmless: after binding they are one key and one SQL expression.
