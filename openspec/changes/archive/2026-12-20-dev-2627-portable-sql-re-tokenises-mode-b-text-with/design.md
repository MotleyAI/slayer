## Context

See proposal.md › Why. The grammar already reads every form in question: `_fold_arith` turns `+` / `-` interval arithmetic (scaled via `_scaled_interval`, parenthesised via `_PRIMARY`) into a `date_add` `ScalarCall`, and `_fold_casts` turns each `::` into a `Cast`. Those folds build new nodes and keep no source position. `core.syntax` already hosts span-based writers (`respell_references`, `rewrite_colon_spans`, `unwrap_agg_calls`) and span side tables populated only while a dedicated reader runs (`reference_spans` → `_STATE.refs`, `filtered_spans` → `_STATE.filtered`, both under `_PARSE_LOCK`, read against offset-preserving `_bound_strings` / `_mask_placeholders`).

Principles that apply: system §3.8 (one reader and writer of Mode B — the one being fixed; `[enforced: test:tests/test_dev2172_one_mode_b_reader.py]`); python.core §7 (`core` imports no other SLayer node — holds, all code stays in `core`). System §3.4 (database SQL as sqlglot AST) is not touched: this writes Mode B text, not database SQL.

## Goals / Non-Goals

**Goals:**
- No `tokenize` call in `core/portable_sql.py`; the respelling is found in the parse tree and written by `core.syntax`.
- The output of every form the grammar reads as interval arithmetic or a `::` cast is `DATEADD` / `CAST`, proven equal to the input's tree.

**Non-Goals:**
- Keeping comments that sit inside a respelled construct (between the base and the operator, inside the interval term, around `::`): they are dropped, exactly as today. Comments and bytes outside a respelled construct are kept.
- Respelling text that does not parse, `INTERVAL` forms the grammar refuses (`INTERVAL '1 day' - x`, unknown units), dialect entries, or `CAST(…)` / typed-literal / `json_value RETURNING` casts.
- Any stored-upgrade step: newly covered forms are respelled on their next save, export or import, through the existing callers.

## Decisions

1. **The writer lives in `core.syntax`; consumers get no span reader.** Alternatives: expose interval/cast spans and let `portable_sql` compose `DATEADD` text. Rejected: principle 8 forbids consumers composing Mode B, and `respell_references` / `rewrite_colon_spans` are the precedent. (default)
2. **`::` casts move off tokens too.** `_casts` also calls `sqlglot.tokenize`; the acceptance criterion removes the known-violation entry, which needs both gone. (default)
3. **Spans survive the folds through a side table.** While the portable reader runs (a new `_STATE` slot, `None` otherwise, like `_STATE.filtered`): each arithmetic operand's resolved node is recorded by node id with its trimmed source span (`pp.Located` on the operand, `_trimmed` for trailing whitespace); each fold (`_fold_arith`, `_scaled_interval`, `_fold_casts`) looks up its operands' spans and records the node it produces — a `date_add` with the spans of the whole arithmetic, its base and its interval term (and a scaled factor's span); a `Cast` with the spans of the whole cast, its operand and its type text. A folded result's span runs from its first operand's start to its last operand's end, so chains and nesting compose. Only `::`-produced casts are recorded. (codex)
4. **Rendering is outermost-first and recursive.** The writer starts from the outermost recorded constructs; each renders its pieces by recursing into its sub-spans (base, factor, cast operand), whose own recorded constructs render the same way. No span is replaced independently of its parent, so nested spans never overlap in the output. Bytes between outermost constructs are copied as written. (codex)
5. **Output spelling.** `DATEADD(<unit>, <count>, <base>)` with the unit lowercase singular; a chain nests. Count: a literal count is its folded integer (`x - INTERVAL '3 days'` → `-3`, `x - INTERVAL '-3 days'` → `3`); a scaled count is `<factor> * <n>` in the tree's operand order, the factor alone when `n = 1`; a non-literal count under subtraction is `-(<count>)`. `x::type` → `CAST(<operand> AS <type as written>)`; a cast chain nests. Operand, base and factor are their source text with their own constructs respelled. (default)
6. **The fail-closed proof stays.** The rewrite is returned only when `parse_template(rewritten) == parse_template(text)`; otherwise, or when the text does not parse, the text is returned unchanged. Tree equality already ignores `written` / `written_args`, so `DATEADD` / `CAST` spellings compare equal to the `INTERVAL` / `::` ones. (default)
7. **`core/portable_sql.py` keeps its API and delegates.** `portable_sql`, `portable_expression`, `portable_entity_expression` keep their signatures; callers are unchanged; the module drops `sqlglot` and all token logic. (default)
8. **The law test drops `MODE_B_TOKENIZE_VIOLATIONS` entirely** rather than leaving an empty dict. (default)
9. **Every form the grammar reads is respelled**, including scaled and parenthesised intervals and multi-word / array cast types, as the existing requirements already require. `tests/test_dev2394_portable_sql_unit.py` is aligned: `"x + INTERVAL '1 day' * 2"` moves from `test_text_without_a_provable_respelling_is_kept` to `test_interval_arithmetic_is_respelled` as `"DATEADD(day, 2, x)"`, and its `test_export_emits_portable_sql_only_when_it_is_valid` case changes from `None` to `"DATEADD(day, 2, x)"`. (user)
10. **New scenarios are tested end to end** through the dataset-tool save path in-process on DuckDB / SQLite (unit tier): stored text, unchanged re-save, same values, export passes the native validity check — not only `portable_sql()` output. (codex)
11. **Boundary bytes are tested**: comments and whitespace before / after the base, around the operator, inside a scaled factor, around `::` and the type, plus quoted identifiers and string literals holding `INTERVAL` or `::` adjacent to a replacement. Comments inside a respelled construct are dropped, as today. (codex; dropping (default))
12. **No arc42, `model.c4` or `index.yaml` edit**; the spec deltas only add scenarios to existing requirements. (default)

## Risks / Trade-offs

- [`pp.Located` on every arithmetic operand adds parse cost to every Mode B read] → recording is gated on the `_STATE` slot; the wrapper itself is cheap (`_PRIMARY` is already `Located`); the expression-grammar parse-scaling test (n vs 2n) must stay green.
- [Node-id side tables can alias when a fold rebuilds a node, e.g. `_deferred_intervals` / `model_copy`] → the portable reader keys spans on the nodes the folds produce during the parse and checks identity (`found[id(n)][0] is n`), as `filtered_spans` does; the equality proof catches any residual mismatch by returning the text unchanged.
- [A newly covered form changes stored text on its next save] → intended (the requirements already demand it); values are proven unchanged by the tree-equality gate and the end-to-end scenarios.
