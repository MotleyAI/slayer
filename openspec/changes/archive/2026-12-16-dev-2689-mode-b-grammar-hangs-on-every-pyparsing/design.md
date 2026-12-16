## Context

See proposal.md — Why. `slayer/core/syntax.py` builds two precedence levels with `pp.infix_notation`: `_concat_level` (`::`, `**`, unary sign, `* / %`, `+ -`, `|| -> ->>`) over `_PRIMARY`, and `_PREDICATE` (comparison suffixes `_CMP_SUFFIX`, `NOT`, `AND`, `OR`) over `_concat_level`. pyparsing 3.3.3 implements `infix_notation` as an iterative shunting-yard (`_InfixNotation`); every other release builds one recursive `Forward` per level with a `FollowedBy` lookahead that re-parses the lower level, so work is exponential in the level count. The shipped behaviour (what the suite pins) is 3.3.3's — e.g. `2 ** -2` reads as `pow(2, -2)`, which the recursive version cannot read.

Arc42 principles that bind this change: system §3.8 (one reader and writer of Mode B — all of it stays in `core.syntax`), engine P2 (parsing is pure syntax), core P5 (typed errors, stable format — every message kept), system §3.6 (no dataclasses — token markers are plain `str` subclasses like the existing `_Suffix` / `_ListItems` slot classes). No arc42 or `.c4` edit is needed; the import graph does not change.

## Goals / Non-Goals

**Goals:**
- Reading cost, nesting depth and chain lengths are properties of our grammar, identical on every pyparsing ≥ 3.1.
- Exact parity with today's 3.3.3 reading: trees, error messages, depth, chain lengths.

**Non-Goals:**
- xdist's INTERNALERROR after the hang watchdog's hard timeout kills a worker — a symptom of the hang that goes with it.
- A floor CI job running the full unit suite.
- Grammar runs on 3.2.x / 3.3.3 in CI (the PR description records a one-time cross-version measurement instead).
- Packrat parsing; a pyparsing floor below 3.1.
- Any change to what Mode B accepts or means.

## Decisions

1. **Precedence is our own table, folding flat operand/operator sequences** (default). `_concat_level` reads `sign* PRIMARY cast* (op sign* PRIMARY cast*)*` — `op` one terminal over `** * / % + - || -> ->>` plus the committed `_FLOORDIV` / `_PIPE` refusals; `cast` is `:: <type>` keeping `_need(_TYPE_SPEC, "'::' needs a type.")`. `_PREDICATE` reads `not* concat cmp_suffix* ((and|or) not* concat cmp_suffix*)*` with `_CMP_SUFFIX` unchanged. Operator tokens become `_Op` markers and casts `_CastTo` markers; one walker in a parse action folds each sequence by a table, loosest first — arithmetic: `|| -> ->>` (left, one run via `_fold_concat`, which keeps its `->` chain state), `+ -`, `* / %` (left, `_fold_arith`), prefix sign (`_signed`), `**` (right, `_pow`; its right operand is the prefix-sign level, so `2 ** -2` and `2 ** -1 ** 2` read as today), operand + casts (`_fold_casts`); predicate: `or`, `and` (n-ary, `_bool`), prefix `not` (`_not`), operand + comparison suffixes (`_comparison_node`). A run of one level folds in one call, as `infix_notation` grouped it (`a and b and c` is one n-ary `BoolOp`); runs of prefix signs and `not`s fold iteratively. Casts fold inside the arithmetic level, so the predicate walker only sees comparison suffixes. Alternatives: one pyparsing element per level (rejected — about twice the stack frames per parenthesis: 15 parentheses / 12 calls at recursion limit 1000 instead of 32 / 29, a regression even without `Group` wrappers at 23 / 18); a custom `ParserElement` subclass doing precedence climbing (rejected — drives pyparsing's private `_parse`, coupling us to internals again).
   Measured with a prototype against today's grammar on 3.3.3: identical trees and messages over 84,213 strings harvested from every `str` constant in `tests/`, `docs/` and `slayer/` (the one diff is decision 3's); 0 diffs on a 6,000-string sample on 3.1.0, 3.1.4, 3.2.5, 3.3.2, 3.3.3 and 3.3.4 at ~2 s each; 7% faster than today on 3.3.3; the same depth (32 parentheses, 29 calls, 26 `CASE`, 25 `coalesce`) and chain limits (800 `NOT` / sign / `OR`, 400 `**` / `||`).
2. **Parity target is today's 3.3.3 reading** (default): trees, messages, depth and chain lengths — the shipped behaviour the suite pins.
3. **A dangling operator fails its whole level** (default), as on 3.3.3: after a sequence, an operator token with no operand following makes the level fail rather than end before it. This keeps `sum(a) FILTER (WHERE a > 1 AND )` → "FILTER (WHERE …) needs a condition." (a plain `ZeroOrMore` stops before the `AND` and reports "FILTER (WHERE <condition>) is missing its ')'."), and keeps `a and` → "unexpected end of expression at column 6." and `abs(a +)` → "syntax error at column 8, near ')'.".
4. **Constraint `pyparsing = ">=3.1"`, no upper bound** (default): 3.0.9 lacks `DelimitedList`, which the grammar uses; 3.1.0 reads the corpus identically. If PR #780's interim `<3.3.4` pin reaches main first, this change relaxes it.
5. **`poetry.lock` moves to pyparsing 3.3.4** (default), so the main suite runs the release that hangs today and the new tests fail without the fix.
6. **Floor guard: one step in latest-deps' Python 3.11 / shard 1 leg** (user). After that leg's unit run, the step reads the pyparsing floor from `pyproject.toml`, installs it, and reruns only the grammar test files (1,355 tests, ~9 s) plus the new test file. Alternatives: a full-suite floor job (rejected — four 12-minute jobs for a one-module dependency; `core.syntax` is the only pyparsing importer); a one-time check (rejected — the floor claim would go stale, this bug's own class).
7. **The duckdb 2.0.1 `Relation.fetchone()` break is fixed here** (user): `tests/test_dev2280_numeric_semantics.py:92` reads with `.fetchall()[0]`, so latest-deps can go green as the acceptance requires; production code only calls `fetchone()` on cursors. Alternatives: xfail (no existing issue covers it), narrowing the acceptance (latest-deps stays red).
8. **xdist INTERNALERROR is out of scope** (user): it is xdist's `worker_workerfinished` assertion after the watchdog hard-kills a worker stuck in a parse; the run is red with hang reports either way.
9. **The requirement is ADDED to `queries/expression-grammar`** (default), under the already-mapped cross-cutting `queries` group.
10. **Linearity is checked by counting operand attempts, never by timing** (default): pyparsing's debug-action hook on the operand element counts attempts at sizes n and 2n, restored after the test.
11. **No packrat** (default): `enable_packrat` is process-global and does not fix 3.3.4.
12. **Dangling-operator coverage is widened** (codex): `AND`, `OR`, `+`, `*`, `**`, `||` and a comparison operator, each before `)` and at the end of the text, each pinned to the message today's grammar gives.
13. **`tests/test_ci_workflows.py` pins the floor step** (codex): exactly one, only on the 3.11 / shard-1 leg, its floor read from `pyproject.toml`, and its test paths.
14. **The linearity scenario covers mixed expressions** (codex): `::` casts with comparisons, `IN` / `BETWEEN` / `LIKE` inside boolean chains.
15. **Rejected (codex): "a cast followed by a comparison drops the comparison."** Casts fold inside the arithmetic level before the predicate walker runs; `a::int = 1`, `a::int is null`, `a::int::text = b::text`, `a::int in (1,2) and b::int between 1 and 2` and `a::text like 'x%'` read identically to today in the prototype. The shapes join decision 14's cases.
16. **Rejected (codex): grammar runs on 3.2.x and 3.3.3 in CI** (user): with no `infix_notation` left, those releases are not special; floor, lock (3.3.4) and latest bracket the range and the count-based test catches the bug class on whatever is installed. The PR description records the cross-version timing (3.1.0, 3.2.5, 3.3.3, 3.3.4) as the acceptance evidence.

## Risks / Trade-offs

- [A future pyparsing changes how `ZeroOrMore` / `MatchFirst` backtrack or report failures] → the floor step and latest-deps run the grammar tests at both ends of the range; messages are pinned.
- [Stack frames per parenthesis differ by Python version] → pr-tests measures today's depths on Python 3.11, 3.12 and 3.14 before pinning the scenario's minimums.
- [The floor step's file list goes stale as grammar test files are added] → `tests/test_ci_workflows.py` pins the list; the count-based test is always in it.
