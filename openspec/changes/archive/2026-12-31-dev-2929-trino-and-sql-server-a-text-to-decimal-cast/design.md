## Context

`build_decimal_cast` (`slayer/sql/dialects/base.py`) reads text through `_exponent_shifted` on every dialect whose cast
of text to `DECIMAL` cannot read an exponent (`decimal_text_exponent = False`: the Presto family — Trino, Presto,
Athena — and SQL Server). Redshift's `_decimal_text_try_cast` has its own shift (`_exponent_plain`) behind its
`_EXPONENT_DECIMAL` regex guard, and its rounding logic pastes the shifted text in about ten times.

Measured on main (dry run, compact SQL, one cast of a column): Trino 131 KB, SQL Server 140 KB, Redshift `TRY_CAST`
88 KB (10.5 KB with `_exponent_plain` stubbed). The exponent branch is emitted for plain text too, so `'12.5'` costs the
same as `'1e30'`.

Live probes (Trino 483, Presto 0.300, SQL Server 2022):
- `element_at(transform(ARRAY[v], x -> body), 1)` works inside aggregates, in GROUP BY (Presto groups a lambda key by
  select-list position through `_group_lambdas_by_position`), in windows, over an aggregate's result, nested (an inner
  lambda reading an outer one's parameter), and over NULL, typed NULL and `VARCHAR(n)` input.
- SQL Server refuses a scalar subquery inside an aggregate (error 130) and in GROUP BY (error 144); only FROM-level
  `CROSS APPLY (VALUES …)` binds a value.
- All three cast text with 40 leading and 40 trailing zeros exactly, round half away from zero, and overflow on 1
  followed by 40 zeros.
- On main, `CAST('1e-2147483649' AS DECIMAL(10,2))` fails on all three (INT conversion of the exponent) and its
  `TRY_CAST` yields NULL; `CAST('1e2147483648' …)` raises `INTERNAL_ERROR` on Trino.
- On main, Presto refuses any cast to DECIMAL of a `CHAR(10)` value (`strpos(char(10), varchar(1))`), `'12.5'` included.
- Trino 483 plans a lambda nested in a lambda's body about 3.5× slower per level (10 levels 7 s, 12 levels 42 s, 16
  never finished); 20 steps chained in the array argument plan in 0.12 s; Presto 0.300 plans both instantly; both read
  an anonymous ROW by subscript (`r[2]`).

Principles: `python.sql` P1 (AST end to end; a dialect hook returning AST takes only typed, non-callable operands),
P2 (dialect quirks live in `dialects/`), P9 (fail closed), P14 (emitted types are logical types); system P4 (database
SQL is sqlglot AST), P16 (internal names are minted). No arc42 or model edit; the spec delta attaches to the existing
`queries/casts`.

Structural cause: a scalar expression cannot name a value, so a builder reading a value twice copies it and builders
over builders multiply the copies; and the shift exists twice, in base and in Redshift, agreeing by hand. The fix gives
the dialects one way to compute a value once and one shift whose steps each read the input a fixed number of times.

## Goals / Non-Goals

**Goals:**
- A text-to-DECIMAL cast's SQL holds its input once on Trino, Presto and Athena, and a fixed number of times on SQL
  Server and in Redshift's `TRY_CAST`.
- The cast matrix (`tests/_cast_fixtures.py`) runs as one Trino query again.
- Exponent text keeps reading digit for digit (the DEV-2449 cases), and an exponent of any size reads exactly.
- One digit-shift algorithm for every dialect that needs one.

**Non-Goals:**
- Statement-level `CROSS APPLY` binding on SQL Server.
- Moving other builders that read a value more than once onto `bind`.
- A live Athena check (Tier 2).

## Decisions

1. **SQL Server keeps a fixed number of copies; no `CROSS APPLY` hoisting.** Hoisting cannot reach an expression over
   an aggregate, HAVING, ORDER BY over an aggregate, or a JOIN `ON` evaluated before the apply, so it would need the
   inline form anyway: two code paths that must agree. The inline form already grows linearly. (user)
2. **Redshift comes into scope on the shared shift:** `_exponent_plain` is deleted; one shift algorithm instead of two.
   (user)
3. **Presto-family binding is a one-element `transform` lambda**, `element_at(transform(repeat(value, 1), name ->
   body), 1)`. Rejected: `regexp_extract` (SQL Server has regex only from 2025, and it still repeats the input once per
   part); `WITH FUNCTION` routines (a prefix on the whole statement). (default) A chain of steps is bound in the lambda's
   array argument, never its body: each step's lambda returns a ROW of every value bound so far,
   `element_at(transform(repeat(<previous step>, 1), r -> ROW(r[1], …, r[k], <step k+1>)), 1)`. (user) `repeat(x, 1)`,
   not `ARRAY[x]`: sqlglot parses nested `ARRAY[…]` super-linearly (20 levels: 174 s). (user)
4. **The shift pads the digits with `_SHIFT_PAD_LIMIT` (40) zeros on both sides** and places the point at pad + point,
   replacing the three-branch `CASE`; the point and the digits are each read a fixed number of times. The point is
   clamped to the padded text: a point more than 40 places left of the digits reads as `0.<40 zeros>digits`, which
   rounds to 0 at every scale up to 38, as the true value does; a point more than 40 places past the digits reads as
   the digits and 40 zeros, which overflows at every precision up to 38, as the true value does, or is 0 when every digit
   is 0. (default)
5. **`bind(value, body, *, name)`**: `body` reads the value as the column `name`, minted (system P16) against the
   identifiers of `value` and `body`; only expression operands, never a callable (P1 hook law). (default)
   `bind_steps(steps, body)` binds a chain of (name, value) steps, each value reading earlier names; `bind` is its
   one-step case. (user)
6. **The default `bind` writes a copy of `value` at each read of `name`;** only the Presto family overrides it. (default)
7. **One outer `bind` of the trimmed input wraps the whole cast** — the `ILIKE '%e%'` test and both branches — so the
   input appears once on the Presto family (the input sits in `ARRAY[...]`, outside the lambda). (codex)
8. **The spec gains an ADDED requirement** in `queries/casts`, after the precedent "Work grows linearly with nesting and
   chain length" (`queries/expression-grammar`). (default)
9. **Other multi-read builders are not moved to `bind`;** scope is the decimal cast. (default)
10. **Athena binds through the Presto family;** no live check (Tier 2); an emission test pins its rendering. (default,
    codex)
11. **The DuckDB semantics tests also run through a DuckDB lambda `bind`** (`list_transform`), so the bound form is
    tested locally. (default)
12. **The pad's edges are pinned by tests**: the exact ±40 boundaries at precisions 1 and 38. (codex)
13. **An exponent with more than 9 significant digits is clamped to ±999999999 before its `INT` conversion**, so the pad
    clamp decides it: a huge negative exponent yields 0, a huge positive one the cast's own overflow (NULL under
    `TRY_CAST`). It fixes a bug on main (the cast failed or yielded NULL, and Trino raised `INTERNAL_ERROR`). (codex,
    user approved the extension)
14. **The Presto family reads the cast's input as `VARCHAR` before trimming**, fixing Presto's refusal of a `CHAR` value
    (`strpos` takes no `CHAR`). (codex, user approved the extension)
15. **GROUP BY on Presto needs no new rewrite:** SLayer groups by projected dimensions, and the existing
    `_group_lambdas_by_position` covers a lambda key as it does every list lambda; live tests pin a text-to-DECIMAL
    dimension and filter on Trino and Presto. (codex, risk rejected, tests folded)
16. **No name capture:** the lambda body reads only minted names and the input sits outside the lambda; AST tests pin
    distinct names for nested binds and a real column spelled like the placeholder left alone. (codex, risk rejected,
    tests folded)
17. **Lambdas are tested in each emission context the cast takes:** an aggregate argument (the matrix), a dimension, a
    filter. (codex)
18. **Redshift's malformed-text handling is unchanged:** the shared shift runs only behind `_EXPONENT_DECIMAL`, so no
    malformed text reaches it; Redshift's live cast matrix and `TRY_CAST` exponent cases run in CI. (codex, risk
    rejected, tests folded)
19. **A whole-query size test** renders the `check_author_casts` matrix query for Trino, pretty-printed, well under
    1,000,000 characters. (codex)
20. **`bind` has behaviour tests:** the default copies the value, replaces only `name`, and never mutates its inputs.
    (codex)
21. Rejected (codex): computing each step literally once on SQL Server — decision 1. Rejected (codex): an overflowing
    exponent turning the shifted branch NULL — decision 13 covers it.
22. **Redshift's `TRY_CAST` reads the shifted text a fixed small number of times:** its rounding works from the shift's
    padded digits and point instead of pasting the shifted text into each step, so the shared shift (decision 2) shrinks
    Redshift's SQL instead of growing it (main: the shift is pasted 14 times, 420 copies of the input). (user)

## Risks / Trade-offs

- [SQL Server and Redshift still repeat the input a fixed number of times] → linear growth, pinned by a growth-bound
  test; SQL Server has no 1 MB limit, Redshift's is 16 MB.
- [Lambda binding changes every Presto-family cast's SQL shape] → live matrix, dimension and filter tests on Trino and
  Presto; Athena pinned by emission only.
- [The pad clamp changes results at extreme exponents] → the invariant in decision 4 and boundary tests (decision 12).
- [Redshift's rounding is restructured (decision 22)] → Redshift's live cast matrix and `TRY_CAST` exponent cases in CI,
  and its existing unit tests.
