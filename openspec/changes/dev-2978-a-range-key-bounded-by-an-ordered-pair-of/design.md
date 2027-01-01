## Context

Every consumer of a range key reads one start field and one end field, and every consumer of an interval hop reads
one instant expression: the declaration (`core/range_keys.py`), the save checks and the as-of test
(`core/models.py`), hop recognition (`core/relationship_condition.py`), the carried instant
(`core/relationship_walker.py`, `engine/relationship_conditions.py`, `core/keys.py` `AsOfKey`, `core/syntax.py`
`AsOf`), the emitted join (`sql/conditioned_joins.py`, the native as-of branch of `sql/generator.py`), the data check
(`live_schema/range_key_check.py`), storage (`core/slayer_extension.py`) and the renderers (`inspect`, `search`,
`storage/ossie_render.py`).

**Symptom:** a lexicographic test on `(date, seq)` is a free condition. **Structural cause:** bound and instant are
modelled as scalars. **Fix:** both are points (semantics 3.5.1); a single field is a point of one on the same code
path. No pair-specific branch sits beside a scalar one.

Principles that bind the change: semantics 3.5; system 4 (SQL as AST), 10 (one typing), 11 (fail at save time),
17 (errors in the query's language); core 4 (one key kind per meaning: `AsOfKey` gains its index), 5, 8, 9; sql 2
(the row-value as-of form is a DuckDB dialect hook), 9; engine 8 (bounds stored as written).

Spec attachment: no new capability; the deltas extend `models/range-keys`, `models/stored-format`,
`queries/carried-instants` and `sql/conditioned-joins`, all mapped already.

## Goals / Non-Goals

**Goals:**

- A range key bounded by points, an interval hop on a point instant, `as_of(n)`, the data check in lexicographic
  order, on every Tier 1 database.
- A dataset with single-field bounds behaves, renders and is stored exactly as before.

**Non-Goals:**

- The row-value spelling `(a, b) >= (x, y)` in a condition.
- A hop onto a query-backed dataset (DEV-2831).
- Range keys on composite datasets (refused today).
- A native as-of join for a point instant on ClickHouse and Snowflake: each accepts one scalar comparison only.

## Decisions

1. **`as_of()` reads the first value; `as_of(n)` the n-th, counting from 1.** Options weighed: the first value only
   (a later hop on a several-field key could not be written); the whole instant as a row value (needs row-value
   syntax, and a prefix rule for a date-ranged table). A prefix of a point is itself a coarser point, so reading the
   first value against a date-ranged table is sound. (user)
2. **The index is one-based, and the spec, both help topics, the docs and both refusals say so.** (user)
3. **Only the expanded spelling makes an interval hop.** Ossie's expression grammar compares two scalar operands and
   has no row constructor (`core-spec/grammar/OssieExpression.g4:44,65`); the expanded form is valid Ossie and runs
   unchanged on every dialect, while row-value ordering is refused on Oracle and BigQuery, absent on SQL Server and
   differs in NULL handling between DuckDB and the three-valued engines. (default)
4. **`start` and `end` are a name or an ordered list of names**, as the issue writes them; Ossie spells composite
   keys as field lists. No source surveyed declares a several-field bound another way. (default)
5. **An end is open exactly when its first field is NULL; a NULL later field under a non-NULL first is a
   `partial_end` finding.** Option rejected: each NULL end field reading as the greatest value of its type, which
   would make every condition guard every end field. (user)
6. **A range key implies its prefixes.** Ranges disjoint as points have disjoint half-open prefixes
   (`end ≤ next start` gives `end₁ ≤ next start₁`), a row superseded at the same prefix value has an empty prefix
   range, and so a shorter instant relates each row to the last row in effect at its value. A closed prefix range can
   share its boundary with the next row's, so a shorter instant needs an exclusive upper test. The alternative, a
   second single-field range key declared beside the first, draws an `inverted` finding for every row superseded on
   its own date. (default)
7. **Axiom 3.5**, verbatim, its first sentence unchanged and each sub-clause tagged
   `[enforced: test:tests/test_conditioned_relationships.py]`:

   > - **3.5.1 Points.** A **point** is an ordered list of values, compared lexicographically.
   > - **3.5.2 Range keys.** A dataset's **range key** — key fields, a start and an end point, a NULL end reading as the greatest point — states that rows agreeing on the key fields have disjoint ranges.
   > - **3.5.3 Interval hops.** A hop whose key equalities cover a range key's fields and whose condition tests one point of the source row, its **instant**, against the range's bounds or their prefixes is to-one (Axiom 1), and trusted (Axiom 4) when the end is by definition the next start of the same key.
   > - **3.5.4 Carried instants.** In a condition, `as_of(n)` is the n-th value of the nearest earlier interval hop's instant (`as_of()` ≡ `as_of(1)`); a path with none is refused.

   (user, approved wording)
8. **Native as-of join for a point instant on DuckDB and MotherDuck only.** Probed on DuckDB 1.5.2:
   `ASOF LEFT JOIN … ON st.k = l.k AND (st.day, st.seq) >= (l.d, l.s)` returns the generic join's rows except for a
   NULL instant value, which DuckDB orders as the largest and matches. With the equality key written
   `CASE WHEN st.day IS NULL OR st.seq IS NULL THEN NULL ELSE st.k END = l.k` the two forms agree on eleven cases
   (no rows for the key, before the first row, at a start, between rows of one date, NULL `day`, NULL `seq`, NULL
   start `date`, NULL start `seq`). A NULL-test added as a further conjunct did not change the result. The hop
   therefore needs an equality pair. ClickHouse and Snowflake accept one scalar match comparison. (default)
9. **A test of several fields is emitted as written, with no `COALESCE` bound and with an `IS NOT NULL` conjunct per
   instant value after the first (decision 17).** The rewrite exists to drop the `OR`;
   an expanded test keeps its `OR`. A one-value test, a prefix included, keeps the rewrite. (default)
10. **Bounds are stored as written; a payload holding a list bound is version 7.** Version 5 introduced range keys
    and 6 statement text; a release that reads 5 or 6 cannot read a list bound. (default)
11. **`as_of(n)` beyond the instant's length is refused when the path is resolved**, with the missing-instant
    refusal: the length is a property of the path, not of the relationship. `as_of(0)` and a non-literal index are
    refused at save. (default)
12. **A `partial_end` row is counted under no other kind**: its end has no meaning to compare. (default)
13. **One scalar reduction for the data check.** `overlap` uses running maxima and minima, which SQL has for scalars
    only. The check ranks every distinct start and end point of the dataset with `DENSE_RANK() OVER (ORDER BY f₁, f₂, …)`
    and runs the existing scalar flags on the ranks, so counts keep their scalar meaning by construction. A bound of
    one field skips the ranking and emits today's statement unchanged. (default)
14. **Unguarded upper test on several fields: emitted as written, open rows match nothing**, as the single-field form
    already specifies. Codex read this as a contradiction of "open when the first field is NULL"; the declaration
    says what the data means, the guard is the author's. rejected (codex)
15. **A shorter instant is to-one.** Codex objected that two rows starting on one date both satisfy a date-only test.
    They do not: the earlier row's prefix range is `[d, d)`, empty under the exclusive upper test decision 6
    requires. The scenario "A date against a date-and-sequence range key" pins it. rejected (codex)
16. **Scalar assumptions named by Codex are tasks**: `native_match` and the native branch's single end name
    (`sql/conditioned_joins.py:63`, `sql/generator.py:6025`); `AsOf`, its parse, unparse and `AsOfKey`
    (`core/syntax.py:345,3247,4464`, `core/keys.py:673`); `rows_query` and the flags
    (`live_schema/range_key_check.py:55,77,105`); `_Payload.version`, `KNOWN_VERSIONS` and `least_version`
    (`core/slayer_extension.py:33,50,255`). (codex)
17. **An instant holding a NULL value joins no row.** Probed on DuckDB: over the rows `(03-01, 1)`, `(03-01, 5)`,
    `(03-05, 1)` the step `(03-03, NULL)` joins the second row under the condition as written (`day > date` decides
    before `seq` is read) and no row under the NULL-keyed native form of decision 8; no keyed or `COALESCE` form
    returns the as-written result on `(03-03, NULL)`, `(03-01, NULL)` and `(03-05, NULL)` together. The generic `ON`
    therefore tests each later value for NULL, so both forms agree on every database. Options rejected: no native
    join for a point instant; a parity exception for this case. (user)
18. **The native as-of join needs the pairs to be exactly the key.** The generic end is the next start of the whole
    key; a further pair narrows the native join's candidates before the latest start is chosen, so it can pick a
    row already ended by another value of that field. (coderabbit)
19. **The native point join needs each later start field declared not NULL.** DuckDB orders a NULL tuple component
    as greatest, so a start `(d, NULL)` after `(d, s)` leaves the earlier row in effect natively, while the generic
    end `(d, NULL)` matches nothing; no native form reads the next start. The declaration makes that data wrong by
    contract. Options rejected (decision 17): no native point join; a parity exception. (coderabbit)

## Risks / Trade-offs

- **The NULL-keyed equality on DuckDB may defeat the as-of operator's hash partitioning** → the parity scenario is
  the gate; if the plan degrades to a nested loop, compare timings against the generic join before keeping the
  native form, and raise it as a plan question rather than dropping the native form silently.
- **Recognition accepts several operand orders** → each accepted shape and each near-miss is a test; an unrecognised
  shape degrades to a free condition, never to a wrong proof.
- **A release older than this change cannot read a version-7 payload** → the same holds for versions 5 and 6; only
  datasets that declare a list bound are affected.
