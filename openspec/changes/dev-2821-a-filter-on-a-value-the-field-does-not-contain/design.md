## Context

See proposal.md (Why). Samples live on `DatasetField` (`sampled_values`, `distinct_count`); `engine/profiling.py`
caps the list at 50 and leaves `distinct_count` `None` on overflow, so "complete" is
`distinct_count == len(sampled_values)`. Only TEXT (and BOOLEAN, stringified) columns get a value list; a list
column's is over its elements. Execution never profiles today.

Under a session policy, profiling keeps its samples in engine memory, keyed by
`(data_source, dataset, dataset_fingerprint, field, field_fingerprint)`, and never surfaces the persisted ones. The
datasets a query loads, though, come straight from storage, carrying every tenant's persisted samples — a leak waiting
for its first reader. SLayer SQL lowers to native queries before binding (system P13), so one check in the binder
covers both forms; refusals already map a native `QueryPart` back to the statement through `Conversion.written`.

Principles that apply: system P7 (RLS fails closed), P13 (one SQL front end), P17 (in spirit: the warning's place in
the query's own language); core P6 (structured warnings, surfaced twice); engine P1 (typed pipeline: the check reads
bound keys, never text), P3 (storage consulted once: samples ride on the loaded datasets, the binder stays pure),
P6 (phase intrinsic to the value: only row-phase field operands are checked).

## Goals / Non-Goals

**Goals:**
- The loaded datasets carry exactly the caller-visible samples, decided once where they are loaded, so no later reader
  can leak another tenant's values.
- One check, over the query's final bound keys, covers every comparison the query writes, in both query forms.

**Non-Goals:**
- Checking stored definitions (dataset filters, derived fields, saved metric filters): they would warn on every query
  reading the dataset; a save-time check is separate work.
- Profiling at execution: no samples means no warning.
- Range comparisons and `LIKE`/`ILIKE`/regex: a range or pattern need not equal a stored value.
- Column-level collation: SLayer holds none; the table covers each database's default only.

## Decisions

1. **Database-default equality.** On MySQL, MariaDB and SQL Server (case-insensitive by default; MariaDB and SQL
   Server also ignore trailing spaces, MySQL 8 accents) a value matching a sample once case, accents and trailing
   spaces are folded is not absent; every other Tier-1 database compares exactly. Over-folding only suppresses.
   Alternative weighed: exact everywhere with hedged wording — rejected, a false "has no value" claim on MySQL /
   SQL Server (where `GROUP BY` also merges case variants into one sample) trains agents to ignore the warning. A
   testcontainers probe pins each Tier-1 default before the table is fixed. (user)
2. **Scope: every comparison the query writes** — metrics, filters, order keys, every emitted stage, as
   `date_only_notices` walks — not top-level filters only. (user)
3. **Negations included**: `!=`/`<>`, `NOT IN`, negated membership, worded "excludes nothing". Range comparisons and
   `LIKE` excluded. (user)
4. **List membership included**, checked against the element samples (`contains`, `contains_any`, `contains_all`,
   `x in list`, `x = ANY(list)`, `list.value = x`, negations); a scalar is never compared with a list field's own
   samples. (user, on codex finding 7)
5. **Stored definitions not checked** at query time (Non-Goals). (default)
6. **Execution never profiles**: no samples or an incomplete list → no warning, as the issue's "Done when" says.
   (default)
7. **Caller-visible samples on the loaded datasets.** Right after the source bundle is loaded and before
   `bind_read_datasets` rewrites its datasets, the engine (which holds the policy) replaces each loaded dataset by a
   copy carrying exactly the caller-visible samples: persisted ones without a policy (plus engine-held ones on
   read-only storage), engine-held ones only under a policy. The lookup is a cache-only read in `engine/profiling`
   sharing `_served_from_cache` and the cache-key helper, computed on the dataset as loaded so the keys match
   profiling's. Stored objects are copied, never mutated. Nothing confirmed visible → unsampled (P7).
   (default; codex findings 2, 3)
8. **TEXT only** (lists: TEXT elements). BOOLEAN samples are stringified (`"True"`, `"1"`). (default)
9. **Suggestion**: on exact databases the folded match first (first in sample order), then
   `difflib.get_close_matches(n=1)`, else none; on the case-insensitive databases only the close match. (default)
10. **One warning per (field, value) per query**, on dry run, explain, cache hit and data run, recomputed per query
    like the other query warnings; only emitted plans contribute, so a pruned stage never warns.
    (default; codex finding 8)
11. **Naming**: the field by its qualified reference; the place as the query wrote it — the warning carries its
    native `QueryPart`, and `execute_slayer_sql` restates it at the statement part through `Conversion.written`, as
    `in_sql` does for refusals; never reconstructed from filter text. (default, system P17 spirit; codex finding 6)
12. **A complete but empty list** (`[]`, count 0) warns with no suggestion: the claim is true. (default)
13. **Kind `absent_value`**, payload `AbsentValueWarning` (field, value, suggestion, negated, part/location, message),
    twin `SlayerAbsentValueWarning`, in `AnySlayerWarning`. (default)
14. **Only plain row-level field operands**: the compared side must be a row-phase field reference resolving to a
    profiled dataset field; aggregates (`first(orders.status) = 'X'`), transforms, post-aggregate values and stage
    outputs are never checked. (codex finding 4)
15. **The check reads the final keys**: after variable substitution and every coercion in `bind_query_inputs`
    (list arguments, text numbers, zoned comparisons), not beside `date_only_notices` before them. (codex finding 5)
16. Rejected (codex finding 1): "dialect-only matching violates the column-collation requirement". The user chose
    database defaults (decision 1) knowing a non-default column collation can mislead the warning; SLayer holds no
    column collation, and the warning never changes how a comparison runs, so `Comparisons follow the column's
    collation` still holds. Recorded under Risks.

## Risks / Trade-offs

- [A column with a non-default collation (a case-insensitive Postgres/Snowflake collation, a MySQL `_bin` one, a
  case-insensitive Redshift database)] → a wrong warning or a missed one; the warning only advises, and the
  message says "as of its last sample".
- [Stale persisted samples] → a newly added value warns although it matches; a warning, never a refusal.
- [Cache-key drift between the loaded dataset and profiling's key] → the lookup computes keys on the dataset as
  loaded with profiling's own helper; tests cover variable-bound, live-typed and query-backed datasets.
- [`CHAR(n)` columns padding values] → may warn on a trailing-space value on an exact database; accepted.
