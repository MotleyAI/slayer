## Context

See proposal.md (Why). `RedshiftDialect` (`slayer/sql/dialects/redshift.py`) subclasses `SqlDialect` directly with
Postgres system schemas and type decoding; it declares `TIER2_LIBRARY`, no lists, no timeout, no driver facts, no
typed fields, no read-only hooks. The Tier-1 set is `tests/_ossie_gate.py` `TIER1`, read by ~78 test modules.

Live facts the design rests on (Redshift Serverless 1.0.613398, workgroup `slayer-ci`, eu-central-1, probed
2026-12-19):

- `redshift_connector` 2.2.1 and `psycopg2` through `sqlalchemy-redshift` 1.0.0 both work on SQLAlchemy 2.0.49:
  verbatim (`no_parameters`) execution of SQL holding `%`, `%%`, `%s`, `:name`; Inspector columns with comments,
  PK, FK, table comment, `SUPER`; typed values. SQLAlchemy's `postgresql` dialect cannot connect to Redshift
  (`unrecognized configuration parameter "standard_conforming_strings"`).
- A warm statement is one round trip (~21–25 ms) under autocommit; driver-managed transactions cost
  `redshift_connector` ~8× that.
- `SET default_transaction_read_only TO on` is a real session setting: later writes fail `25006 transaction is
  read-only`, reads work; psycopg2 also takes it as `options=-c default_transaction_read_only=on`.
- `SET statement_timeout = <ms>` and `SET LOCAL` work; a slow statement fails `57014`.
- `SUPER`: `JSON_PARSE`, `ARRAY(...)`, `GET_ARRAY_LENGTH`, `IS_ARRAY`, `JSON_TYPEOF`; PartiQL unnesting
  `FROM t AS s, s.tags AS x AT i`, also inside correlated scalar and `EXISTS` subqueries. No `ARRAY_AGG` /
  `JSON_ARRAYAGG`. `LISTAGG(DISTINCT JSON_SERIALIZE(x::SUPER), ',') WITHIN GROUP (ORDER BY x)` is accepted and
  orders by the typed value; `LISTAGG` holds 16,000,000 bytes, beyond which it fails `Result size exceeds
  LISTAGG limit`. `JSON_SERIALIZE` renders INT, DECIMAL, FLOAT8, BOOLEAN and TEXT (JSON-escaped), SQL NULL as
  `null`; DATE / TIMESTAMP / TIMESTAMPTZ cannot be cast to `SUPER`. Both drivers return a `SUPER` cell as JSON
  text (type OID 4000), SQL NULL and JSON `null` as `None`.
- Native: LEFT, RIGHT, LPAD, RPAD, REVERSE, REPEAT, CHR, ASCII, STRPOS, SPLIT_PART, PI, trig, ATAN2, CBRT,
  RADIANS, DEGREES, `JSON_EXTRACT_PATH_TEXT`, REGEXP_COUNT / SUBSTR / REPLACE, `~`, `CURRENT_TIME`, `TRY_CAST`,
  `CONVERT_TIMEZONE` (IANA, DST-correct), MEDIAN, PERCENTILE_CONT, STDDEV / VAR. Absent: `CONCAT_WS`, `CORR`,
  `COVAR_*`.
- TLS: `sqlalchemy-redshift` defaults both drivers to `sslmode=verify-full` (psycopg2 with its bundled Amazon CA
  as `sslrootcert`); `verify-full` connects; the endpoint refuses plaintext; `redshift_connector` takes `ssl`,
  `sslmode`, `ssl_insecure`, no CA.

## Goals / Non-Goals

**Goals:** every Tier-1 test passes on Redshift; quirks only in `dialects/redshift.py` (`python.sql` §3.2);
read-only and one-request-per-statement hold (`python.database` §3.5, §3.7).

**Non-Goals:**
- IAM / SSO authentication — not in the issue; the default driver keeps it reachable later.
- `transaction_pooler` on Redshift.
- Provisioned clusters as a separate CI target — same SQL surface; the suite runs on Serverless.

## Decisions

Decisions log (from planning; tags: `(user)` user's choice, `(default)` obvious default or precedent, `(codex)`
Codex finding folded in):

1. Default driver `redshift+redshift_connector`, extra `sqlalchemy-redshift` + `redshift-connector` — named by the
   issue, no blocker found live. (default)
2. `psycopg2` also supported — it works today and is live-verified read-only; refusing it would regress
   `redshift+psycopg2://` URLs. (default)
3. Every other driver refused, and a non-`redshift` URL backend on a `redshift` datasource — the read-only law
   needs a known mechanism per driver; the Postgres dialect cannot connect to Redshift, so nothing working today
   is lost. MotherDuck / ClickHouse precedent. (default)
4. `sqlalchemy` floor `>=2.0.45` — `sqlalchemy-redshift` 1.0.0's requirement. (default)
5. Read-only at session level (`default_transaction_read_only`), not per transaction — the probe overturned the
   issue comment's premise; §3.5 starts transactions read-only only where no session mode exists. psycopg2:
   startup option keeping the URL's own `options`; `redshift_connector`: a connect listener, ordered before any
   other session statement. (default)
6. `transaction_mode = "dialect_autocommit"` — one round trip per warm statement; sqlalchemy-redshift's
   `redshift_connector` dialect cannot report autocommit, so SLayer reads the driver connection's own `autocommit`
   (the Snowflake precedent). (default)
7. Session statement timeout; no transaction-local variant without a pooler mode. (default)
8. Lists on `SUPER` (the issue's "decide") — Redshift can hold, unnest and build lists; refusing would keep a
   restriction the database does not impose. (default)
9. List building via `JSON_PARSE('[' || LISTAGG(...) || ']')` — the only list-building mechanism Redshift has; its
   16 MB ceiling fails loudly. (default)
10. `SUPER` ingestion inference per the Snowflake untyped-array rule; non-array `SUPER` stays non-list. (default)
11. Library, `TRY_CAST`, time zones and the other Tier-1 enumerations widened to what Redshift computes exactly,
    verified live per function; `CORR` / `COVAR_*` through the base's variance-based emission. (default)
12. Redshift in the Ossie compliance gate — the spec defines Tier 1 by it. (default)
13. CI mirrors `integration-snowflake.yml`; secrets `REDSHIFT_HOST` / `REDSHIFT_USER` / `REDSHIFT_PASSWORD`, env
    `SLAYER_REDSHIFT_*`, local fallback `~/.redshift/slayer_ci.env`. (default)
14. Refusal texts listing the list databases generated from the registry's `native_lists` — structural fix for a
    hand-kept list (`python.sql` §3.9). (default)
15. Password auth only; IAM a non-goal. (default)
16. One PR for the whole issue. (default)
17. Every OpenSpec requirement the change touches is listed explicitly in the deltas. (codex)
18. `LISTAGG(DISTINCT …)` ordered by the typed value — probed and accepted, so collect / element sets / DISTINCT
    `ARRAY_AGG` are exact. (codex)
19. `[]`, `[NULL]`, all-NULL input and NULL list kept distinct exactly as the list specs define, tested per element
    type. (codex)
20. DATE / TIMESTAMP elements travel as JSON strings of their ISO text (they cannot be cast to `SUPER`), ordered by
    the typed value, decoded by `element_type`; per-type round-trip, ordering, equality and JSON-output tests.
    (codex)
21. `SUPER` cells decoded through the dialect's result readers into the one result codec (system §3.9) on every
    output path, per driver. (codex)
22. Emitted-SQL and live tests for every `queries/list-children` scenario. (codex)
23. `SUPER` inference: `IS_ARRAY` on every non-NULL value, then elements' `JSON_TYPEOF` plus an integral check
    (INT vs DOUBLE), per-shape tests. (codex)
24. Driver / URL-form tests; a foreign-backend URL on a `redshift` datasource refused. (codex)
25. Read-only ordering, pool reuse, autocommit and probe tests on both drivers. (codex)
26. TLS always verified `verify-full` under "TLS connections verify the server"; weakening URLs refused; `tls` /
    `ca_certificate` not Redshift fields (`redshift_connector` takes no CA; Amazon's CA is bundled). (codex)
27. Statement-timeout failure-mode tests (sent, aborts, connection usable, re-sent only on change). (codex)
28. Live edge cases for `CORR` / `COVAR_*` before they count as supported. (codex)
29. Every Tier-2-pinning test named in tasks.md and aligned at pr-tests with per-file approval. (codex)
30. Redshift a required Ossie-gate server (a missing secret fails), wired into `engine-setup`. (codex)
31. Rejected (codex): widen the billed workflow's path gate to shared code — `integration-snowflake.yml` gates
    identically for the same billing reason, and the nightly run catches shared-code regressions within a day.
32. Rejected (codex): move secret provisioning out of the plan — it already runs only with the user's go-ahead,
    and CI cannot go green without it.
33. Non-list `SUPER` is Redshift's native JSON type (`json_db_types`), as JSON / JSONB on Postgres and VARIANT on
    Snowflake; `json_value` and the JSON result encoding apply to it. A top-level JSON `null` reads as NULL —
    Redshift itself stores it as NULL (`json_parse('null') IS NULL` is true). (default)
34. Redshift joins the dotted-schema enumerations — quoted dotted schema names are valid there (probed). (default)
35. A `SUPER` column is a list iff it has a non-NULL value and every non-NULL value is an array; an empty column
    ingests as JSON. Re-ingest re-infers every Redshift `SUPER` column, re-typing JSON → `ARRAY` by the existing
    TEXT → `ARRAY` re-type rule and checks, never `ARRAY` → JSON. (default)
36. Redshift's statement timeout is not best effort: a rejected timeout statement fails the query. (default)
37. Redshift's name equality reads the connection's `enable_case_sensitive_identifier` (probed: off by default,
    quoted names then fold their ASCII letters to lower case — `"MixedCase"` and `MixedCase` collide; on, exact),
    as Snowflake's reads `QUOTED_IDENTIFIERS_IGNORE_CASE`. (default)
38. SLayer never changes `enable_case_sensitive_identifier`: flipping it would change how the author's own SQL
    resolves names. With it off, Redshift also lower-cases quoted result aliases (`"orders.Revenue"` comes back as
    `orders.revenue`), so result columns map to their keys without reading the database's labels' case; a live test
    with mixed-case dataset and field names proves the keys. (default)
39. `json_value` over JSON text refused on Redshift; `SUPER` columns only (user) — `SUPER` navigation applies to a
    column or alias only (not `JSON_PARSE(…)`), the correlated-subquery workaround is refused, and
    `JSON_EXTRACT_PATH_TEXT` keeps string escapes, renormalizes numbers and cannot tell strings from objects. A
    derived table parsing the column is a possible follow-up.
40. List functions and element sets use Redshift's `SUPER` array functions (`ARRAY_CONTAINS`, `ARRAYS_OVERLAP`,
    `ARRAY_EXCEPT`, `ARRAY_DISTINCT`, `ARRAY_SORT`, `GET_ARRAY_LENGTH`), probed on the CI workgroup — row-level
    scalars, so no correlated subquery reads a list; NULL elements are removed with
    `ARRAY_EXCEPT(ARRAY_DISTINCT(x), ARRAY(NULL))`, since those functions match NULL elements and `ARRAY_EXCEPT`
    removes one match per element (probed). Element reads, positions and list children stay PartiQL navigation;
    list building stays `LISTAGG`. (user)
41. Element access on a list computed from row columns is refused on Redshift with a typed error naming Redshift —
    PartiQL unnests only a column or alias, and every correlated form over an expression is refused (probed); stored,
    stage and literal lists are unaffected, and list functions over a computed list run. Hoisting the computed list
    into the parent relation is a follow-up. (user)

### Emission shape for lists

- Element reads: a derived table over PartiQL navigation (`(SELECT e AS value FROM r.<col> AS e AT i WHERE e IS NOT
  NULL) AS x`), which Redshift correlates to the row's relation without `LATERAL`; an element test is `EXISTS` over
  the navigation itself, since Redshift cannot decorrelate a derived table under a `CASE`; positions count each
  element's non-NULL predecessors by a second navigation, since no window runs in a correlated PartiQL subquery
  (probed). `list_relation` and `list_exists` are Redshift overrides.
- List functions and element sets: `contains` → `ARRAY_CONTAINS`, `contains_any` → `ARRAYS_OVERLAP`, `contains_all`
  → `ARRAY_EXCEPT` of the wanted list against the held one being empty, `length` → `GET_ARRAY_LENGTH`, each over the
  list with its NULL elements removed; the element set (grouping, comparison, distinct counting, partitioning,
  join-backs) is `ARRAY_EXCEPT(ARRAY_SORT(ARRAY_DISTINCT(x)), ARRAY(NULL))`. A DATE / TIMESTAMP value is compared as its ISO text.
- List building: `JSON_PARSE('[' || COALESCE(LISTAGG(<elem>, ',') WITHIN GROUP (ORDER BY <typed key>), '') || ']')`
  with `<elem>` = `JSON_SERIALIZE(x::SUPER)` (INT / DOUBLE / DECIMAL / BOOLEAN / TEXT) or the JSON string of the
  ISO text (DATE / TIMESTAMP). `collect` filters NULLs and uses `DISTINCT`; `ARRAY_AGG` keeps
  NULL elements (`null`), puts `FILTER` in a CASE, and yields NULL — not `[]` — for no input rows. `LISTAGG` ignores
  a `NULLS` clause, so an `ARRAY_AGG` key whose NULL placement differs from Redshift's default (last ascending, first
  descending) leads with a NULL key.
- Typed decoding of DATE / TIMESTAMP elements happens in the result readers by the value key's `element_type`.

### Credentials and isolation

The suite reads `SLAYER_REDSHIFT_HOST` / `_USER` / `_PASSWORD` (optional `_DATABASE` = `slayer_ci`, `_PORT` = 5439),
falling back to `~/.redshift/slayer_ci.env`; `SLAYER_REDSHIFT_REQUIRED=1` turns a skip into a failure. Each
session seeds its own `slayer_test_<uuid12>` schema through a plain engine and drops it; queries run through
SLayer-built (read-only) engines.

## Risks / Trade-offs

- [GitHub runners are in the US, the workgroup in Frankfurt: ~90 ms per statement] → the suite batches seeding;
  after the first green runs the RPU-hours used are reported against the 50 RPU-hour/month cap.
- [`LISTAGG` ceiling 16 MB per built list] → fails with the database's own error, never truncates; documented in
  the Redshift caveats.
- [`sqlalchemy-redshift` breaks on SQLAlchemy 2.1] → the `<2.1` pin stays; DEV-2118 inherits the dependency.
- [`redshift_connector` pulls boto3 / botocore] → only for `motley-slayer[redshift]` users.
- [A user URL with `sslmode=require` stops working] → refused with the typed TLS error naming the fix; the same
  rule every typed-field type already applies.
