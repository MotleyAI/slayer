## Why

In Ossie Layer 2 a query's `FROM` and joins are authoritative: the rows are standard SQL's rows for those joins, and each
measure is evaluated over its own source rows, each counted once per group (`relational_semantics.md` §7.6, §8.1, G2).
`SlayerQuery` has one population dataset and joins only along declared `LEFT`/`INNER` equi-join relationships, so 20 of
upstream's 35 Layer 2 compliance scripts (`b01`–`b20`, 28 queries) have no `SlayerQuery`. Upstream has since also
replaced `TO MEASURE` with `METRIC(expr) AS name` and added cases for joins without measures and for a semantic model
named in `FROM`.

## What Changes

- A query's `population` may be a **joined relation**: aliased datasets and sibling stages under `inner`, `left`,
  `right`, `full`, `cross`, `natural` and `using` joins, with any Mode B boolean `ON` over fields. Its rows are SQL's
  rows. A plain aggregate over its fields counts its rows; a metric reached through an alias counts that alias's
  source rows once, null-padded rows contributing nothing (semantics Axiom 16).
- Row identity of an alias: its dataset's `primary_key`, compared null-safely, beside a presence marker; a keyless
  operand is numbered once per statement; a stage operand's identity is its grain, or a row number.
- A raw-row stage carries its population's measures with their row identity; DEV-1768's re-definition of a measure
  over a raw-row stage's columns is replaced, and its refusal of a row-limited subquery whose metric reads another
  dataset is lifted.
- SLayer SQL lowers `FROM … JOIN …` (every join type, `NATURAL`, `USING`, nested joins, subquery and CTE operands) onto
  the joined relation, and correlated subqueries whose correlation is not an equality to an outer column onto a
  joined relation.
- `METRIC(expr) AS name` defines a measure. `TO MEASURE` is deprecated under the `slayer` conformance (removed in 3.0)
  and refused under `ossie-l2`.
- Every Tier-1 database runs joined relations; a join a database lacks is emulated, else refused with a typed error
  listed on the compliance page.
- Upstream's `compliance/query/` and `core-spec/relational_semantics.md` are re-vendored to upstream `main`; every `b*`
  case, `e01`, the cases of `join_without_measures.ost` and Appendix A.2–A.7 pass.

## Capabilities

### New Capabilities
- `queries/joined-relations`: a query's population as a joined relation — its form, its rows, references into it,
  alias row identity, measures per alias, plain aggregates over it, policies, closure and database coverage.

### Modified Capabilities
- `queries/population`: `population` also accepts a joined-relation object.
- `queries/multi-stage`: a raw-row stage carries its population's measures with their row identity.
- `lang/statements`: the grammar gains `NATURAL JOIN`, `USING`, `METRIC(…)`; joins are no longer refused.
- `lang/relations`: `FROM` holds joins of relations; names resolve across aliases.
- `lang/measures`: `AGG` over joins, `METRIC`, `TO MEASURE` deprecated; refusals updated.
- `lang/conformance`: `ossie-l2` refuses `TO MEASURE`.
- `lang/query-results`: joined statements return SQL's rows; correlated subqueries of any correlation.
- `lang/compliance-cases`: the re-vendored cases, all passing; Appendix A.2–A.7.

## Impact

- `slayer/core/query.py` (population form), `slayer/core/syntax.py` (grammar), `slayer/lang/` (binding, lowering),
  `slayer/engine/` (binding, planning of a joined population, stage schemas), `slayer/ir/` (planned joined relation),
  `slayer/sql/generator.py` and `slayer/sql/dialects/` (join emission, emulation), `scripts/ossie_schema_drift.py`.
- The query JSON schema (MCP, REST) gains the joined-relation object for `population`.
- `architecture/semantics.arc42.md`: Axiom 16 and a Principle 1 sentence (approved).
- Docs: `docs/interfaces/slayer-sql.md`, `docs/concepts/queries.md`, the agent help memory on queries,
  `docs/interfaces/ossie-compliance.md`.
- Depends on DEV-2502 (merged first) for the correlated-subquery part.
