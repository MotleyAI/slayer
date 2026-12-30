## Context

See proposal.md (Why). Reproduced on Postgres 16 at main 493da1e21: `money` already ingests as `Decimal` with database type `money`, but no read converts it, so values are locale text and `avg`, `money > integer` and SLayer SQL over it fail in the database. A bare decimal cast reads as `DECIMAL(38, 0)` in the one author-cast builder of the base dialect, which every dialect shares; BigQuery's bare `BIGNUMERIC` reaches the same line and rounds to 0.

Applicable principles: `system.arc42.md` §3.8 (one Mode-B reader) and §3.10 (one typing: the bare cast reads the operand's derived type, never its physical column type); `python.sql.arc42.md` §1 (AST end to end), §2 (dialect quirks only in `dialects/`: the money read lives in the Postgres dialect), §14 (emitted types are logical types: a money read emits its logical `Decimal`); `semantics.arc42.md` §4.4 (Ossie superset: Ossie lists bare `DECIMAL` / `NUMERIC` as a required cast target, so it stays valid). No arc42 or LikeC4 edit. Both touched specs are existing cross-cutting specs (`queries`, `aggregations` in `architecture/index.yaml`).

## Goals / Non-Goals

**Goals:**
- One meaning of a bare decimal cast on every Tier-1 dialect, fraction kept.
- The whole `money` bug class closed at the read: every position that reads the field, not each operator.

**Non-Goals:**
- Changing `GREATEST` / `LEAST` semantics (Ossie's NULL rule stays; `compatibility/ossie-compliance` keeps pinning it). Docs only.
- An author's `CAST(x AS MONEY)`: keeps the database's own conversion (D2).
- SQL Server `MONEY`: the driver already returns decimals and `AVG(money)` exists there (D8).
- A field declared `Decimal` over a non-exact column: the bare cast trusts the declaration, as `queries/exact-decimals` does everywhere (rejected Codex F2).

## Decisions

- **D1 (user)** Bare `DECIMAL` / `NUMERIC`: a `Decimal` operand passes through unchanged (no cast rendered), any other operand is cast as to `DECIMAL(38, 9)`, rounding half away from zero, on every Tier-1 dialect; `DECIMAL(p)` stays `(p, 0)`. Alternatives: PR #849's unconstrained `NUMERIC` on Postgres and `(38, 9)` elsewhere — rejected, different digits by dialect against "CAST has one meaning on every dialect"; refusing a bare cast — breaks the Ossie superset (Ossie requires bare `DECIMAL` / `NUMERIC`); keeping `(38, 0)` with a warning — keeps the wrong answers; `(38, 9)` without the passthrough — loses digits of exact inputs (a `NUMERIC(38,10)` column, a wide sum) for no gain. `(38, 9)` matches BigQuery `NUMERIC` and the existing declared-`Decimal` coercion.
- **D2 (user)** An author's `CAST(x AS MONEY)` keeps the database's own conversion (casts: "a type Ossie does not define SHALL keep the database's own conversion"). Alternative: wrap it as `CAST(CAST(x AS MONEY) AS NUMERIC)` typed `Decimal` — rejected, extends a vendor type's meaning for a case nobody hit and needs a spec exception.
- **D3 (default, structural)** `money` is fixed by a Postgres read cast to `numeric` at the field read, keyed on the field's database type, independent of its declared datatype. Alternative: parse `'$1,234.25'` in the result decoder — locale-dependent (`lc_monetary`), and leaves `avg`, comparisons and filters failing in the database.
- **D4 (default)** The money requirement is added to `aggregations/native-type-preservation`, which already owns money's exactness, rather than to `queries/exact-decimals` (the read holds whatever the declared datatype).
- **D5 (default)** BigQuery's bare `BIGNUMERIC` (a vendor type) keeps BigQuery's own conversion instead of rounding to 0; MySQL's bare `DECIMAL UNSIGNED` follows D1 as `DECIMAL(38, 9) UNSIGNED`. Same bug, same builder.
- **D6 (default)** `GREATEST` / `LEAST`: docs only — the SQL-flavour help's function list and the references page — with no wording tests.
- **D7 (user)** `MONEY` / `SMALLMONEY` map to `Decimal` in the reflection type-name table, so reflection, the SQLAlchemy-type reading, the Postgres cursor description, the SQL Server result description and the column-type probe type a money column `Decimal`, as ingestion already does (one typing, §3.10). Alternative: leave the table typing money `Float` — rejected, the same physical type would be `Decimal` when ingested and `Float` when probed (a query-backed or stage column). The planned "remove the entries as dead code" was wrong: they are reached through the SQLAlchemy-type and cursor-description paths. Consequence: a stored probed column over money shows a one-time `Float` → `Decimal` retype when re-probed.
- **D8 (default)** SQL Server `MONEY` needs no change.
- **D9 (codex, F1)** The cast key gains a `Decimal` operand state: binding's cast-source derivation today yields only integer text, another number or text, so the renderer cannot tell a `Decimal` operand. Binding records it from the operand's derived type; the author-cast builder reads it.
- **D10 (codex, F3)** The money read is a dialect read hook that receives the field's database type, applied at every site that reads a field. Today some sites (the planned-dimension read in the generator, two reads in the scope) call the dialect's column read with only the expression and its zone flag; each site passes the field (or routes through the one read path) so the hook can key on `money`. A definition's database SQL (Mode A text, dataset filters) is never rewritten: the hook wraps the field's whole read, so a Mode-A definition whose database type is `money` (`amt * 2`) is read as `numeric` once.
- **D11 (codex, F4)** Stage boundaries: a stage's output is already `numeric`, so a stage column must not need a second conversion; a re-read that still carries the database type `money` casts `numeric` to `numeric`, which is harmless but pinned by a multi-stage scenario (one cast in the SQL).
- **D12 (codex, F6)** Added scenarios: an integer literal under a bare cast, `coalesce` over a `Decimal` under a bare cast, a chained bare cast, a money group/order, and profiling's min/max SQL.
- **rejected (codex, F2)** "No passthrough for a `Decimal` field over a non-exact column": it would make the cast read the column's physical type, a second typing against §3.10; `queries/exact-decimals` already trusts the declaration in every other position, and `f::numeric` vs `(f + 0)::numeric` would differ.
- **rejected (codex, F5)** "Docs only contradicts ossie-compliance": that spec requires NULL propagation, which is the behaviour that stays.

## Risks / Trade-offs

- [Stored queries and metrics with a bare decimal cast change value (`13` → `12.5`)] → the 2.0 upgrade notes state the new value and that 2.0–2.7.0 gave the integer.
- [A non-`Decimal` value past 29 integer digits now overflows a bare cast with the database's error, where `(38, 0)` held 38] → documented with the rule; `DECIMAL(38, 0)` written out keeps the old range.
- [A Postgres field over a `money` column with no recorded database type is not converted] → ingestion and the column-type probe always record it; a hand-written field without it keeps today's behaviour.
- [Postgres `money`'s fractional digits follow the server's `lc_monetary`] → the read is the database's own `money` → `numeric` conversion, exact for the stored value.
