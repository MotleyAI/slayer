## Context

See proposal.md, Why. Facts the approach rests on, checked on `main` at `c7108561f`:

- The gate's query-case comparison (`_cell_problem` in `tests/_ossie_gate_suite.py`) converts a returned float through `repr` before comparing it with the expected decimal, and every scott sum fits a double. A float result therefore passes; no gate case proves an exact aggregate.
- The gate's shared seeding (`literal`, `TYPES`, `check_seeded` in `tests/_ossie_gate_fixtures.py` and `tests/_ossie_gate_suite.py`) writes a decimal as a bare numeric literal and gives SQLite a `DECIMAL(18,4)` column, which has numeric affinity: an 18-digit value is stored as a rounded double.
- The Layer 2 claim reads `OPEN_CLAIM_CONDITIONS`, a tuple in `tests/test_dev2220_compliance_page.py` that no executed check backs.
- Ossie 0.3.0, `core-spec/spec.md`: a `nonportable_dialects` entry is opaque and "implementations MAY ignore" it; a dataset's `name` is a "string", "Unique identifier", with nothing on whether its value is identifier syntax.
- SLayer reads a field's entry for the datasource's dialect but always runs a metric's `sql` when it has one.

Principles that apply: `system.arc42.md` §3 principle 13 (one SQL front end: every Layer 2 query in SLayer SQL has Ossie Layer 2's meaning). The change touches no production code, so no element principle is strained; no arc42 or model edit is needed. The spec stays attached where `compatibility/ossie-compliance` is mapped today.

Structural cause: a claim blocker that is a hand-kept line lets the page run ahead of, or lag behind, the gate. The fix makes every Layer 2 claim blocker a declared, executed cell, so the bug class (a page claim no test decides) cannot recur.

## Goals / Non-Goals

**Goals:**

- An executed case on all nine Tier-1 databases that fails when an aggregate over a `Decimal` runs through a float.
- A Layer 2 claim that follows the declared cells alone.
- A page whose format rows are exactly the behaviours that depart from Ossie 0.3.0.

**Non-Goals:**

- The two `DateTimeTz` behaviours (DEV-2700).
- Any change to how `AVG` over a `Decimal` is typed: it stays `Float` (DEV-2697's ruling); the case does not cover it.
- Running a metric's entry for the datasource's dialect: SLayer keeps ignoring it when the metric has `sql`.
- Reading a stored name's quote marks as identifier syntax; the upstream question is DEV-2711.
- A page sentence on which form of a metric runs; that rule goes to `docs/concepts/datasets.md`.

## Decisions

1. **The exact-aggregates case covers `SUM`, `MIN`, `MAX` and `AGG(total)`.** Alternative: `SUM` only, as the issue words it. Taken because the closed condition reads "an aggregate over an exact numeric", and a float path loses digits of an 18-digit `MIN` or `MAX` too. (user)
2. **Layer 2 is claimed "full, under `conformance="ossie-l2"`" with the Layer 1 caveat, checked like Layer 3's.** Alternative: claim without the caveat. Taken because a Layer 2 query using a refused regular-expression function is refused on MySQL and on SQL Server before 2025. (user)
3. **The page states the plain-string name ruling, backed by a probe.** Alternative: say nothing. (user, approved wording) "Ossie does not say whether a name's value is an identifier or a plain string; SLayer reads it as a plain string, so quote marks in a stored name are part of the name."
4. **Row `format-metric-dialect` is removed, its probe kept inverted as a passing test, the page says nothing, and `docs/concepts/datasets.md` gains the metric rule** in its "Which form runs" bullet: a metric with `sql` always runs its `sql`, also when it holds an entry for the datasource's dialect. Alternatives: delete the probe; add a page sentence. Taken because Ossie permits the behaviour outright, so it is neither a departure nor a ruling on an open point, while the choice stays pinned by an executed test. (user)
5. **The claim-condition mechanism is removed; the case is a declared Layer 2 cell family.** Alternative: keep `OPEN_CLAIM_CONDITIONS` empty, as the issue words it. Taken so that every claim blocker is an executed test and Layers 2 and 3 follow one rule. (user)
6. **Fixture values lie beyond a double's precision** (`12345678901234.5678`, `12345678901234.5679`, `12345678901234.5681`), within the gate's existing `DECIMAL(18,4)` kind on the eight databases that have a decimal type. Alternative: small values such as `0.10`, which prove exactness only through the `SUM` value and the result's type. Taken because it proves all three aggregates by value. (default)
7. **Each result cell must be a `Decimal`, checked by a checker of the case's own** (`type(got) is Decimal`, then equality by value), because the shared comparison accepts floats. (default) (codex)
8. **The model is a plain Ossie document whose field names no `db_type`**, since that is the document the claim is about. (default)
9. **The remaining `DateTimeTz` gaps name DEV-2700 as their fixing issue**, per the issue's item 4. (default)
10. **`AVG` is outside the case; the page states it returns `Float`.** From DEV-2697's ruling; Ossie's Numeric Semantics does not fix its type. (default)
11. **The expected sum is `37037036703703.7038`.** The plan first carried a mis-added figure; the tests assert the arithmetic from the fixture rows rather than a second literal. (codex)
12. **SQLite keeps the fixture's column as decimal text through an explicit storage choice of the fixture**, with a quoted literal and a decimal-aware read-back, each tested directly (`seed_statements`, `check_seeded`). The scott fixture keeps its `DECIMAL(18,4)` column. (codex)
13. **The case has a state registry of its own**, read by the page check under the id `exact-aggregates`; it is not an entry of the generated-family registry, which would label it `generated-exact-aggregates`. The declared-equals-discovered check covers it. (codex)
14. **Three name probes, not two**: stored `Order Lines` read as `"Order Lines"` passes; stored `"Order Lines"` (with the marks) read as `"""Order Lines"""` passes; stored with the marks and read as `"Order Lines"` raises `UnknownReferenceError`. The third keeps the negative reading the old probe held. (codex)
15. **The exact-aggregates cell is listed on the page like an Appendix A example** (when planned or refused) **and stays out of the per-database query-case counts.** (codex)

## Risks / Trade-offs

- [A server database's driver returns a decimal aggregate as something other than `Decimal`, or `SUM` over its 18-digit decimal overflows or cuts scale] → the manual `ossie-compliance.yml` run on the branch is an acceptance step; a failure there is a finding to bring back, never a reason to weaken the case or mark it a gap without asking.
- [Upstream answers DEV-2711 with "quotes are identifier syntax"] → the page sentence and the two with-marks probes are the places to turn back into a planned row.
- [A future Layer 2 shortfall has no failing test yet] → it cannot withhold the claim until a gap cell exists; that is the intended discipline.
- [`tests/shard_durations.json` names test ids this change renames or removes] → check whether the file is generated or hand-kept before editing it.

## Migration Plan

None: docs and tests only. Rollback is a revert.
