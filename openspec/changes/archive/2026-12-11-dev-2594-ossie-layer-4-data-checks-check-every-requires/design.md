## Context

See proposal.md for motivation. Current state:

- `slayer/ontology/use.py` plans the data checks per walked mapping: value constraints per mapped position (`requires_violation` substitutes the mapped expression into a plain formula) and required links (single path `E.r`, the wider reading counting referenced identifiers). `_rules_not_checked` lists every other `requires`, per mapping, with prose reasons. Plans are query dicts whose Mode B text is built with f-strings.
- `slayer/ontology/rules.py` compiles `derived_by` entries: `_Entry.condition` turns a formula into a Mode B tree over concept references; paths must start from the first role (the head); a fact comparing an entity is `outside_subset`.
- `slayer/ontology/rewrite.py` rewrites a concept query into stages over the mapped datasets, reading the ontology through `Readable` (every resolving mapping targeting it, objects from `object_mappings` of the concept and its subtypes).
- `QueryEngine._ontology_findings` runs each plan's `count` and `sample` queries through `execute`, under the caller's policies; a failure becomes a `not_checked` finding with `str(exc)`.
- Probe (this branch's merge base `d7695d82f`): a derived unary `Person.modest` by `NOT (Person.monthly_income > 500)` returns `false` for a person with no `monthly_income` link on SQLite and DuckDB; Ossie's reading is `true`. Every concept query over a mapping holding `==` emits a `DeprecatedSpellingFutureWarning`, because `parse_mapping_expression` reads through `parse_expr`, which records legacy spellings.

Ossie sources: "Semantics of the Ossie ontology language" (Working Group, `1Vx1qtw-PK6LPLBOOI905eb7sPJz-87-3BW2Hagt0NO4`) §4 (context-free interpretation: a path `Person.name` is `x ∈ Person ∧ x ∈ π1(Person.name)`) and §5.1–§5.4 (closing per context); `ontology/ontology.md` (objects come from `object_mappings`; links hold no NULL).

Applicable principles: system §3.4 (check queries are query dicts; SQL is built by the engine), §3.7 (checks run under the caller's policies), §3.8 (the formula grammar and every Mode B text come from `core.syntax`; check plans are trees written by the canonical writer, no f-string composition); core §5 (typed reasons), §6 (warnings are payloads; Ossie text raises none); ontology §3 (report, never rewrite), §4 (unchecked is listed), §6 (exact or refused: a rule is checked exactly as Ossie reads it, or listed with its reason). Spec attachment: all three deltas are in the cross-cutting `ontologies` group; `architecture/index.yaml` and `architecture/model.c4` do not change. If measured import edges differ from the model, stop and ask before editing it.

## Goals / Non-Goals

**Goals:** the three deltas under `specs/`.

**Non-Goals:**
- Changing how a query is evaluated, other than the two-valued correction of rule conditions the concept-queries delta specifies.
- Checking a relationship rule that reads a further role across a relationship not declared `ManyToOne`/`OneToOne`; it is `not_functional`, as for `derived_by` (DEV-2476 decision 13). It would need a relationship's links as a query population.
- Moving the required-link check onto the concept-query reading.
- Upstream proposals (DEV-2600).

## Decisions

Each entry: the decision, the options weighed, the one taken and why, and who took it.

1. **Structural fix: one compiler, checks as concept queries.** Every `requires` entry is compiled by the condition compiler `derived_by` uses; each document, entity and relationship check is a concept query for its violations, rewritten and run like any query. Options: that / extending the hand-written pattern matching in `use.py`. One code path means everything the compiler reads is checked and everything else carries the compiler's typed reason; populations, joins and policies are the concept-query reading. **(default, structural)**
2. **The two-valued fix goes in the shared compiler**, correcting `derived_by` too. Options: shared compiler / `requires` only with a separate issue for `derived_by`. **(user)** — "Always go for the structural fix unless the cost is really, really prohibitive."
3. **Two-valued atoms by operand guards**: every atom carries `<operand> IS NOT NULL` for each operand expression (paths, function calls, arithmetic), not only paths. Options: path guards only / whole-operand guards / `COALESCE(atom, FALSE)` / `CASE WHEN atom THEN 1 ELSE 0 END = 1`. Path guards miss a function or division yielding NULL; `COALESCE` over a predicate is invalid on SQL Server; `CASE` is total but makes every rule filter non-sargable. `IS NOT NULL` on a value is portable and keeps comparisons sargable. A database that raises on division by zero fails the check, listed `query_failed`. **(codex)**
4. **The compiler reads entity comparisons and paths from bound role variables, for both rule kinds.** Entity `==`/`<>` and facts with an entity argument compare every identifying value; a path from a bound variable continues from its bound path. Options: both rule kinds / `requires` only behind a mode flag. One compiler, one meaning. **(default; user approved as an extension)**
5. **Relationship context by role substitution**: the population is the first role's objects with a link of the relationship (an existence test); a further role's variable is replaced by the path through the relationship, which needs a binary relationship declared `ManyToOne`/`OneToOne` (else `not_functional`; arity three or more reading a further role: `outside_subset`). Violations count first-role objects, once each. **(default)**
6. **Relationship rules over to-many links counted by subject** (codex suggested link populations): a rule reading only the first role is exact counted by subject, stated in the spec and tested with several links per subject; a rule reading a further role across a non-functional relationship stays `not_functional`, as `derived_by` does. **rejected in part (codex), user approved**
7. **Missing link is a violation**, following §4: a path atom asserts the link exists. A flight with a scheduled departure and no scheduled arrival violates `Flight.scheduled_departure < Flight.scheduled_arrival`. **(default, following Ossie)**
8. **Entity populations are the concept-query reading** (objects from `object_mappings` of the concept and its subtypes, distinct, no NULL identifier part), tested with a subtype's objects and duplicate mapped objects. **(codex)**
9. **The required-link check keeps its wider reading** (referenced identifiers count, DEV-2476 decision 11); new entity checks read only `object_mappings`. Options: keep / move `required_link` onto the new reading, losing the "known only from references" finding. No regression. **(default)**
10. **Rule checks and not-checked rules are per ontology**, built from `readable(use, ontology)` as `rule_findings` is, outside the per-mapping loop, naming the first mapping as `not_evaluated` findings do. Value and required-link checks stay per mapping. Options: per ontology / per mapping. Concept queries read every mapping together; per mapping would duplicate checks and miss cross-mapping rules. **(default; codex)**
11. **Document level**: a closed boolean combination of comparisons over literals, arithmetic, functions and `AGG[ e WHERE F ]` without `GROUP BY` over one anchor each, and `EXISTS ( F )` over one concept variable (read as `COUNT[...] > 0`). A formula with neither reads no data: not checked (`outside_subset`); Ossie §5.1 frames global rules as statements about objects and links. (user) One stage per aggregate, a final query yielding one row when the formula fails; finding violations `1`/`0`, no samples. **(default)**
12. **Value-type rules stay per mapped position**, the plain subset widening to every single-variable condition the compiler reads (functions, arithmetic). Positions report the dataset, field and value, which per-role concept queries would lose. **(default)**
13. **New finding kind `rule`** for document, entity and relationship checks; `constraint` stays for value checks. The `OntologyCheck` literal, `summary`, REST/MCP/CLI docs and the report-only and force-clean tests cover it. **(default; codex)**
14. **Typed `not_checked` reasons**: `reason` is a `ConceptQueryReason` value (gaining `query_failed`, `unresolved_mapping`), `detail` names its subject (construct, name, member, database message, mapping problems); `summary` reads "… is not checked (`reason`): `detail`". Existing several-dataset, rejected and unresolved findings move to the typed shape. **(default, consistency; codex)**
15. **Inspect of an ontology shows each `requires` entry's ontology-only reading** (checked form or typed reason), with the fields `derived_by` entries carry; mapping-level reasons are not shown there, an ontology being inspected without a mapping. **(default; user approved as an extension; codex)**
16. **Field annotations**: a checked rule that is no domain is shown as written in `domains`; `not_checked` lists only rules not checked. **(default; user approved as an extension)**
17. **Ossie text never records Mode B legacy spellings**: mapping expressions and formulas are read without noting deprecations, on save, rewrite and check. Upstream's flights mapping writes `FLIGHT.diverted == TRUE`; `queries/expression-grammar` limits the warning to fresh SLayer input and forbids warning on SLayer's own text. Folded in: the checks run through this reader. **(default, user rule "structural fix")**
18. **Check plans are trees** written by `core.syntax`'s canonical writer; `use.py`'s f-string plans are brought into line (system §3.8). **(default)**

## Risks / Trade-offs

- [Operand guards change `derived_by` results for stored concept queries] → Only results that were wrong under Ossie's reading change; the concept-queries delta states it and the regression scenarios pin it.
- [Missing-link violations flag real-world gaps (e.g. a departed flight with no recorded arrival)] → That is Ossie's reading; each finding names the rule and samples the objects.
- [A check per rule adds two queries per rule to `validate_datasets`] → Flights adds 14; checks are report-only and run on demand.
- [`reason` changes from prose to a typed value] → **BREAKING** noted in the proposal; the prose stays in `summary` and `detail`.
- [The compiler's wider forms make more `derived_by` rules evaluated] → Each is evaluated exactly as specified; DEV-2476's compatibility matrix scenarios for `derived_by` stay.
