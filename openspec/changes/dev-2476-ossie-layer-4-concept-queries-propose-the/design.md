## Context

See proposal.md for motivation. Current state:

- `slayer/ontology/` holds the concept graph (`Ontology`: kinds, supertypes, relationships, `find` / `resolve` through `extends`, `identify_by`), mapping resolution, and in `use.py` the walk of a resolved mapping into `ObjectMap`, `Link`, `Occurrence` and `Edge`, plus check plans built as plain query dicts (stages and `extensions` relationships) that the engine executes (`QueryEngine._ontology_findings`).
- `requires` is read by `core.syntax.read_requires` with the Mode B expression parser; `derived_by` is read nowhere.
- A query list accepts `union` / `intersect` / `except` set queries (`queries/set-operations`); a set query is read "as a dataset with those columns and no relationships".
- `extensions` add query-local relationships (with `cardinality`, `trusted`, `join_type`) to any dataset or stage a query reads.
- `tests/test_dev2172_one_mode_b_reader.py` allows a pyparsing grammar in `slayer/core/syntax.py` only.
- `lang/printer` requires every valid query to print as a SLayer SQL statement and convert back.
- `AccessFilteredStorage` redacts mapping entries reading a hidden dataset; `StorageBackend.ontology_use` builds the caller's `StoredUse` from the filtered methods.
- The flights semantic model declares no keys, datatypes or relationships.

Ossie sources, in order of authority:

1. `ontology/ontology.md` (vendored): relationships have set semantics and no NULLs; "Derivation expressions"; `object_mappings` are the "mappings that populate this concept".
2. Ontology Working Group, "Formula language for ontologies" (Google doc `10fDtwWPmNREaUVmtQ-7aI3Gr2FwPnESjofkjISNBSuk`): Figure 1, variables typed by context, by a concept's or role's name, or by inference; unification of shared prefixes is inner-join; a dataset field in `requires` / `derived_by` is an error.
3. Ontology Working Group, "Semantics of the Ossie ontology language" (`1Vx1qtw-PK6LPLBOOI905eb7sPJz-87-3BW2Hagt0NO4`): `requires` only; `derived_by` semantics "forthcoming".
4. apache/ossie#361: `requires` entries combine by AND, `derived_by` entries by OR, as datalog rules whose results are unioned.
5. Upstream's reference parser, apache/ossie-converters at `f0afd86617ed34cb2eac207b4148469fed9aa0d5`, `ontology/src/ossie_ontology/expr/formula/` (grammar, precedence table, validator), and its RelationalAI converter, which evaluates the four flights rules as `avg(...).per(Airport).where(...)` and looks referenced entities up without creating them.

Probes run while planning (upstream parser at the commit above): it reads `flights.ontology.yaml`; it fails on `sap_business_partner.ontology.yaml` (`LENGTH(...)`), on `people.ontology.yaml` (`<>`), on a parenthesised formula, on an aggregate with one clause, and on `ontology.md`'s `ancestor_of` rules. These are DEV-2600's upstream items.

Applicable principles: system §3.4 (SQL as AST: the rewrite emits query dicts, never SQL), §3.6, §3.7 (the rewritten query runs under the caller's policies), §3.8 and its enforced one-grammar test (the formula grammar is in `core.syntax`), §3.11 (the stored ontology is not guaranteed to fail every query; only queries naming an unevaluated rule fail, and the reason is reported at save), §3.13 (the field has a SLayer SQL spelling), §3.14; core §5 (typed errors), §6 (warnings are structured payloads), §8 (input refuses what it does not read); engine §1, §2 (parsing is pure syntax: names are resolved in the ontology node), §8 (stored queries persist verbatim), §11 (stage names are query-local); storage §2 (access is a view); ontology §1–§4 and the new §5–§6.

## Goals / Non-Goals

**Goals:** `specs/ontologies/concept-queries/spec.md` and the three deltas.

**Non-Goals:**
- A query mode written in the formula language (possible later).
- New `requires` checks (DEV-2594).
- Reading a concept relation by SQL scope in SLayer SQL; `ontology` needs `native_names = TRUE`.
- Refusing an ontology or mapping change that breaks a stored concept query (DEV-2491, comment added there).
- Recursive derivations, OWL/RDF tooling, materialised populations.
- Upstream proposals and the Layer 4 compliance suite (DEV-2600).
- Any Layer 4 compliance claim.

## Decisions

Each entry: the decision, the options weighed, the one taken and why, and who took it.

1. **No upstream gate.** Options: ship now, refusing what is ambiguous / wait for an upstream reply. Ship now: the grammar is executable upstream code, and the Working Group said language agreement is no prerequisite for implementations. **(user)**
2. **The entry point is an ordinary query with an `ontology` field.** Options: that / a query written in the formula language. The first reuses every query feature and makes no claim about how Ossie evaluates a query, which Ossie does not define. Concept names as plain aliases were ruled out: Ossie compares names without case, so `Flight` and `FLIGHT` are one name. A formula-language mode may be added later. **(user)**
3. **Documents always save; each rule gets a typed reading; a query reading an unevaluated rule is refused.** Options: that / refuse the ontology save / refuse only what the formula language forbids. Refusing would make `ontology.md`'s own `ancestor_of` unstorable and contradict ontology §3.3. **(user)**
4. **Several rules compile to a `union`**, not a `CASE`. The union is #361's semantics exactly and is expressible since set queries landed; `CASE` drops links when two rules fire. **(default)**
5. **`requires` checks are unchanged here**; DEV-2594 extends them. **(user)**
6. **Public wording** (user, approved wording), `docs/interfaces/ossie-compliance.md`, new section "Layer 4":
   > SLayer supports Ossie Layer 4 ontologies and mappings: it imports, checks, stores and exports them, shows their concepts to agents, checks the semantic model and its data against them, and answers queries written in their concepts and relationships. Ossie defines no Layer 4 compliance suite, so SLayer claims no Layer 4 compliance. `requires` and `derived_by` rules are read in the Ontology Working Group's formula language, which is not yet part of the Ossie specification; SLayer evaluates a stated subset and reports every rule it does not evaluate, with the reason.

   `README.md`, one line in the Ossie paragraph: "Supports Ossie Layer 4 ontologies and mappings, including queries by concept." `docs/concepts/ontologies.md`: the last line becomes a pointer to that section, and "Queries do not read them" is replaced by the concept-query section.
7. **Upstream work is its own issue**, DEV-2600. **(user)**
8. **arc42 `architecture/python.ontology.arc42.md`** (user, approved wording). §1 gains, after its last sentence:
   > The engine calls it to rewrite a query written in an ontology's concepts into a query over the mapped datasets.

   §3 gains:
   ```markdown
   5. **Concept queries are ordinary queries**: a query over an ontology is
      rewritten into a query over the mapped datasets before it is planned;
      nothing downstream of the rewrite reads a concept.
      [enforced: test:tests/test_law_concept_queries_are_ordinary.py]
   6. **Exact or refused**: a rule SLayer does not evaluate exactly as Ossie
      reads it is reported with its reason, and refuses every query that
      reads it; none is approximated.
      [enforced: test:tests/test_law_rules_exact_or_refused.py]
   ```
   §4 gains:
   > Queries by concept reuse the engine's guarantees because they become ordinary queries; a rule evaluated approximately would give answers no other Ossie tool agrees with (OpenSpec change `dev-2476-ossie-layer-4-concept-queries-propose-the`).
9. **The grammar lives in `core/syntax.py`** as a pure-syntax entry point returning a formula tree; the ontology node resolves names, types variables and classifies. The enforced one-grammar test leaves no other place. **(default)**
10. **The grammar is upstream's parser plus the forms upstream's own files use** (`<>`, `=`, parenthesised formulas, one-clause aggregates, Layer 1 function calls). Nothing refuses a save, so a wider reader only reads more. `=` and `<>` keep today's `requires` classification, which the Mode B parser normalised. **(default, following Ossie)**
11. **Only `object_mappings` populate a concept, and a hop lands on the population.** `ontology.md` says so; upstream's converter agrees. DEV-2475's required-link check keeps its wider reading (it reports referenced identifiers) as a data-quality finding. **(default, following Ossie)**
12. **Set semantics:** objects and links are distinct tuples without NULLs; rows are read directly only under a proving key. `ontology.md`: "Relationships have set (as opposed to bag) semantics, and links do not contain nulls." **(default, following Ossie)**
13. **Rules need functional hops.** A rule whose path crosses a hop not declared `ManyToOne` / `OneToOne` needs bag-of-bindings evaluation, which the engine's per-home aggregation does not give; it is `not_functional`. Exactness is claimed on data satisfying the declared multiplicities. **(default, from ontology §3.6)**
14. **Multiplicity is the declared cardinality, never trusted** (DEV-2474). A value read through a functional relationship follows the engine's existing rule for a declared, untrusted to-one hop; a relationship without a multiplicity reads as to-many under `to_many_handling`. **(default; codex)**
15. **Every resolving mapping of the datasource that targets the ontology is used together**; their sources union. **(default)**
16. **`several_datasets` applies at every arity**, not only three or more: no row relates positions read from different datasets. **(default)**
17. **Row rules include arithmetic and local variables** (`annual_income == monthly * 12`): the same mechanism as `taxed_at`, and upstream's fixtures use them. Widens the issue's list. **(default, user approved)**
18. **Stored concept queries are accepted and stored as written** (engine §8), validated at save like any stored query; break-on-change follows today's stored-query behaviour. **(default)**
19. **`ontology` under `ossie-l3` is `E_INVALID_QUERY`**: the existing rule for every key outside Ossie's query shape. **(codex)**
20. **A union is wrapped in an ordinary stage** that reads the set query as its population; query-local relationships attach to that stage, as source or target. A set query takes no extensions. **(codex)**
21. **The rewrite runs first**, on the list as submitted, before stage ordering, population inference and binding; earlier-entry names stay for the engine to resolve. **(codex)**
22. **A refinement cannot set `ontology`**; its clauses are read under the saved final stage's ontology, the rewrite running after the merge. **(codex)**
23. **Unary relationships read from a stage of distinct subjects**; links hold no NULL, so NULL through a relationship always means "no link". **(codex)**
24. **Result keys:** an item is named from its text as written, as an entry holding variables already is (`queries/variables` › Result names come from the template). The rewrite respells each item's text and sets no alias. On each item it records, unserialised, the text as written with its routes spelled canonically, and the stage's written spellings: the concept each generated stage stands for, the relationship each generated hop stands for and the member each generated column stands for. The engine names an unaliased item with its own naming, run on the written text and on the item's bound key respelled through those spellings; an aliased item keeps its alias, its spellings giving only the population as written; a stage's columns drop the population as written. Result naming reads spellings only, never a concept. **(user, approved wording)**
25. **A `requires` compatibility matrix is a required test**: every form classifies as before, with identical domains and not-checked lists. **(codex)**
26. **The rewrite reads only the caller's `StoredUse`** (`storage.ontology_use`), never the backing store or a full mapping text. **(codex)**
27. **Acceptance covers refinement, root-less queries, stage inheritance, Layer 3 refusal and stored stages**, each against its hand-written query. **(codex)**
28. **SLayer SQL carries the field as the trailing setting `ontology`**, valid only with `native_names = TRUE`; `ossie-l2` already refuses every trailing setting. Forced by `lang/printer` › Every native query prints as one statement. **(default)**
29. **Spec attachment:** `ontologies/concept-queries` joins the existing cross-cutting `ontologies` group; `architecture/index.yaml` and `architecture/model.c4` do not change. If measured import edges differ from the model, stop and ask before editing it. **(default)**
30. **Corpus:** the managed corpus (`tests/fixtures/ossie_corpus/`) is not re-vendored here: upstream head carries breaking spec changes whose catch-up is DEV-2547, on the DEV-2463 stack. Vendor into `tests/fixtures/ossie_formula/`, with a provenance file naming each source commit and blob: `examples/people.*` from apache/ossie at `10eaa49e`, and upstream's formula-parser fixtures (`ontology/tests/fixtures/validation/*.yaml`, `ontology/tests/expr/`) from apache/ossie-converters at the commit above, as the grammar's floor. The floor is a list of formulas with upstream's verdict, recorded at vendoring time; the test suite does not install upstream's parser. **(default)**
31. **Root-less inference reads sibling stages.** A root-less concept query becomes a root-less query over stages, which the engine refused (`queries/population` › Inference fails closed). Naming a population in the rewrite is not exact: a root-less query's rows are its row supply. Inference now reads a sibling stage an item anchors at as a dataset; a stage no item anchors at is still never a candidate, so no working query changes. **(user)**

## How the rewrite is shaped

Guidance for implementation; the spec's scenarios are the contract.

- **Stages.** One stage per concept read (dimensions: the identifier leaves; filter: each leaf `IS NOT NULL` and its predicate), one per link source, a `union` plus a wrapping stage where a member has several sources. With a proving key the concept stage is the dataset itself. Stage names are generated, query-local, and cannot collide with a dataset, a concept or a user stage.
- **Relationships.** Each hop is a query-local relationship in `extensions`, joining identifier columns in `identify_by` order, with `cardinality` from the multiplicity and never `trusted`.
- **Rules.** A row rule is a stage over its first role's concept stage with the condition as `filter` and the bound roles as dimensions. An aggregate rule is a stage over the anchor's concept stage with the grouped identifiers as dimensions and the aggregate as its metric. A derived concept is its supertype's stage under the condition.
- **Text.** Mode B text in the emitted dicts is written by `core.syntax`'s canonical writer from trees; no module concatenates expression text.
- **Reuse.** The mapping walk of `use.py` (`ObjectMap`, `Link`, `Edge`, `mapped_value`) is the source of positions; the rewrite does not walk mapping documents a second way.

## Risks / Trade-offs

- [The engine cannot negate an existence test across a to-many hop] → Feasibility tests land first in pr-tests; a failure comes back as a plan question, never a silent narrowing.
- [The Working Group's `derived_by` semantics later differ from the evaluated forms] → Only the evaluated subset is exposed, each form follows `ontology.md` and #361, and the compliance page says the language is not yet in the specification.
- [Without declared keys every concept is a `DISTINCT` stage and queries are slow] → Direct row reads under a proving key; the identifier finding of `validate_datasets` already tells users which key to declare.
- [A declared multiplicity the data violates gives values that differ from Ossie's reading] → Exactness is stated on data satisfying the declared multiplicities; the engine's untrusted-cardinality handling still prevents double counting.
- [Result-key computation drifts from the engine's naming] → The engine names the item from its text as written and its respelled key; a test compares keys with a real query over datasets named like the concepts.
- [Moving `requires` to the new reader changes a classification] → The compatibility matrix and the unchanged flights and SAP findings are required tests.
