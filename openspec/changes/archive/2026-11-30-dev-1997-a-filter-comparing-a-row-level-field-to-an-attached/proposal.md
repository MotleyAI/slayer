## Why

A filter comparing a row-level field with an attached aggregate (`amount > avg(amount, partition_by=region)`) is refused as "valid as neither a field nor a measure", although Axiom 2.3 makes it a well-typed field and the same expression already works as a computed dimension (DEV-1997). Two structural causes: filter typing borrows row attachment from sibling computed dimensions instead of reading it from the term, and which rows an aggregation reads depends on how it compiles — the host GROUP BY sees every field mask, synthesized producers only aggregate-free ones — so a grand total beside a filtered computed dimension ignores the filter.

## What Changes

- A filter conjunct types, from the term itself: aggregate-free (a dimension's value counting as such) → field; else valid as a measure (partition-key legality included) → measure; else a field over its attached constituents (Axiom 2.3) → field; else a typed error naming why each typing failed.
- Field filters over attached constituents become legal: a row-level field compared with a grained or ungrained aggregate or a transform, a finer-grained aggregate alone (`sum(amount, partition_by=city) > 35` under dimensions `[region]`), a cross-model row operand, and mixed `OR`/`NOT` predicates. An ungrained constituent is grained by the query's dimensions.
- Evaluation is stratified by position: an aggregate inside a dimension or a field filter reads the rows kept by the field filters reading no aggregate; every aggregation in measure position — host, grained, grand total, windowed, cross-model, re-aggregation, time-shifted — reads the rows all field filters keep. **BREAKING** (values): a grand total or partitioned measure beside a field filter that reads an aggregate (e.g. a computed dimension filtered by `band == 1`) now reads the filtered rows; before, only the host aggregates did.
- Raw-row queries and order targets keep today's typing and refusals.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/positions`: filter typing order and term-derived attachment; typing-failure reporting; stratification by position; filters over attached constituents equal the computed-dimension route.
- `queries/semantics`: a field filter restricts every measure-position aggregation's home of an inferred query.

## Impact

- `slayer/engine/elaborate_env.py` (position typing verdicts, partition-key legality as one non-raising predicate), `slayer/ir/elaborated.py` (`ConjunctTyping` carries constituents), `slayer/engine/compile/discovery.py` (field-filter constituents routed at row phase), `slayer/engine/compile/stages.py` (producer mask inheritance by position, mint-then-substitute, dependency ordering, association disposition, shifted frames, spine units), possibly `slayer/sql/generator.py` (attached values inside semi-joins).
- arc42: semantics Axiom 14 and engine Principle 4 amended (approved).
- Docs: `docs/concepts/filters.md`.
- Overlaps DEV-2426 (partition-key legality by determination) in `type_position_conjunct`.
