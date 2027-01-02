# Query semantics — the algebra

## 1. Purpose & context

The complete end-target algebra for SLayer queries — every axiom and every law,
each clause tagged with its status (see the tag vocabulary in
`system.arc42.md` §4). Currently-true behaviour is specified with executable
scenarios in `openspec/specs/queries/semantics` and
`openspec/specs/models/join-cardinality`; clauses not yet true carry a
`target:` tag naming the issue that flips them in its own PR. The carrier: an
aggregate is a partial function from its grain's coordinate space to scalars,
typed by that grain; grains are ordered by determination (Axiom 5), and broadcast
is the coercion from coarser to finer. §4 holds the reference and expression
principles every layer obeys.

## 2. Axioms

1. **Determination**: a dataset determines what a chain of provably to-one join
   hops reaches; determined fields have one value per row and behave as its own
   fields, and a reference never leaves its join path ambiguous (spec:
   `models/join-cardinality` › Determination through to-one chains). A derived
   column, being a function of its declaring dataset's row, is well-formed only
   when its definition crosses provably to-one hops and never revisits a dataset
   already on its path (the declaring dataset included): a definition that provably
   crosses a fanning hop is rejected at save time, a revisiting (circular) path is
   rejected at save time as a circular definition, and an unproven hop is accepted
   with a warning and the query-time backstop (spec: `models/column-definitions`).
   Revisits are **frame-local**: each definition (column, filter or saved measure) is judged alone, from its
   declaring dataset; composing a definition onto a path is never a revisit (from root `a`, `b.d` with `d ≔ a.x`
   reads a second `a`). A query path is never judged: it is taken as written (Principle 1).
   A **windowed column** — one whose definition is a window function — is a function of its declaring dataset's rows (Axiom 3.3), evaluated over them before any join, query filter or aggregation reads it, and is then read as a column in every position; a dataset filter reading one reads that dataset (3.3).
   A window with no aggregate-valued argument or key written anywhere else is homed on one dataset: in a definition its declaring dataset, whose windowed column it is; in a query — a **query window** — the one its references are anchored at (Principle 1; anchors apart meet as in 2.6), over its rows the query's field filters keep (Axiom 14). It is illegal with none.
   [enforced: test:tests/test_dev1836_producer_execution.py]
   [enforced: test:tests/test_dev1930_save_time_arity.py]
   [enforced: test:tests/test_dev1952_derived_revisit.py]
   [enforced: test:tests/test_dev2074_frame_local_revisit.py]
   [enforced: test:tests/test_dev2457_window_functions.py]
   [enforced: test:tests/test_dev2432_windowed_columns.py]
   [enforced: test:tests/test_dev2579_query_windows.py]
2. **Home dataset**: every row-level expression, and every aggregation, has at most
   one home dataset — the dataset over whose rows it is evaluated with exactly one
   value per row (an aggregation is counted over it, Axiom 4). Datasets are the
   model's datasets and the join paths between them, a reference naming one by its
   anchor (Principle 1); "D determines X" is Axiom 1,
   judged through dependency closures (engine P10). The home is resolved by:
   - **2.1 Leaf.** A column or star reference is homed on the dataset it lives on —
     the terminal of its join path. A derived column is homed there provided that
     dataset determines every column its definition reads; a dependency reached across a
     fanning hop makes it an operand at each dataset its definition reads a column on (Axiom 2.2),
     and one reached only across an unproven hop, or a definition that cannot be analysed,
     leaves it without a home. A literal is determined by every dataset and constrains nothing.
   - **2.2 Combination.** A combination of row-level expressions — arithmetic,
     comparison, scalar function, conditional — is homed on the deepest dataset that
     determines every operand's home over provably to-one hops. When no dataset
     determines them all, the expression is illegal, except as a field filter, which restricts by association (Axiom 14).
   - **2.3 Attached constituent.** An aggregate or transform appearing as an operand
     is a typed dataset (Axiom 6) and is opaque: only its type is consulted (Axiom 9)
     — its grain (Axiom 5; for a transform, its result grain, Axiom 11), where a windowed inner's
     grain always includes the query's time bucket whether or not its `partition_by=`
     names it. Its value is broadcast onto the home's rows (Axiom 10; the
     virtual-model join of Axiom 6), which is
     well-defined only when the home determines every grain member; so in 2.2 the
     constituent stands for its grain members. It contributes no leaf, and its
     interior is never inspected.
   - **2.4 Aggregation.** An aggregation over a row-level source is homed on its
     source anchor (2.6) when the anchor determines the source's home (2.2) and every
     column-valued parameter and non-overridden definition default, else on the deepest
     dataset that determines them all — each a row-level expression
     under 2.1, defaults resolved as references from the owning model with
     **cancellation**: a qualifier naming a dataset already on its path reads that
     row (`a.b.a ≡ a`) rather than re-joining, any other unreachable qualifier
     read as a query reference (Principle 1). Only definition defaults cancel — a revisiting
     query path is taken as written (Principle 1), a revisiting `DatasetField.sql` refused (Axiom 1).
     It is counted over that
     dataset's rows. A **ranked** aggregation (`first`, `last`) picks the value of the home row with the least or greatest **ranking key**, which must be determined by the home and never widens it; the aggregation's own `partition_by=` is not an input.
     A source with no row-level leaf is a second-order aggregation: its home is the
     operand dataset — the row supply (12.3–12.4) of its constituents at their union
     grain, a **filled** member's fill set crossed with the other members' tuples (Axiom 15) — not a model. A **degenerate** one — unwindowed, its grain its operand's — is homed on the cell itself: its one row is the operand's value there (Axiom 10).
   - **2.5 Recursion.** Nesting resolves bottom-up: each aggregation resolves its home
     from its own source, parameters and constituent types; whatever encloses it sees
     only a typed dataset (2.3). No sibling term and no spelling of the enclosing query
     affects a node's home; the query's dimensions enter only as the type of an
     ungrained constituent, and the context grain only as that of a relative one (Axiom 5).
   - **2.6 Anchor and candidates.** The source anchor is where the source lives — the
     longest common prefix of its leaves' paths from their shared anchor (Principle 1);
     leaves anchored apart meet at the smallest dataset determining each leaf's anchor
     over provably to-one hops (2.2), tied candidates refused as ambiguous: the aggregation's definition
     (a custom aggregation and its parameter defaults) is resolved there, a qualifier
     naming a dataset on the anchor's path cancelling back to it, any other qualifier
     the anchor cannot reach forward read as a query reference (Principle 1) instead. The home,
     when it exists, is among the inputs' paths and their longest common prefix;
     the anchor is tried first, then the other candidates deepest-first.
   - **2.7 Spelling-invariance.** The home depends only on the inputs' paths and
     types: `sum(customers.spend)` and `sum(customers.spend + 0)` share one home.
     A single-column source is the one-leaf case of 2.2 — the model
     its source names.
   - **2.8 Fail closed.** When an input has no home, or no dataset determines every
     input, the aggregation is illegal and the query fails with the input-safety error
     naming the leaf and the hop — never a multiplied or silently re-rooted value.
   - **2.9 Home is not population.** The home is per aggregation node (where it is
     counted); the population (Axiom 12) is per query (which cells exist), never
     moves a home nor routes to one, and meets it only on grain values (Axiom 6). A query dimension the home does not determine is broadcast,
     associated or refused (Axioms 7–8).
   [enforced: test:tests/test_dev1892_parameter_typing.py]
   [enforced: test:tests/test_dev1832_home.py]
   [enforced: test:tests/test_dev1945_ranking_key_safety.py]
   [enforced: test:tests/test_dev1931_default_home.py]
   [enforced: test:tests/test_dev1908_default_cancellation.py]
   [enforced: test:tests/test_dev2013_expression_attribution.py]
   [enforced: test:tests/test_dev2367_list_elements_across_joins.py]
   [enforced: test:tests/test_dev2388_own_anchor.py]
   [enforced: test:tests/test_dev2430_row_expression_home.py]
   [enforced: test:tests/test_dev2436_ranked_aggregation.py]
   [enforced: test:tests/test_degenerate_reaggregation.py]
   [enforced: test:tests/test_reagg_combined_inputs.py]
   [enforced: test:tests/test_filled_inner_levels.py]
3. **Association**: any join path — to-one or not — defines which rows belong
   together; everything that crosses a non-determining path is defined in terms
   of it. [review] Association is derivable from forward join declarations
   alone (bidirectional traversal).
   - **3.1 Unrelated datasets.** A dataset no join path reaches from a query's
     population meets it as the product `P × D`, every row with every row,
     reached only by naming `D` as a reference's anchor (Principle 1), never by route
     search. Only aggregates, filters (Axiom 14), a dimension anchor over
     unconnected dimension groups (12.2) and a row-level read of a **singleton** — a
     dataset of at most one row by construction, read as NULL when it has none — read
     across `×`; any other row-level read is a type error, so `×` never multiplies a
     population.
     [enforced: test:tests/test_unrelated_datasets.py]
     [enforced: test:tests/test_unrelated_singletons.py]
   - **3.2 List children.** A list column `L` of dataset `D` is a keyless
     one-to-many child `D.L`: one row per non-NULL element, its value
     `D.L.value`, each row determining its `D` row. The list itself is its
     **element set**, its distinct non-NULL elements (`[b, a, b, NULL] ≡ [a, b]`):
     equality, grouping, distinct counting and `length` read that set; `D.L`
     keeps repeats.
     [enforced: test:tests/test_dev2137_list_children.py]
     [enforced: test:tests/test_list_set_equality.py]
   - **3.3 Filtered datasets.** A model's dataset is its rows passing its `filters` (`M ≡ σ_filters(M)`): every read of `M` — root, join hop, semi-join, producer, another model's filter — sees only those rows, filtered before any join, so a null-extended row means no passing row. Filters that reach their own dataset are circular and refused. [enforced: test:tests/test_dev2210_join_target_model_filters.py]
   - **3.4 Path identity.** Join paths between the same two datasets whose key equalities, substituted hop by hop, select the same rows are one path (`a.c ≡ a.b.c` when `b → c` joins on a column that `a → b` equates with `a`'s). [enforced: test:tests/test_dev2618_path_identity.py]
   - **3.5 Conditioned relationships.** A relationship may carry a **condition**, a boolean row-level expression over its two datasets' rows: the rows it relates are those satisfying its key equalities and its condition, and a conditioned hop belongs to no path identity (3.4).
     - **3.5.1 Points.** A **point** is an ordered list of values, compared lexicographically. [enforced: test:tests/test_conditioned_relationships.py]
     - **3.5.2 Range keys.** A dataset's **range key** — key fields, a start and an end point, a NULL end reading as the greatest point — states that rows agreeing on the key fields have disjoint ranges. [enforced: test:tests/test_conditioned_relationships.py]
     - **3.5.3 Interval hops.** A hop whose key equalities cover a range key's fields and whose condition tests one point of the source row, its **instant**, against the range's bounds or their prefixes is to-one (Axiom 1), and trusted (Axiom 4) when the end is by definition the next start of the same key. [enforced: test:tests/test_conditioned_relationships.py]
     - **3.5.4 Carried instants.** In a condition, `as_of(n)` is the n-th value of the nearest earlier interval hop's instant (`as_of()` ≡ `as_of(1)`); a path with none is refused. [enforced: test:tests/test_conditioned_relationships.py]
   [enforced: test:tests/test_dev1853_mirror_parity.py]
   [enforced: test:tests/test_dev1935_boolean_lowering.py]
4. **The home-dataset axiom**: an aggregation runs over the rows of its home
   dataset, each counted exactly once — never over the row product of a join,
   so no fan-out can multiply its inputs (spec: `queries/semantics` › No double
   counting). A cell with no home rows takes the aggregation's **empty value**:
   0 for the count family, the empty list for `collect`, NULL otherwise. A built-in aggregation skips NULL inputs (a ranked one, NULL ranking keys, returning the picked value as is), so a cell whose inputs are all NULL takes the same empty value —
   wherever the aggregation is evaluated (locally, across a join, in a stage,
   window, partition or association) and whatever its input type.
   This holds even on data violating declared cardinality (Ossie L3 §4); only a **trusted** hop — its relationship marked trusted, or its target key unique by construction or enforced by the database — may be lowered assuming it, and on data violating a trusted relationship the result is undefined.
   [enforced: test:tests/test_dev2437_trusted_cardinality.py]
   [enforced: test:tests/test_dev1836_producer_execution.py]
   [enforced: test:tests/test_dev1994_empty_value.py]
   [enforced: test:tests/test_dev2046_all_null_inputs.py]
5. **Grain and cells**: an aggregate is typed by its grain — its partition_by dimension set, defaulting to the query's dimensions, or for a ranked aggregation over an aggregate to that operand's grain; a **relative** set `plus(K)` / `except(K)` is its **context grain** — the nearest enclosing aggregation's grain, skipping a `first` / `last` whose grain is its operand's, else the query's dimensions — with `K` added or removed, a time field standing for each of its buckets; an unwindowed ranked aggregation's grain drops its ranking key. One combination of grain values is a cell. A grain **determines** a key with one value per cell: a member, a literal, a singleton's column (3.1), a coarser calendar bucket of a member bucket, a field its members pin over provably to-one hops (Axiom 1) — members pin a dataset by covering one of its **cell keys**, keys no cell holds two rows of: its primary key, a key unique by construction, or a unique key whose members are all known non-null (a NULL member's cell can hold several rows), an aggregate or transform whose grain it determines (2.3), or a row-level combination of these (2.2). A dataset written as a member (`D.*`) is its **row identity**: its primary key, else a key unique by construction, a dataset with neither refused. A grain is coarser than any grain determining each of its members; adding a key it determines changes none of its cells. [enforced: test:tests/test_dev1871_grain_retype.py] [enforced: test:tests/test_dev2436_ranked_aggregation.py] [enforced: test:tests/test_dev2426_determined_partition_keys.py] [enforced: test:tests/test_relative_partitions.py] [enforced: test:tests/test_nullable_unique_key_determination.py] [enforced: test:tests/test_dataset_grain_dimensions.py] [enforced: test:tests/test_unrelated_singletons.py] [enforced: test:tests/test_grain_determined_reads.py]
6. **An aggregate is a dataset**
   [enforced: test:tests/test_dev1871_terms.py]: it can be filtered, queried,
   and aggregated again; a strictly coarser grain is reached only through an
   explicit second-order aggregation — the implicit collapse is a typed
   error
   [enforced: test:tests/test_dev1824_partitioned_execution.py]; second-order
   aggregation over attached values
   [enforced: test:tests/test_dev1847_reaggregation_exec.py]; aggregation sources
   mixing row-level columns with attached values
   [enforced: test:tests/test_dev1859_row_mixed_exec.py]; a transform is itself
   such an attached value, its cells aggregated at its result grain (Axiom 11)
   [enforced: test:tests/test_dev1832_transform_source.py]. It is a virtual model
   keyed by its grain: its rows come from its source by the same null-extending
   joins and row filters as any query, whatever consumes it, and it is read as a
   field of that model joined one-to-one on the grain, NULL being a grain value
   like any other — so its value never depends on which dataset roots the query
   [enforced: test:tests/test_dev1995_virtual_model.py].
7. **Attributability**: a dimension is attributable to an aggregation iff the
   home dataset determines it — the cells then partition the home rows and sum
   to the total (spec: `queries/semantics` › Attribution by determination).
   [enforced: test:tests/test_dev1836_producer_execution.py]
   [enforced: test:tests/test_reagg_outer_grain_attribution.py]
   [enforced: test:tests/test_dev2013_expression_attribution.py]
   [enforced: test:tests/test_aggregate_bucket_attribution.py]
8. **Mode axis**: an unattributable dimension resolves per the query-level
   `to_many_handling` mode — associate (the default: per-cell aggregation over
   the distinct associated home rows, told apart by the home's row identity (Axiom 5),
   a keyless home's by a per-query row number)
   [enforced: test:tests/test_dev1841_association_exec.py]
   [enforced: test:tests/test_association_row_identity.py]
   [enforced: test:tests/test_dev1910_home_rooted_association.py]
   [enforced: test:tests/test_dev2216_keyless_association.py] [enforced: test:tests/test_dev2367_list_elements_across_joins.py]; and error (refuse)
   [enforced: test:tests/test_dev1841_error_mode.py]. A value repeated across a dimension's cells is a coarser grain
   asked for by `partition_by=` (Axiom 10), never a mode: the deprecated broadcast mode (the same value, warned) is
   refused from 3.0 [enforced: test:tests/test_law_removal_tripwire.py]. Every aggregation associates — a windowed one per bucket, over the home rows with an associated row in the bucket's frame [enforced: test:tests/test_dev1914_ranked_windowed_association.py]; an explicit partition_by
   key unattributable from the home is a dimension like any other (2.4: not an input) — a requested grain, so it
   associates without warning and is an error outside associate mode
   [enforced: test:tests/test_dev1841_association_errors.py] [enforced: test:tests/test_dev2393_partition_key_mode_gate.py]
9. **Closure**: every operator consumes and produces aggregates and may
   inspect only its operands' types (grain, home dataset), never how they were
   constructed — any "not supported inside" refusal of a well-typed term is a
   closure violation. [enforced: test:tests/test_law_guard_ratchet.py] [enforced: test:tests/test_dev1919_home_rooted_attached_inputs.py] [enforced: test:tests/test_dev2420_metric_name_parity.py] [enforced: test:tests/test_filter_on_measures.py] Typed
   residue, by design and NOT a closure violation: an aggregate in dimension
   position must declare its grain explicitly, unless Axiom 5 types it by an aggregate operand — the ungrained default (the
   query's dimensions) would include the dimension being defined, a
   self-referential grain, so the explicit `partition_by=` requirement is a
   type rule [enforced: test:tests/test_dev1824_computed_dim_execution.py];
   a transform, or such a ranked aggregation, in dimension position must likewise wrap aggregates, each
   declaring `partition_by=` — two distinct typed errors for the same
   self-referential-grain reason.
   [enforced: test:tests/test_dev1868_residue_split.py]
10. **Grain-union broadcast**: combining aggregates unions their grains, each
    operand broadcast from its own grain to the union — coarser to finer only;
    the population supplies the row set — inside a second-order source, its operand dataset (2.4) —, a cell an operand lacks contributes
    its empty value (Axiom 4; NULL for a transform), and combining never removes rows (spec: `queries/semantics` ›
    Grain-union broadcasting). [enforced: test:tests/test_dev1739_execution.py]
11. **Transforms are typed**: a transform consumes an aggregate-valued dataset and produces one at its operand's grain, consulting only its operand's type (Axiom 9). That grain is resolved by:
    - **11.1 Operand grain.** The union of the inner aggregates' grains (Axiom 10):
      each explicit `partition_by=`, else the query grain; a windowed inner always
      includes the query's time bucket. An operand naming no explicit aggregation
      (`rank(region)`) is the degenerate query-grain identity — grain = the query
      dimensions, warned like `sum(sum(x))`.
    - **11.2 Timeless.** The rank family's own `partition_by=` partitions the operand's cells and each key must be determined by the operand grain (Axiom 5).
    - **11.3 Time-ordered** (`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct`, `consecutive_periods`). The axis is the finest bucket of the active time column — the query's active time dimension's, else the operand grain's only time column — that the operand grain adds to its context grain (Axiom 5), else the query's active time bucket; it must be in the operand grain, otherwise the transform fails with the `partition_by=` remedy.
      Steps along the axis are calendar steps: a bucket absent from the series is a gap,
      never a neighbour; `lag` / `lead` alone step over the domain's cells (11.6).
      A frame bound selects which buckets are shown; `time_shift(E, k)` reads `E` evaluated with the frame moved by `k`, an axis-free constituent keeping its in-frame value. [enforced: test:tests/test_dev2429_moved_frame_shift.py]
    - **11.4 Position.** As a measure, filter or order key the result is broadcast onto
      the query grain (Axiom 10; a finer result is Axiom 6's implicit collapse); as an
      aggregation-source constituent or aggregation parameter it is an opaque dataset at its result grain (2.3);
      in dimension position every inner must be explicitly grained (Axiom 9 residue).
    - **11.5 Recursion.** A nested transform is an inner of the enclosing one; its
      result grain joins the enclosing operand's union like any grained inner.
    - **11.6 Domain.** A transform evaluates over its operand's **domain**: its inner aggregates' cells at the operand grain (Axiom 6), `A`'s cells when it has none, never the query's rows; over the spine, the domain's non-time tuples × every in-frame bucket; with filled dimensions, the domain's fill (12.6). A cell outside the domain takes NULL (Axiom 10).
    - **11.7 Windows.** A window function with an aggregate-valued argument or key is a preserving transform that means what SQL means over the cells of its domain (11.6): each key is aggregate-valued or determined by the operand grain (Axiom 5), its `PARTITION BY` may be relative to its context grain (Axiom 5) — a row-level window's never — and a step is a cell, never a calendar step (11.3).
    [enforced: test:tests/test_dev1871_terms.py]
    [enforced: test:tests/test_dev1832_transform_source.py]
    [enforced: test:tests/test_dev1946_transform_parameter.py]
    [enforced: test:tests/test_dev1953_partition_membership.py]
    [enforced: test:tests/test_consecutive_periods_calendar.py]
    [enforced: test:tests/test_dev2218_transform_domain.py]
    [enforced: test:tests/test_dev2457_measure_windows.py]
    [enforced: test:tests/test_transform_operand_grain.py]
    [enforced: test:tests/test_transform_domain_in_aggregation.py]
    [enforced: test:tests/test_dev2426_determined_partition_keys.py]
    [enforced: test:tests/test_inner_time_axis.py]
    [enforced: test:tests/test_relative_partitions.py]
12. **Population**: the population is the query's quantifier — exactly one
    result row per combination of dimension values among its row-filtered rows
    (raw rows are 12.5; spec: `queries/semantics` › Grain guarantee)
    [enforced: test:tests/test_distinct_dimension_values.py]
    [enforced: test:tests/test_dev2063_grain_guarantee.py]; it is reported back
    and resolved by:
    - **12.1 Anchored.** A named population may be any dataset; measures never
      change its rows (Law 7).
      [enforced: test:tests/test_law_population_invariance.py]
    - **12.2 Dimension anchor.** `A` is the anchor Ossie qualifies uniquely
      (Ossie precedence, Principle 4), else the smallest dataset determining every
      dimension, read from dimensions only, an unproven hop counting by
      association (Axiom 8); a connected group no dataset determines is its
      **linkage**, the combinations of its members' values that rows along the
      join path between them link (`a ⋈ b`, an inner join); dimension groups no
      join path connects take the product of their anchors (Axiom 3.1); with no
      dimensions `A` is the **unit**, one row. Tied minimal candidates, or members
      linked by more than one join path, leave `A` undefined.
      [enforced: test:tests/test_linked_dimension_anchor.py]
    - **12.3 Supply.** An aggregate typed by the query's dimensions whose home
      determines or associates each (Axioms 7–8) is **full-grain**: its cells
      (Axiom 6) are query cells. Any other aggregate's cells lie on a coarser
      grain and extend to the cells of `A` agreeing with them there. A measure
      supplies the union of its full-grain operands' cells, through combinations
      and transforms; with none, the union of its operands' extended cells.
    - **12.4 Inferred.** An omitted population is the **row supply**: the union
      of the query's metrics' supplies — `A`'s cells with no metrics, the unit
      with no dimensions; an aggregate in a filter, order key or computed
      dimension reads those cells and supplies none. Field filters restrict each
      supply before it is taken (Axiom 14) and never choose one; a query needing
      an undefined `A` fails closed.
      [enforced: test:tests/test_dev2212_row_supply.py]
    - **12.5 Raw rows.** Raw-row mode lists one row per row of the population,
      else of `A` (never 12.4); every dimension must be provably determined — no
      association, no product.
      [enforced: test:tests/test_dev2212_raw_rows.py]
    - **12.6 Filled.** A dimension written `fill(k, V)` (Axiom 15) is **filled**. The **fill** of a cell set `R` is `R ∪ F₁ × … × Fₙ × π(R)`: `Fᵢ` the fill sets, `π(R)` `R`'s tuples of the other dimensions, the unit when there are none. A query with filled dimensions has the fill of the rows it has with each `fill(k, V)` read as `k`.
      [enforced: test:tests/test_filled_dimensions.py]
13. **Positions**: every query expression is a field or a measure; dimensions
    and measures return the value, filters mask on it, order sorts by it; a
    dataset as a dimension (`D.*`) is a member of the query's grain (Axiom 5)
    and returns nothing — the
    expression evaluates identically in every position, compiled by
    construction as a hidden field/measure where not projected. A column
    reference is the one-leaf row-level expression: every position that takes
    a column takes any row-level expression of its type, homed by Axiom 2.2.
    [enforced: test:tests/test_dev1865_value_parity.py]
    [enforced: test:tests/test_dev1865_stratification.py]
    [enforced: test:tests/test_dev1865_order.py]
    [enforced: test:tests/test_dev1976_dimension_values.py]
    [enforced: test:tests/test_dev2119_expression_time_dimensions.py]
    [enforced: test:tests/test_dev2119_partition_keys.py]
    [enforced: test:tests/test_dev2119_ranked_expressions.py]
    [enforced: test:tests/test_dev2423_aggregate_time_buckets.py]
    [enforced: test:tests/test_dev2426_determined_partition_keys.py]
    [enforced: test:tests/test_dataset_grain_dimensions.py]
14. **Filters**: a field-typed filter masks the rows of the population and of
    every home before every aggregation in measure position, and never chooses a
    population (12.4); a measure-typed filter masks result cells after all values
    are computed, never changing a surviving cell's values. A conjunct types as a
    field when aggregate-free, a dimension's value counting as such; else as a
    measure when valid as one; else as a field over its attached constituents
    (2.3); else it is a type error [enforced: test:tests/test_dev1997_filter_typing.py]. Evaluation is stratified by
    position: a query window (Axiom 1), and an aggregate inside a dimension or a
    field filter, read the rows kept by the field filters reading neither, even
    through a dimension [enforced: test:tests/test_dev1997_filter_over_attached.py]
    [enforced: test:tests/test_dev2579_query_windows.py]; every aggregation in measure position reads the rows all
    field filters keep [enforced: test:tests/test_dev1839_measure_execution.py]
    [enforced: test:tests/test_dev1997_producers.py]; a filter
    reaching a home dataset across a non-determining path restricts by
    association or is loudly excluded — a stated restriction is never silently
    ignored (spec: `queries/semantics` › Filters restrict by association or
    fail loudly). [enforced: test:tests/test_dev1840_execution.py]
    [enforced: test:tests/test_dev1909_population_pushdown.py]
    [enforced: test:tests/test_dev1935_boolean_lowering.py]
    A query-declared INNER join `J` is the field filter `matched(r.J)` — some row is reached along `r.J`, `r` the route from each dataset the filter restricts to `J`'s declaring dataset — and never changes how `J` is traversed. [enforced: test:tests/test_dev2102_query_inner_joins.py]
    A measure a stage carries from its population counts only the rows associated with the stage's rows, whatever restricts them (its filters, its row limit or offset, or a restricted population of its own). [enforced: test:tests/test_slayer_sql_measures.py]
15. **Time spine**: the spine is the dataset of all instants, keyed by its
    instant. A dataset's axis — the time column a composite dataset it is read through assigns it, else its declared default time column, else its sole one — joins it to-one; an expression is never an axis, so a spine dimension over one is a type error; a dataset reaches the spine by its nearest axis on a to-one chain, else by association (Axiom 8) across its nearest **fanning axis** (one reached across a fanning hop), equal distances failing loudly, and a path may begin or end at the spine but never cross it. The spine has no countable rows. A query with spine dimensions has population `spine × P`, P named, else inferred per Axiom 12 from its other dimensions; its spine bounds are field filters (Axiom 14), and it must bound the spine from below. A member of an operand grain finer than its consumer is **filled** when it is a spine bucket, its fill set the in-frame buckets, or is written `fill(k, V)` (`fill(k)` ≡ `fill(k, k)`), its fill set `V`'s distinct non-NULL values over the rows the field filters keep; a coarser bucket of its column is derived from it, never crossed, and an inner level's filled cells never add a query row (12.4); a filled dimension's do (12.6). A query with a filled spine member must bound the spine from below too.
    [enforced: test:tests/test_dev2015_time_spine.py]
    [enforced: test:tests/test_dev2119_time_spine.py]
    [enforced: test:tests/test_dev2218_spine_rows.py]
    [enforced: test:tests/test_dev2218_fanning_axis.py]
    [enforced: test:tests/test_filled_inner_levels.py]
    [enforced: test:tests/test_composite_time_axis.py]
16. **Joined relations**: a population may be a **joined relation** `J`: aliased datasets and stages under any SQL join and field predicate, its rows SQL's rows. `J` is a dataset with no fields of its own. Each alias `a` is a to-one hop `J.a` on its operand's row identity (Axiom 5, else a per-query row number), absent where `a` is null-padded, and `a.f` is `a`'s field read over it; `a`'s rows are those `J` reaches, and a dataset read through `a` holds the rows they reach, so an aggregation through `a` associates over `J`'s filtered rows (Axiom 8), reached back along its own path. Aliases **pin** an alias `b` of which `J` provably holds at most one row per combination of their rows — a key of `b` equated with their values, a singleton (3.1), a list child's parent (3.2) — and determine every alias they pin, transitively (Axiom 7). An aggregation reading several aliases is homed on their **joint rows**, the distinct combinations of their rows `J` reaches; one reading none, on `J`'s rows. [enforced: test:tests/test_dev2501_joined_relations.py] [enforced: test:tests/test_joined_relations_count_once.py] [enforced: test:tests/test_measures_past_an_alias.py] [enforced: test:tests/test_joined_relations_pinned_aliases.py]
17. **Composite datasets**: a composite dataset is a dataset defined over **member** datasets and read as the query over them it stands for, reaching only the members, fields, metrics and relationships it declares; a member read through it holds the rows its rows reach. Its rows are: by **key**, the distinct key tuples with no NULL part its members hold (those of a member declared **complete** alone), each member related on the key; by **shared relationships**, its members' rows stacked, a shared relationship — to a dataset, else to the distinct values its members bind — followed from each row through its own member; by **base**, its base member's rows, the other members reached over relationships it declares; else those of the joined relation (Axiom 16) it declares.
    [enforced: test:tests/test_composite_datasets.py]
    [enforced: test:tests/test_law_composites_are_ordinary.py]

## 3. Laws

Laws are ∀-quantified equations between evaluations; their honest enforcement
is the generative law harness (DEV-1869), which upgrades `review` laws to
enforced test ids as its instances land.

1. **Grain union**: grain(a ⊕ b) = grain(a) ∨ grain(b).
   [enforced: test:tests/test_law_grain_union.py]
2. **Broadcast coherence**: coercing then combining equals combining then
   coercing, and coercions compose along chains of grains.
   [enforced: test:tests/test_law_broadcast_coherence.py]
3. **Compositionality**: a term's value in a cell depends only on the term, the
   cell, the row-level filters, and the mode — never on sibling terms, which in
   an inferred query may add cells (Law 7); transforms [enforced: test:tests/test_dev2218_transform_domain.py]; sibling-measure independence
   [enforced: test:tests/test_dev1837_dimension_measure_matrix.py];
   single-measure splits [enforced: test:tests/test_law_split_invariance.py];
   measure-typed filters and order entries. [review]
4. **Position parity**: the same expression yields the same value as a
   measure, a filter, or an order key — positions differ only in what happens
   to the value. [review] [enforced: test:tests/test_dev2218_transform_domain.py] [enforced: test:tests/test_transform_domain_in_aggregation.py] [enforced: test:tests/test_dev2420_metric_name_parity.py]
5. **Dice–slice**: filtering to `d = v` equals slicing the `v` cell of a groupby on `d` — exact for every aggregation under the default, associate and error; the deprecated broadcast mode trades it away and warns.
   [enforced: test:tests/test_law_dice_slice.py]
   [enforced: test:tests/test_dev1935_boolean_lowering.py]
6. **Lowering soundness**: every emission trick is a pure optimization —
   inlining an association-restricting filter or an aggregate on a trusted to-one path (Axiom 4), evaluating
   association over distinct target tuples, and fusing pipeline phases into one SELECT
   [enforced: test:tests/test_law_lowering_soundness.py]
   [enforced: test:tests/test_dev1935_boolean_lowering.py]; compiling a filter
   as a hidden measure. [review]
7. **Measure closure**: before measure-typed filters, order and limit, adding a
   measure to an anchored query never changes its rows or any other field's
   values; to an inferred one with a measure (**measure monotonicity**) it never removes a row
   or changes a value in an existing row, a new row carrying each other
   measure's value on its own grain there (its empty value where it has no
   cell); transforms [enforced: test:tests/test_dev2218_transform_domain.py].
   [enforced: test:tests/test_dev1837_dimension_measure_matrix.py]
   [enforced: test:tests/test_law_measure_monotonicity.py]
8. **Home-row preservation**: in an inferred query every home row of a
   full-grain aggregate surviving the filters lands in a row — exactly one when
   the home determines the dimensions and the data respects declared
   cardinality (Ossie S1).
   [enforced: test:tests/test_law_home_row_preservation.py]
9. **Filter non-expansion**: adding a field filter never adds a row or changes a
   result key, except the value of a computed dimension read from an aggregate or a
   query window over the filtered rows (Ossie S6).
   [enforced: test:tests/test_law_filter_non_expansion.py]
10. **Unit**: a query with measures and no dimensions returns exactly one row
    (Ossie §3.6). [enforced: test:tests/test_law_unit.py]
11. **Product factorisation**: before measure-typed filters, order and limit, an inferred query whose dimension anchor is a product, measuring one measure whose aggregates are all homed in one group, returns in every mode but `error` (which refuses it) the rows of the same query without the other groups' dimensions, each paired with every cell of the other groups' anchors and carrying its value there (Axioms 3.1, 12.3). [enforced: test:tests/test_law_product_factorisation.py]

## 4. Principles

All code, old and new, MUST obey these.

1. **Dotted-canonical references**: dots denote join paths in queries and model
   SQL; the legacy `__` split-alias input form is a hard error; `__` survives
   only as an internal generated-SQL join alias.
   A query reference is **anchored** at its first segment, a dataset — a query
   stage by its name in its own query list, which precedes a same-named model;
   the rest is an explicit route. When the population is a joined
   relation (Axiom 16), a first segment naming one of its aliases takes precedence over both: the reference is
   anchored at the joined relation, and the alias is its first hop. Each dataset reading the reference — the
   population; an aggregation's source anchor (Axiom 2.6), for its source, grain and filters, its home reaching them
   back along the source's path (`a.b.a ≡ a`) — reaches the anchor over declared relationships, an
   inherited one counting only beside a declared one between the same two
   datasets: by its sole Ossie path (Ossie precedence, Principle 4), else its only
   to-one path, else its only route, else the reference is refused as ambiguous. Paths are counted up to path
   identity (Axiom 3.4), each taken by its shortest member, two equally short members leaving it ambiguous; a
   written route is taken as written, each dataset it returns to a separate occurrence. Only when declared
   relationships give no route are
   inherited ones added, a single inherited relationship joining the reader to
   the anchor taken first; with no route at all the anchor is unrelated
   (Axiom 3.1). A bare name is a metric: a name some entry of the same query declares, read alike in every position but that entry's own and never in a cycle, else a model-scoped metric of the query's datasource. A resolved path is
   **canonical**: each hop spelled by its edge name, else its target model
   (`customers.regions ≡ customers.hr` for an edge named `hr`); keys carry the
   anchor and its canonical route, never the population (an alias keys as
   itself), and join aliases carry the canonical path from the reading dataset.
   [enforced: test:tests/test_dev1743_resolution.py]
   [enforced: test:tests/test_dev1954_canonical_paths.py]
   [enforced: test:tests/test_dev2277_qualified_references.py]
   [enforced: test:tests/test_dev2277_routing.py]
   [enforced: test:tests/test_dev2501_joined_relations.py]
   [enforced: test:tests/test_dev2618_source_anchor_reads.py]
   [enforced: test:tests/test_dev2212_home_routing.py]
   [enforced: test:tests/test_written_route_revisits.py]
   [enforced: test:tests/test_dev2388_own_anchor.py]
   [enforced: test:tests/test_law_one_query_namespace.py]
2. **Two expression layers**: Mode A, the datasource's own SQL (a definition's entry for that dialect, `filter`, dataset `filters`), vs Mode B, a SQL-compatible grammar (a definition's portable `sql`, query fields) — one canonical function library, extended never forked. [review]
   - **2.1** Every Mode B construct means the same on every dialect.
     [enforced: test:tests/test_dev2120_library_matrix.py]
   - **2.2** A dialect without its own translation of a Mode B construct
     refuses it with a typed error; a base-class default is never another
     dialect's SQL. [enforced: test:tests/test_dev2169_dialect_library_support.py]
   - **2.3** A query carries no Mode A: Mode A is written only in a stored model's definition, and a value a query supplies enters it only as a literal. [enforced: test:tests/test_dev2021_queries_carry_no_mode_a.py]
3. **Logical names, physical once**: inside a **row definition** — a field's `expression` or `filter`, a dataset's `filters` — a bare name is a source column and a path from the dataset (`d.f`) a field; inside a dataset metric's `expression` a bare name is a field; in both, `source.x` is a source column unless a field is named `source`. A model-scoped metric's `expression` reads like a query: `d.f` is a field anchored at dataset `d`, and a bare name a metric. Every other reference — query fields, relationship keys, unique-key sets — names a field. A source column's spelling is applied once, where a reference becomes SQL or meets the live schema, and is never the key two references are matched on. [enforced: test:tests/test_dev1902_join_key_spelling.py] [enforced: test:tests/test_dev2175_definition_names.py] [enforced: test:tests/test_dev2243_model_scoped_metrics.py]
4. **Ossie superset**: every input valid under the Ossie core specification is valid here and means what Ossie says it means. An extension may give meaning to input that Ossie leaves undefined or declares invalid, and never changes the result of an Ossie-valid input. [target: DEV-2372]
   **Ossie precedence**: a route or anchor Ossie determines uniquely — a sole path of declared many-to-one steps, a sole anchor Ossie qualifies — is taken over every other candidate. [enforced: test:tests/test_dev2217_ossie_precedence.py]

## 5. Notes

Database-level nondeterminism (floating-point summation order, approximate
quantiles, ties in first/last) is accepted, not closed: the laws hold up to
what the underlying engine itself keeps stable.
