## ADDED Requirements

### Requirement: Stored dialects keys are renamed
On load, an expression stored with the key `dialects` SHALL be read with `nonportable_dialects`, entries unchanged, without a `FutureWarning`: in a stored dataset, in a stored semantic-model document's core content, and in a `SLAYER` payload. A semantic-model document is included although the key is Ossie core content, because released SLayer versions wrote it. The rename SHALL count as a change the upgrade makes, so the load warns per "A load warns when a document needs upgrading" and `slayer storage upgrade` stores the new key. A stored expression carrying both keys SHALL make its document unloadable, naming both.

#### Scenario: A stored dataset
- **WHEN** a dataset stored by 2.1 holds the field `{dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}`
- **THEN** it loads as `{nonportable_dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}` with one upgrade warning and no `FutureWarning`, the stored document is unchanged, and the field returns its former values

#### Scenario: A stored semantic-model document
- **WHEN** a document stored by 2.1 holds a field whose expression is `{sql: "amount", dialects: [{dialect: SNOWFLAKE, expression: "amount::NUMBER"}]}`
- **THEN** the document loads, its datasets are visible, one upgrade warning names the document, and the stored text is unchanged

#### Scenario: The upgrade persists the new key
- **WHEN** `slayer storage upgrade` runs on that store
- **THEN** the dataset and the document are stored with `nonportable_dialects`, every other part of the document's text is unchanged, and loading the store afterwards emits no upgrade warning

### Requirement: Stored metric aggregations are renamed
On load, a stored model written before this change whose custom aggregation is named `metric` in any case SHALL have it renamed to `metric_aggregation`, and every Mode-B call `metric(` in any case in that model and in the saved queries, query-backed models and memories of the same store SHALL be rewritten to `metric_aggregation(`, with one logged warning naming the model and both names. When the model already defines `metric_aggregation`, the aggregation SHALL be left unrenamed with a logged warning, and calls to it fail per `models/aggregation-names` › metric is reserved for metric definition.

#### Scenario: Aggregation named metric
- **WHEN** a stored model defines the aggregation `metric` with formula `SUM({value}) * 2` and a saved query of the store measures `metric(amount)`
- **THEN** after load the aggregation is `metric_aggregation`, the saved query reads `metric_aggregation(amount)`, a warning names the rename, and the query returns twice the sum as before

#### Scenario: The new name is taken
- **WHEN** a stored model defines both `metric` and `metric_aggregation`
- **THEN** it loads with a warning, `metric` unrenamed, and a query calling `metric(amount)` fails with the reserved-name error

### Requirement: Released relationship entries upgrade to the core cardinality
A relationship `SLAYER` entry written before this change SHALL be matched against the relationship's core content as that version fingerprinted it (`from`, `to` and the two key lists), so an entry that matched before still matches. On load, such an entry's `one_to_one` or `one_to_many` cardinality SHALL be read as the relationship's declared cardinality, on the dataset the entry declares it on, exactly as the core `cardinality` key would declare it. Such an entry declaring `many_to_many` or no cardinality SHALL be read as a relationship of its declaring dataset that the core `relationships` list does not hold (`models/semantic-model-documents` › Relationships Ossie cannot express live in the dataset's SLAYER entry). Either reading SHALL count as a change the upgrade makes. `slayer storage upgrade` SHALL store the relationship in its declared direction with the core `cardinality` key, without a cardinality in its entry, and SHALL move a many-to-many or unset relationship out of the core list. A save that edits other entities SHALL leave such a relationship's stored text as it is.

#### Scenario: A released one-to-one entry
- **WHEN** a document stored by 2.1 holds `orders_to_invoices` (`from: orders`, `to: invoices`) with a `SLAYER` entry declaring it `one_to_one` on `orders`
- **THEN** it loads as a one-to-one relationship of `orders` with no load warning about the entry, one upgrade warning names the document, and under `ossie-l3` `invoices` reaches `orders` as well as `orders` reaches `invoices`

#### Scenario: A released flipped one-to-many entry
- **WHEN** a document stored by 2.1 holds a relationship `from: orders`, `to: customers` whose `SLAYER` entry declares it `one_to_many` on `customers`
- **THEN** it loads as a one-to-many relationship of `customers`, the stored text is unchanged, and `slayer storage upgrade` stores it as `from: customers`, `to: orders`, `cardinality: OneToMany` with its key lists swapped

#### Scenario: A released many-to-many entry
- **WHEN** a document stored by 2.1 holds a relationship between `orders` and `tags` whose `SLAYER` entry declares it `many_to_many` on `orders`
- **THEN** it loads as a many-to-many relationship of `orders`, and `slayer storage upgrade` removes it from the core `relationships` list and stores it in the `SLAYER` entry of `orders`

#### Scenario: A hand edit still makes a released entry stale
- **WHEN** the `to_columns` of that one-to-one relationship is edited by hand in the stored text
- **THEN** it loads as a many-to-one relationship from its core content alone, and `inspect` shows a load warning naming it

#### Scenario: An unrelated save keeps the stored text
- **WHEN** `edit_dataset` changes the description of another dataset of the document holding the released one-to-one entry
- **THEN** the saved text differs from the original only in that description

## MODIFIED Requirements

### Requirement: Stored field sql converts to its expression

A stored dataset written before this version SHALL load with each field's `sql` converted to its `expression` by the rules of `models/field-expressions` › A field's sql converts to its expression, with no deprecation warning, and every query SHALL return the values it returned before. The conversion SHALL run in two phases: a context-free version step that turns a bare or double-quoted identifier into its shorthand (into its path when it reads a sibling field) and leaves any other `sql` in place, then a load step with the store's datasource and its datasets that writes each sibling reference as its path and tags the text with the datasource's own dialect. A dataset whose store holds no config for its datasource SHALL load with that `sql` unconverted (`models/field-expressions` › A field's sql waits for its dialect) and SHALL be converted on a later load that has it. A converted dataset SHALL be persisted as every other upgraded document is, by a save or `slayer storage upgrade`; `slayer storage upgrade` SHALL leave a dataset with unconverted `sql` untouched and report it.

#### Scenario: A stored dataset of every shape loads
- **WHEN** a store holding a DuckDB datasource config and a dataset `orders` written with fields `amount` (`sql: amount`), `label` (`sql: '"Label"'`), `doubled` (`sql: "amount * 2"`) and `ratio` (`sql: "doubled / qty"`) is opened
- **THEN** the fields load as `expression: amount`, `expression: '"Label"'`, `{nonportable_dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}` and `{nonportable_dialects: [{dialect: DUCKDB, expression: "orders.doubled / qty"}]}`, no `FutureWarning` is emitted, the stored document is unchanged until `slayer storage upgrade` persists it at the current version, and every field returns its former values

#### Scenario: A stored dataset without its datasource config
- **WHEN** the same dataset is opened from a store that holds no datasource config
- **THEN** `amount` and `label` load converted, `doubled` and `ratio` keep their `sql`, `slayer storage upgrade` reports the dataset and leaves it untouched, and after the datasource config is added the upgrade converts and persists it

#### Scenario: Direct validation of a stored document
- **WHEN** a stored dataset document of the previous version is validated directly, with no store
- **THEN** its bare-identifier fields carry the shorthand and its other fields keep `sql`
