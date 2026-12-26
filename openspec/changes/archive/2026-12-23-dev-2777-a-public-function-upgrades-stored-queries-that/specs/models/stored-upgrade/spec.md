## ADDED Requirements

### Requirement: Queries SLayer does not store upgrade through a public entry point

A public async entry point SHALL take stored queries a host keeps outside a SLayer store, keyed by the host's own ids, each value one stored query dict or a list of stored stage dicts as written; a store holding the datasets; and an optional datasource name. It SHALL return, per id, the value in the current form and in the shape given, plus the refused ids with their reasons. It SHALL open no store of its own, write nothing, and read the store only through its read methods, so it works on a read-only store, an access-filtered view and a store that offers only loaded datasets and datasource configs.

Each value SHALL be upgraded on its own, with the result a load gives the same stage list stored as a memory's query or a query-backed dataset's stages: its colon spellings and 1.x keys converted, the granularity renames of the datasource it reads applied, its custom-granularity bucket calls spelt `date_trunc`, its legacy filter literals repaired, its date-only comparisons given their whole-day meaning, its extension fields inlined, and its references qualified along their 1.x path, keeping an unaliased entry's old column name as its alias where its references share no anchor. Each stage SHALL be gated by its own stored version, a stage without one read as version 1; later stages SHALL read earlier stages of the same list by name, never as stored datasets. Each returned stage SHALL carry the current version, and a returned value SHALL upgrade to itself.

With a datasource name, every value SHALL read only that datasource's datasets and the time spine, and when the store holds no dataset in that datasource, as the caller sees the store, the call SHALL raise a typed error naming the datasource before upgrading any value. Without one, each value SHALL be read in the datasource its population names, as a memory's query with a population is (the datasource priority applied).

A value that cannot be upgraded — one reading a missing or inaccessible dataset, one whose old path has no explicit spelling, one holding an unconvertible extension, one failing to validate, or, without a datasource name, one whose datasource cannot be determined — SHALL be refused with the reason a memory's load gives for the same query, and every other value SHALL still be returned.

The call SHALL emit no stored-upgrade warning and no 3.0 deprecation; each warning the conversion itself emits for a construct SHALL name the value's id.

#### Scenario: A 1.x query upgrades with its stored meaning
- **WHEN** the id `chart-1` maps to a version-6 query with `source_model: orders`, the measure `amount:sum`, the dimension `status` and the filter `created_at <= '2024-12-31'`, `created_at` a TIMESTAMP field of `orders`
- **THEN** `chart-1` comes back with `population: orders`, the metric `sum(orders.amount)`, the dimension `orders.status`, the filter `orders.created_at < '2025-01-01'` and the current version, returns the rows it returned in 1.x, and nothing is written

#### Scenario: The result equals a memory's load
- **WHEN** a query dict carrying its own version is passed under an id, and the same dict is stored as a memory's query in the same store
- **THEN** the returned query equals the query the memory loads with

#### Scenario: A stored extension field is inlined
- **WHEN** a version-6 query on `orders` extends `orders` with the column `tier_label` whose `sql` is `upper(tier)` and has the dimension `tier_label`
- **THEN** it comes back with the computed dimension `upper(orders.tier)` named `tier_label`, no extension carries `columns`, the inlining warning names the id, and it returns the rows it returned before

#### Scenario: An unaliased entry keeps its old column name
- **WHEN** a version-6 query on `orders` measures `sum(amount) / count(customers.*)` unaliased
- **THEN** the entry comes back qualified with its old column name as its alias

#### Scenario: One unconvertible query is refused alone
- **WHEN** three ids are passed and one reads a dataset across two unnamed parallel relationships, so its old path has no explicit spelling
- **THEN** that id is refused with the reason a memory holding that query fails to load with, and the other two come back upgraded

#### Scenario: A version-less query is read as version 1
- **WHEN** a query dict without `version` filters `created_at <= '2024-12-31'` on a TIMESTAMP `created_at`
- **THEN** it comes back as the version-1 dict does, with the filter `orders.created_at < '2025-01-01'` and the current version

#### Scenario: A result upgrades to itself
- **WHEN** an upgraded value is passed to the entry point again
- **THEN** it comes back unchanged

#### Scenario: A store that refuses writes
- **WHEN** the store raises on every write
- **THEN** every query comes back upgraded and no write is attempted

#### Scenario: An inaccessible dataset reads as missing
- **WHEN** the store is an access-filtered view that hides `customers` but not `orders`, and one query reads `customers.region`
- **THEN** that query is refused naming `customers`, and a query reading only `orders` comes back upgraded

#### Scenario: An explicit datasource without datasets raises
- **WHEN** the datasource name is `shop2`, and the store holds no dataset in `shop2`, or an access-filtered view hides every one of them
- **THEN** the call raises the typed error naming `shop2` and returns nothing

#### Scenario: The call is quiet
- **WHEN** version-6 queries are upgraded
- **THEN** no stored-upgrade warning and no `FutureWarning` is emitted

#### Scenario: Datasource granularities apply
- **WHEN** the datasource defines the granularities `left` and `mid_month`, and a version-6 query buckets `created_at` by `left` and filters `created_at:mid_month >= '2025-02-01'`
- **THEN** it comes back bucketing by `left_granularity` with the filter `date_trunc('mid_month', orders.created_at) >= '2025-02-01'`

#### Scenario: Stages of one list at different versions
- **WHEN** a list holds a version-6 stage and a current-version stage
- **THEN** the version-6 stage is upgraded and the current stage comes back unchanged

#### Scenario: A later stage reads an earlier stage
- **WHEN** a list's first version-6 stage, named `s1`, outputs `rev`, and its second version-6 stage has `source_model: s1`, measures `rev:sum` and filters `rev > 25`
- **THEN** the second stage comes back with `population: s1`, the metric `sum(s1.rev)` and the filter `s1.rev > 25`, `s1` is not looked up as a stored dataset, and the list returns the rows it returned before

#### Scenario: Without a datasource name each query reads its population's datasource
- **WHEN** datasources `shop` and `shop2` hold `orders` and `customers` respectively, no datasource name is given, and one query has `source_model: orders` and another `source_model: customers`
- **THEN** each comes back qualified against the datasource holding its population

#### Scenario: Without a datasource name an unknown population is refused
- **WHEN** no datasource name is given and one query names the population `ordrs`, which no datasource stores
- **THEN** that query is refused naming `ordrs`, and the others come back upgraded

#### Scenario: Without a datasource name the priority picks a shared population's renames
- **WHEN** datasources `shop` and `shop2` both hold `orders`, the datasource priority lists `shop` first, `shop` defines the granularity `left`, no datasource name is given, and a version-6 query on `orders` buckets `created_at` by `left`
- **THEN** it comes back bucketing by `left_granularity`, as a memory holding that query loads

### Requirement: A store without raw stored documents upgrades from its loaded ones

When a store offers no raw stored dict for a dataset, every load-time upgrade of a stored query that reads that dataset's field types — the whole-day typing of an extension's own texts included — SHALL read them from the loaded dataset. When it offers no raw stored dict for a datasource, the granularity renames of a stored query written below a rename gate that reads that datasource SHALL be read from the rename records of its loaded datasource config. Reading a loaded dataset SHALL never re-enter the upgrade of that same dataset.

#### Scenario: A snapshot store keeps the whole-day reading in an extension
- **WHEN** a store offering only loaded datasets holds `orders` with a TIMESTAMP `created_at`, and a version-6 query extends `orders` with a measure whose formula is `sum(iif(created_at <= '2024-12-31', 1, 0))`
- **THEN** the upgraded query reads `created_at < '2025-01-01'` in that text

#### Scenario: A snapshot store applies its granularity renames
- **WHEN** a store offering only loaded datasource configs holds one whose granularity `left_granularity` records `renamed_from: left`, and a version-6 query buckets by `left`
- **THEN** the upgraded query buckets by `left_granularity`

#### Scenario: A memory through a snapshot store
- **WHEN** a memory whose version-10 query holds both cases above is loaded through a store offering only loaded datasets and datasource configs
- **THEN** it loads with the whole-day reading and the renamed granularity

#### Scenario: A query-backed dataset in a snapshot store
- **WHEN** a store offering only loaded datasets holds a query-backed dataset, and a query reading it is upgraded
- **THEN** the upgrade completes without re-entering that dataset's own upgrade

### Requirement: The stored-stage qualification method is deprecated

`StorageBackend.qualified_stored_queries` SHALL keep its behaviour — only the stages its versions mark as written before qualified references are qualified, a stage without a version counting as current — and SHALL emit a deprecation, removed in SLayer 3.0, naming the public entry point for queries SLayer does not store.

#### Scenario: The method warns and keeps its result
- **WHEN** `qualified_stored_queries` is called with one stage at version 6, one at the current version and one without a version
- **THEN** it emits one `FutureWarning` naming SLayer 3.0 and the entry point, qualifies only the version-6 stage, and returns the other two unchanged
