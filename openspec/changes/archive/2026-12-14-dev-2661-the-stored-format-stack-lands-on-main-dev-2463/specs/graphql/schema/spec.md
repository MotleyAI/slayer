## MODIFIED Requirements

### Requirement: The schema follows the stored models
The first schema SHALL be built when the app starts, in the background; a failed build SHALL NOT fail startup. After a dataset or datasource is saved, changed or deleted, the first request that finds a storage fingerprint different from the one of the last schema SHALL start a build from the stored models as they are then, without a restart. That request, and every request that arrives while the build runs, SHALL be answered with the last schema built; every request that arrives after the build has finished SHALL be answered with the new one. Until a first schema exists, a request that arrives while a build runs SHALL wait for that build; a request that arrives when no build runs SHALL start one and wait for it when the fingerprint has changed or the rebuild back-off has passed, and SHALL otherwise be answered at once as `graphql/requests` says for a missing schema. When the build a request waits for fails, that request SHALL also be answered as `graphql/requests` says for a missing schema. A schema SHALL be built successfully at most once per storage fingerprint, with the fingerprint read before and after the models are loaded and the schema kept for it only when the two readings match. A build whose readings differ SHALL serve its schema, SHALL NOT record it for either fingerprint, and the next request SHALL start a new build. After a failed build, the build SHALL be tried again when the fingerprint changes or, at the latest, after the rebuild back-off. A storage that reports no fingerprint, or whose fingerprint read raises an error, SHALL be treated as a storage with an unknown fingerprint and SHALL be built again at most once per rebuild back-off. When a build fails, the server SHALL keep answering with the last schema it built, and SHALL log the failure once per run of failed builds: the first failure after a successful build, or after startup, is logged, and the next one is logged only after a build has succeeded. A stored datasource document, dataset, semantic model document, relationship or model-scoped metric that fails to load SHALL be skipped, logged and listed in `_meta` with the reason `failed to load`, and the rest of the schema SHALL be built. Each SHALL be listed by its kind: a dataset as that dataset; a semantic model document as each dataset it lists, over every file that declares it, or as the model itself with the kind `semantic_model` when the datasets it lists cannot be read; a relationship as that relationship of the dataset declaring it; a model-scoped metric as that metric, with no dataset. Identical entries SHALL be listed once. A dataset whose types fail to build SHALL be skipped, logged and listed in `_meta` with the reason `failed to build`, and the rest of the schema SHALL be built. A root field whose dataset or member does not exist when its query runs SHALL fail with `BAD_QUERY` naming the field. The answer to an introspection operation that defines no variables SHALL be computed at most once per schema, document and `operationName`; the server SHALL keep at most 32 such answers per schema and drop the least recently used one first. An introspection operation that defines variables SHALL be answered without this cache. `_meta.schemaHash` SHALL change when the printed schema changes and SHALL stay the same while it does not.

#### Scenario: A saved field appears
- **WHEN** a field is added to `orders` and saved while the server runs, a request then arrives, and the build it starts finishes
- **THEN** the next introspection shows the field on the `orders` object type

#### Scenario: A deleted dataset disappears
- **WHEN** `customers` is deleted while the server runs, a request then arrives, and the build it starts finishes
- **THEN** a request that selects `shop { customers { aggregate { count } } }` fails validation as an unknown field

#### Scenario: A failed build keeps the last schema
- **WHEN** the schema was built once, a model changes, and reading the stored models then fails
- **THEN** the request is answered with the last schema built, and the server log has the failure

#### Scenario: A first failed build is retried
- **WHEN** the first build fails once because the stored models cannot be read, and the storage then recovers without any model change
- **THEN** requests before the back-off ends answer HTTP 503 with `Retry-After`, and the first request after it is answered with a schema

#### Scenario: Requests during a rebuild
- **WHEN** a build runs after a save, and a request arrives before it finishes
- **THEN** the request is answered with the last schema built, without waiting for the build

#### Scenario: A storage with no fingerprint
- **WHEN** the storage reports no fingerprint and 100 requests arrive within one back-off
- **THEN** the schema is built at most once in that interval

#### Scenario: Built at startup
- **WHEN** `slayer serve` starts on readable storage, and again on storage whose models cannot be read
- **THEN** in the first case, once startup has finished and the startup build has completed, the first request is answered without starting a build; in the second the server starts and answers `POST /query`

#### Scenario: A request waits for the first build, which fails
- **WHEN** no schema was ever built, the first build is running, a request arrives, and that build then fails
- **THEN** the request waits for the build and then answers HTTP 503 with an `INTERNAL` error and `Retry-After`

#### Scenario: A fingerprint read that raises
- **WHEN** the schema was built once and the storage's fingerprint read then raises an error on every call while 100 requests arrive within one back-off
- **THEN** every request is answered with the last schema built, and the schema is built at most once in that interval

#### Scenario: A dataset whose types fail to build
- **WHEN** building the types of the dataset `returns` of `shop` raises an error, and `orders` and `customers` build
- **THEN** `shop` has the root fields `orders` and `customers`, `_meta` lists `returns` as skipped with the reason `failed to build`, and the server log has the failure

#### Scenario: A document that fails to load
- **WHEN** the stored document of the dataset `returns` of `shop` cannot be loaded, and `orders` and `customers` load
- **THEN** `shop` has the root fields `orders` and `customers`, and `_meta` lists `returns` as skipped with the reason `failed to load`

#### Scenario: The datasource model fails to load
- **WHEN** the dataset document of `returns` of `shop` cannot be read, and the datasource model `shop` lists `customers`, `orders` and `returns`
- **THEN** the schema has no `shop` namespace, and `_meta` lists each of `customers`, `orders` and `returns` as a skipped dataset with the reason `failed to load` and a `detail` naming the semantic model `shop`

#### Scenario: A semantic model document whose text does not read
- **WHEN** the semantic model document `refunds` of `shop` is not YAML, and `orders` and `customers` load
- **THEN** `shop` has the root fields `orders` and `customers`, and `_meta` lists `{"datasource": "shop", "dataset": null, "member": "refunds", "kind": "semantic_model", "reason": "failed to load"}`

#### Scenario: A semantic model declared by two files
- **WHEN** two files of `shop` declare the semantic model `refunds`, one listing `returns` and the other `credits`
- **THEN** `_meta` lists both `returns` and `credits` as skipped datasets with the reason `failed to load`

#### Scenario: A relationship that fails to load
- **WHEN** `orders` declares a relationship to `customers`, and `customers` fails to load because two semantic models declare it
- **THEN** `_meta` lists the relationship `customers` of `orders` with the kind `relationship` and the reason `failed to load`, lists `customers` as a skipped dataset, and `orders` keeps its other members

#### Scenario: A model-scoped metric that fails to load
- **WHEN** a model-scoped metric `margin` of `shop` reads a field no dataset of `shop` declares
- **THEN** `_meta` lists `{"datasource": "shop", "dataset": null, "member": "margin", "kind": "metric", "reason": "failed to load"}`

#### Scenario: An introspection operation with variables is not cached
- **WHEN** a client sends `query($n: String!) { __type(name: $n) { name } }` with `n` set to `shop_orders`, then to `shop_customers`
- **THEN** the first answer names `shop_orders` and the second names `shop_customers`

#### Scenario: The schema hash follows the schema
- **WHEN** a field is added to `orders` and the build finishes, and later a save leaves the printed schema the same
- **THEN** `_meta.schemaHash` differs after the first save and is unchanged after the second

### Requirement: `_meta` has a fixed shape
The query root field `_meta` SHALL have the type `_Meta` with the fields `schemaHash: String!`, `adjusted: [_MetaAdjusted!]!` and `skipped: [_MetaSkipped!]!`. `schemaHash` SHALL be the lowercase hexadecimal SHA-256 of the schema printed by graphql-core's `print_schema`, encoded as UTF-8. `_MetaAdjusted` SHALL have `datasource: String!`, the datasource's name in the model, `dataset: String`, the dataset's name in the model or null for a datasource, `original: String!`, the name in the model that was adjusted, and `name: String!`, its name in the schema. `_MetaSkipped` SHALL have `datasource: String!`, `dataset: String`, null for a datasource, a semantic model or a model-scoped metric, `member: String`, the semantic model's name for the kind `semantic_model` and null for a dataset or a datasource, `kind: String!`, one of `datasource`, `dataset`, `semantic_model`, `field`, `metric`, `relationship`, `aggregation` and `granularity`, `reason: String!`, and `detail: String`. `reason` SHALL be one of `invalid name`, `reserved name`, `collision`, `coinciding type names`, `needs a variable`, `not a simple path`, `unaddressable relationship`, `failed to load` and `failed to build`. `detail` SHALL name the rival for `collision` and `coinciding type names`, name the saved metric for `needs a variable` when a metric causes it, give the advice to name the relationships for `unaddressable relationship`, name the semantic model for `failed to load` when a dataset is skipped because its semantic model document fails to load, and be null when the reason needs no more words. Every name in `_meta` SHALL be the name in the model, except `_MetaAdjusted.name`.

#### Scenario: The shape of _meta
- **WHEN** a client introspects `_Meta`, `_MetaAdjusted` and `_MetaSkipped`
- **THEN** they have exactly the fields and types this requirement lists

#### Scenario: A collision names its rival
- **WHEN** `orders` has a field `customers` and a relationship `customers`, and a client selects `_meta { skipped { dataset member kind reason detail } }`
- **THEN** one entry is `{"dataset": "orders", "member": "customers", "kind": "relationship", "reason": "collision", "detail": ...}` whose `detail` names the field `customers`

#### Scenario: A dataset skipped with its semantic model names the model
- **WHEN** the semantic model document `refunds` of `shop`, listing `returns`, fails to load, and a client selects `_meta { skipped { dataset kind reason detail } }`
- **THEN** one entry is `{"dataset": "returns", "kind": "dataset", "reason": "failed to load", "detail": ...}` whose `detail` names the semantic model `refunds`

#### Scenario: The hash is the SHA-256 of the printed schema
- **WHEN** a test reads `_meta.schemaHash` and prints the schema the server serves with `print_schema`
- **THEN** the hash is the lowercase hexadecimal SHA-256 of that text
