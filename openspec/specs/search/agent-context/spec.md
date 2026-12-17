# search/agent-context Specification

## Purpose
How Ossie's `ai_context` (a string, or instructions, synonyms and examples) is held on models, datasets, fields, metrics and relationships, indexed by search, shown to agents by `inspect` and `datasets_summary`, and edited.

## Requirements

### Requirement: ai_context is an attribute of every entity that can carry it
A dataset, a field, a dataset metric, a relationship and a model-scoped metric SHALL each carry `ai_context` as Ossie defines it: a string, or an object with `instructions`, `synonyms` and `examples`, any other key of the object kept as given. A value of another shape SHALL be refused with a typed error naming the entity. A dataset given with the 1.x metadata key `meta.osi_ai_context` on an entity and no `ai_context` SHALL read it as that entity's `ai_context`. A model-scoped metric held in its document's `SLAYER` entry SHALL keep its `ai_context` on load. A document's stored text SHALL NOT change shape: an entity in Ossie core holds Ossie's `ai_context` key, and no `SLAYER` payload version is added (`models/stored-format` › The format-freeze corpus loads with no migration).

#### Scenario: Both forms load at every level
- **WHEN** a document carries a string `ai_context` on dataset `orders` and a structured one, with an extra key `owner`, on its field `amount`, its metric `revenue`, the relationship `orders_to_customers` and the model-scoped metric `arpu`, and it is stored on YAML and on SQLite storage, loaded and exported
- **THEN** each entity reads back with its `ai_context` as given, `owner` included, and the export equals the stored text

#### Scenario: A SLAYER-held model metric keeps its ai_context
- **WHEN** `edit_semantic_model` adds model-scoped metric `margin` reading another model-scoped metric by name, with `ai_context` synonyms `profit rate`, and the document is reloaded
- **THEN** `margin` reads back with that `ai_context`, and a search for `profit rate` finds it

#### Scenario: A stashed 1.x value is read
- **WHEN** a dataset is created with field `amount` carrying `meta: {osi_ai_context: {synonyms: [revenue]}}` and no `ai_context`
- **THEN** `amount` reads back with `ai_context` synonyms `revenue`, and its metadata holds no `osi_ai_context`

#### Scenario: A malformed value is refused
- **WHEN** `edit_dataset` is called with a field entry whose `ai_context` is `{"synonyms": "revenue"}`
- **THEN** the call fails with a typed error naming the field, and the dataset is unchanged

### Requirement: Search indexes each part of ai_context, synonyms with their own weight
An entity's search text SHALL carry its `ai_context` on labelled lines: `Instructions`, `Synonyms` and `Examples` for the object form, one `AI context` line for the string form. The lexical channel SHALL additionally index an entity's synonyms in a field of their own, searched together with the text and weighted above it, so that a question matching an entity's synonym ranks that entity above an entity that only mentions the same word in its other text. An entity's synonyms SHALL weigh only on that entity's own search entry. A relationship has no search entry: its `ai_context` lines SHALL be part of its declaring dataset's text, without the synonym weight. The string form SHALL be indexed as text, without the synonym weight. The embedding channel SHALL embed the same text. Search entries SHALL refresh on the events that refresh them today.

#### Scenario: A synonym outranks a mention
- **WHEN** field `orders.amount` carries the synonym `turnover`, field `orders.note` has the description `free text, sometimes mentions turnover`, and a search asks for `turnover`, on a DuckDB and on a SQLite datasource
- **THEN** `orders.amount` ranks above `orders.note`

#### Scenario: A synonym weighs only on its own entity
- **WHEN** field `orders.amount` carries the synonym `turnover` and a search asks for `turnover`
- **THEN** dataset `orders` and its other fields rank no higher than they do when `amount` carries no synonym

#### Scenario: Instructions and examples are found
- **WHEN** dataset `orders` carries instructions `exclude test accounts` and the example `Show total sales last month`, and searches ask for `test accounts` and for `total sales last month`
- **THEN** each finds `orders`, and the hit's full text shows the `Instructions` and `Examples` lines

#### Scenario: A relationship's ai_context is found on its dataset
- **WHEN** relationship `orders_to_customers`, declared on `orders`, carries instructions `use for the billing customer only` and a search asks for `billing customer`
- **THEN** the results include dataset `orders`

### Requirement: Full inspect shows every part at every level
`inspect` with `compact=false` of a semantic model, a dataset, a field, a dataset metric and a model-scoped metric SHALL show the entity's `ai_context`: in markdown on labelled lines (`Instructions`, `Synonyms`, `Examples`, or `AI context` for the string form), in JSON under an `ai_context` key as given. A dataset's full view SHALL show each listed field's, metric's and relationship's `ai_context` with its row, in both formats; a relationship row shown inherited or oriented from the other side SHALL show the `ai_context` of the declared relationship it derives from. An entity's `meta` shown by `inspect` SHALL NOT repeat it.

#### Scenario: A relationship's ai_context shows when inspecting the dataset
- **WHEN** relationship `orders_to_customers` carries instructions `use for the billing customer only` and synonyms `buyer`, and `orders` and then `customers` are inspected with `compact=false` in markdown and in JSON
- **THEN** each view's relationships section shows the instructions and the synonym on that relationship's row

#### Scenario: Every level shows its own ai_context
- **WHEN** a document carries structured `ai_context` on its root, on dataset `orders`, on field `amount`, on metric `revenue` and on model-scoped metric `arpu`, and each is inspected with `compact=false`
- **THEN** each view shows that entity's instructions, synonyms and examples

### Requirement: Compact views show instructions beside each description
Wherever a compact or summary view shows an entity's description, it SHALL also show that entity's instructions (the `instructions` of the object form, or the whole string form), cut by `descriptions_max_chars` exactly as the description is, in markdown on an `Instructions` line and in JSON under an `instructions` key; an entity without instructions SHALL add nothing. These views are: compact `inspect` of a semantic model, a dataset, a field, a dataset metric and a model-scoped metric; each dataset of `datasets_summary`, and with `compact=false` each field and metric row and each model-scoped metric; and a search hit, in compact and in full mode. Synonyms and examples SHALL NOT be shown in these views; a full search hit's text still carries every part, as it is indexed.

#### Scenario: Compact inspect of a dataset shows its instructions
- **WHEN** dataset `orders` carries instructions `exclude test accounts`, synonyms `sales` and an example, and `inspect(reference="orders")` is called with the default `compact`, in markdown and in JSON
- **THEN** the response shows `exclude test accounts` and neither the synonym nor the example

#### Scenario: The summary shows instructions and cuts them like descriptions
- **WHEN** `datasets_summary` is called with `compact=false` and `descriptions_max_chars=20` on a datasource whose dataset `orders`, field `orders.amount`, metric `orders.revenue` and model-scoped metric `arpu` each carry instructions longer than 20 characters
- **THEN** each shows its instructions cut to 20 characters

#### Scenario: A compact search hit carries the instructions
- **WHEN** field `orders.amount` carries the string `ai_context` `net of refunds` and a compact search finds it
- **THEN** the hit carries `instructions` `net of refunds` beside its description

### Requirement: A model's instructions reach the agent once per response
`datasets_summary` SHALL list each semantic model of the datasource once, with its name, its description and its instructions, both cut by `descriptions_max_chars`, in markdown in a section of their own and in JSON under `semantic_models`; a model with neither SHALL be listed by name. `inspect` of one dataset, compact or full, SHALL show the instructions of the semantic model holding it once, labelled with the model's name. Views of fields and metrics, and search hits, SHALL NOT repeat a model's instructions.

#### Scenario: The summary lists each model once
- **WHEN** datasource `shop` holds models `sales` (instructions `all amounts are in cents`, three datasets) and `shop` (no `ai_context`), and `datasets_summary` is called in markdown and in JSON
- **THEN** `all amounts are in cents` appears exactly once, with `sales`, and `shop` is listed by name

#### Scenario: A dataset view shows its model's instructions
- **WHEN** `inspect(reference="orders")` is called with `compact=true` and with `compact=false`, `orders` being a dataset of `sales`
- **THEN** each response shows `all amounts are in cents` once, labelled as the instructions of semantic model `sales`, and `inspect` of field `orders.amount` does not show it

### Requirement: The dataset tools set and clear ai_context
`create_dataset` and `edit_dataset` SHALL take a dataset-level `ai_context` and an `ai_context` key in each field and metric entry, and `edit_dataset` also in each relationship entry, as a string or as `{instructions, synonyms, examples}`. In an edit, a given value SHALL replace the entity's `ai_context`, `null` SHALL clear it, and an omitted argument or absent key SHALL leave it unchanged. `edit_semantic_model` SHALL clear a model's `ai_context` when given `null` and leave it unchanged when the argument is omitted. The REST dataset endpoints, the CLI dataset commands and the Python client SHALL accept and return `ai_context` on the same entities. A save SHALL write it to the entity's Ossie `ai_context` in its document, keeping the rest of the document's text, and a cleared one SHALL remove the key. An edit SHALL refresh the search entries it changes.

#### Scenario: Editing each entity's ai_context
- **WHEN** `edit_dataset` is called on document dataset `orders` with `ai_context={"instructions": "exclude test accounts"}`, `fields=[{"name": "amount", "ai_context": {"synonyms": ["turnover"]}}]`, `metrics=[{"name": "revenue", "ai_context": "net of refunds"}]` and `relationships=[{"name": "orders_to_customers", "ai_context": {"instructions": "billing customer"}}]`, on YAML and on SQLite storage
- **THEN** the document holds each `ai_context` on its entity, every other line of the document is unchanged, and a search for `turnover` finds `orders.amount`

#### Scenario: null clears and omission keeps
- **WHEN** `orders` and its field `amount` both carry `ai_context`, and `edit_dataset` is called with `ai_context=null` and `fields=[{"name": "amount", "description": "Order total"}]`
- **THEN** the document holds no `ai_context` on `orders`, `amount` keeps its `ai_context`, and a search for a former instruction of `orders` no longer finds it by that text

#### Scenario: A model's ai_context is cleared
- **WHEN** model `sales` carries `ai_context` and `edit_semantic_model(name="sales", ai_context=null)` is called, and then `edit_semantic_model(name="sales", description="Sales")`
- **THEN** after the first call the document holds no root `ai_context`; the second call changes the description only

#### Scenario: The Python client and REST round-trip ai_context
- **WHEN** a dataset is created through the Python client and through `POST /datasets` with `ai_context` on the dataset and on a field, and read back
- **THEN** both return the dataset with each `ai_context` as given
