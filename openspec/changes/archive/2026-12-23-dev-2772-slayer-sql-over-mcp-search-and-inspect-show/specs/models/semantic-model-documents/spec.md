## MODIFIED Requirements

### Requirement: Surfaces create, list, inspect, edit and delete documents
MCP SHALL offer `create_semantic_model` (from Ossie document content, or from `datasets` naming datasets of any model of the datasource to move into the new document), `edit_semantic_model` (document fields, model-scoped metrics, relationships, and `add_datasets` moving datasets of any other model of the datasource in) and `delete_semantic_model`; `inspect` SHALL accept `entity_type="semantic_model"`, and `datasets_summary` SHALL show each dataset's document and each datasource's model-scoped metrics. `inspect` of a dataset a document declares SHALL show that document's name — in markdown and in JSON, compact or not, on MCP, REST, the CLI and the Python client — whether or not the document carries instructions or reads at all. REST SHALL expose `/semantic-models` (list, get by `{data_source}/{name}`, create, replace, delete); the Python client SHALL offer the same operations, sync and async; the CLI SHALL offer `slayer semantic-models list|show|delete`. Every surface SHALL treat the datasource model as a document. Moving a dataset between documents SHALL keep its content exactly, per "A dataset moves between models by its reference" of `models/stored-format`.

#### Scenario: Native authoring without an Ossie file
- **WHEN** a user with datasets `orders` and `customers` in the datasource model `shop` calls `create_semantic_model(name="sales", data_source="shop", datasets=["orders", "customers"])` and then `edit_semantic_model` adding the metric `revenue_per_customer`
- **THEN** both datasets answer queries exactly as before, now from document `sales`, and the metric answers by bare name

#### Scenario: Inspecting a dataset names its document
- **WHEN** `inspect(reference="query.emp", entity_type="dataset")` is called on the scott store, whose document `scott_model` carries no instructions, in markdown and in JSON, with `compact=true` and `compact=false`, through MCP, REST, the CLI and the Python client
- **THEN** every response names the semantic model `scott_model`; a dataset no document declares is shown with no semantic model
