## MODIFIED Requirements

### Requirement: The strict binding reads the model as an Ossie model
The model SHALL be the identified datasource with everything it holds, SLayer-only content included: fields, dataset metrics, datasets of any source, and relationships' join types, which the model requests explicitly through its `SLAYER` extensions (Ossie §9). A field SHALL belong to the dataset declaring it; a dataset-scoped metric SHALL be one component homed on its dataset, whatever its expression. An **Ossie step** SHALL cross a relationship in each direction its declared cardinality keeps to-one (Ossie Layer 3 §4): from the declaring dataset to its target for a many-to-one or one-to-one relationship, and from the target to the declaring dataset for a one-to-many or one-to-one relationship. A semantic-model document's relationship is declared on its `from` with the cardinality of its `cardinality` key, `ManyToOne` when absent; its `SLAYER` entry declares neither (an entry written by an earlier release upgrades per `models/stored-upgrade`). A relationship of undetermined cardinality SHALL step towards each side whose declared keys are that side's primary key or a unique key, otherwise it SHALL give no step. A many-to-many relationship and a relationship of a dataset to itself SHALL give no step. A **path** SHALL be a sequence of Ossie steps with no repeated dataset; the path from a dataset to itself SHALL be empty.

#### Scenario: A one-to-many relationship is a backward step
- **WHEN** standalone `customers` declares a one-to-many relationship to `orders` and `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs under `ossie-l3`
- **THEN** it answers, `orders` reaching `customers` by one step

#### Scenario: A many-to-many relationship gives no path
- **WHEN** the only relationship between `orders` and `customers` is many-to-many and the same query runs under `ossie-l3`
- **THEN** it fails with `E_NO_PATH`

#### Scenario: A document relationship keeps its direction
- **WHEN** a document's `customers_to_visits` (from `customers` to `visits`) declares `cardinality: OneToMany`, and `{"dimensions": ["customers.region"], "metrics": ["visits.visit_count"]}` and then `{"dimensions": ["visits.visit_id"], "metrics": ["customers.customer_count"]}` run under `ossie-l3`
- **THEN** the first answers, `visits` reaching `customers` by one step, and the second fails with `E_NO_PATH`, as upstream's cases `a22` and `e26` require

#### Scenario: A one-to-one relationship steps both ways
- **WHEN** a document's `orders_to_invoices` (from `orders` to `invoices`) declares `cardinality: OneToOne`, and one query reads a metric of `orders` by a field of `invoices` and another a metric of `invoices` by a field of `orders`, under `ossie-l3`
- **THEN** both answer by one step

#### Scenario: A one-to-one step can make a path ambiguous
- **WHEN** `orders` reaches `customers` by a many-to-one relationship and also through `invoices`, by a one-to-one relationship declared from `invoices` to `orders` and a many-to-one relationship from `invoices` to `customers`
- **THEN** a strict query reading a metric of `orders` by a field of `customers` fails with `E_AMBIGUOUS_PATH`

#### Scenario: SLayer-only content is honoured
- **WHEN** `orders` declares a SLayer-only field `customer_region` defined as `customers.region` and a SLayer-only dataset metric `revenue_share` defined with a transform, and `{"dimensions": ["orders.customer_region"], "metrics": ["orders.revenue_share"]}` runs under `ossie-l3`
- **THEN** `customer_region` is a field of `orders`, `revenue_share` one component homed on `orders`, and the query answers as it does under `slayer`, keyed `customer_region`, `revenue_share`
