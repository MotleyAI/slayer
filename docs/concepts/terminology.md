# Glossary

These are the words SLayer's docs use, each explained in one plain sentence.

Look a word up here when a page or a tool result uses it. Your agent meets the same words in the MCP tools, such as
dataset, field, metric and memory. Each entry links to the page that explains it.

| Term | Meaning | Page |
|------|---------|------|
| `AGG` | The SLayer SQL function that computes a measure for each group. | [SLayer SQL](../interfaces/slayer-sql.md) |
| Aggregation | A function that turns many rows into one value, such as `sum` or `count`. | [Expressions](expressions.md#aggregations) |
| Alias | The name you give a result column, such as `revenue`. | [Queries](queries.md) |
| Associated metric | A metric split by a dimension it has many values of, so its rows overlap. | [Cross-dataset queries](cross-dataset-queries.md) |
| Cardinality | How many rows match on each side of a relationship, such as many orders to one customer. | [Datasets](datasets.md#relationship-cardinality) |
| Composite dataset | A dataset built from other datasets, its members. A query through it reaches only what it lists. | [Composite datasets](composite-datasets.md) |
| Concept | A thing your business talks about in an ontology, such as `Order` or `Money`. | [Ontologies](ontologies.md) |
| Constellation | Several facts on shared dimensions. In SLayer, a composite dataset with `shared` relationships. | [Composite datasets](composite-datasets.md#by-shared-relationships) |
| Conformance | The rules a query or a SLayer SQL statement follows: `slayer`, or `ossie` for the Ossie standard only. | [SLayer SQL](../interfaces/slayer-sql.md#conformances) |
| Cross-dataset query | A query that uses fields and metrics from several related datasets. SLayer adds the joins. | [Cross-dataset queries](cross-dataset-queries.md) |
| Dataset | A description of one table: the columns you can query, saved metrics and how it joins to others. | [Datasets](datasets.md) |
| Dataset filter | A condition on a dataset that every query reading it applies. | [Datasets](datasets.md#dataset-filters) |
| Datasource | A connection to one database. | [Datasources](../configuration/datasources.md) |
| Date range | The dates a time dimension returns, such as `"last 6 months"`. | [Time](time.md#date_range) |
| Description | Text on a dataset, field or metric that says what it means. Your agent reads it to choose. | [Datasets](datasets.md) |
| Dimension | What a query groups by. You get one row per value. | [Queries](queries.md#dimensions) |
| Entity | MetricFlow's word for one business object over several tables. In SLayer, a composite dataset by `key`. | [Composite datasets](composite-datasets.md#by-key) |
| Explore | Looker's set of joins from one base view. In SLayer, a composite dataset by `base`. | [Composite datasets](composite-datasets.md#by-base) |
| Expression | A formula for a value, such as `sum(orders.order_total) / count(orders.*)`. | [Expressions](expressions.md) |
| Field | A column you can query, as it is in the table or computed with SQL. | [Datasets](datasets.md#fields) |
| Filter | A condition that chooses which rows a query counts, or which result rows it keeps. | [Filters](filters.md) |
| Flight SQL | A server that takes SLayer SQL over Arrow Flight SQL and returns Arrow tables. | [Flight SQL](../interfaces/flight-sql.md) |
| Granularity | The period a time dimension groups by, such as `month`. | [Time](time.md#granularities) |
| Ingestion | Reading your database to write a first draft of your datasets. | [Ingestion](ingestion.md) |
| `inspect` | The MCP tool that shows a dataset, field, metric or other entry in full, with its description. | [MCP](../reference/mcp.md) |
| Label | A display name for a column, returned with the result. | [Queries](queries.md) |
| Mapping | A document that says which dataset fields hold each concept of an ontology. | [Ontologies](ontologies.md) |
| MCP | The protocol your agent uses to call SLayer's tools. | [MCP](../reference/mcp.md) |
| Measure | A metric used as a column in SLayer SQL. | [SLayer SQL](../interfaces/slayer-sql.md) |
| Member | A dataset a composite dataset reads, under its alias, such as `sales.orders`. | [Composite datasets](composite-datasets.md#members) |
| Memory | A note about your data, linked to the datasets, fields or metrics it is about. | [Memories](memories.md) |
| Metric | A number a query returns, such as `count(orders.*)`. A saved metric has a name on its dataset. | [Queries](queries.md#metrics) |
| Model-scoped metric | A metric over several datasets of a semantic model. Queries name it bare. | [Semantic models](semantic-models.md#model-scoped-metrics) |
| Ontology | An optional description of your business in its own words: its concepts and how they relate. | [Ontologies](ontologies.md) |
| Ossie | An open standard for semantic models. SLayer reads and writes it. | [Ossie compliance](../interfaces/ossie-compliance.md) |
| Path | A dotted name that follows relationships, such as `stores.regions.name`. | [Cross-dataset queries](cross-dataset-queries.md) |
| Period | The span of time one row covers, such as one month. | [Time](time.md) |
| Population | The dataset you count. Each result row is a group of its rows. | [Queries](queries.md#population) |
| Portable function | A function that gives the same result on every database that supports it, such as `date_diff`. | [SQL and query expressions](references.md#the-portable-function-library) |
| Query | A request for data. SLayer writes the SQL, runs it and returns the rows. | [Queries](queries.md) |
| Query cache | Returns a repeated query's result without reading the database again. | [Query cache](query-cache.md) |
| Query extension | Metrics or relationships added to a dataset for one query only. | [Queries](queries.md#query-extensions) |
| Query list | Several queries run as one. A later query reads the rows of an earlier one. | [Saved and multistage queries](saved-and-multistage-queries.md#query-lists) |
| Refinement | Filters, columns or a sort you add to a saved query when you run it. | [Saved and multistage queries](saved-and-multistage-queries.md) |
| Relationship | How a dataset joins to another, on key columns. | [Datasets](datasets.md#relationships) |
| Row-level security | A policy that limits every query to one tenant's rows. | [Row-level security](row-level-security.md) |
| Saved query | A query stored as a dataset, so you can run it by name. | [Saved and multistage queries](saved-and-multistage-queries.md) |
| Schema drift | A change in your database that your datasets do not know about yet. | [Schema drift](schema-drift.md) |
| `search` | The MCP tool that finds the datasets, fields, metrics and memories that match a question. | [Semantic search](search.md) |
| Semantic model | A group of datasets in one Ossie document, with their relationships and shared metrics. | [Semantic models](semantic-models.md) |
| SLayer SQL | The SQL that SLayer reads: a `SELECT` over your datasets, as if they were tables. | [SLayer SQL](../interfaces/slayer-sql.md) |
| SQL API | A server that makes SLayer look like a Postgres database to BI tools and SQL clients. | [SQL API](../interfaces/pg-facade.md) |
| Stage | One query in a query list. | [Saved and multistage queries](saved-and-multistage-queries.md) |
| Storage | Where SLayer keeps your datasources, datasets, semantic models, ontologies and memories. | [Storage](../configuration/storage.md) |
| Time dimension | A date that a query groups by, cut to a period such as a month. | [Queries](queries.md#time-dimensions) |
| Time point | A date written as a string: a moment, a period such as `'2025-Q1'`, or `'last month'`. | [Time](time.md#time-points) |
| Time role | Whether a date field can be a dataset's default date. Set with a field's `dimension.is_time`. | [Datasets](datasets.md#the-time-role) |
| Time spine | Every period in a date range, so that periods with no rows still get a row. | [Time](time.md#time-spine) |
| Time zone | The clock a query reads timestamps on, such as `Europe/Berlin`. | [Time](time.md#time-zones) |
| Transform | A function that reads a metric's values in other result rows, such as `change` or `cumsum`. | [Expressions](expressions.md#transform-functions) |
| Variable | A `{name}` in a query or dataset, filled with a value when the query runs. | [Filters](filters.md#variables) |
| View (Cube) | A Cube view: members of several cubes under one name. It imports as a composite dataset. | [Import from Cube](../cube/cube_import.md#a-view-becomes-a-composite-dataset) |
