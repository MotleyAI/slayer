# models/extended-metadata Specification

## Purpose
How SLayer reads, stores, edits, shows and exports Ossie's `display_name` and `extended_metadata` on fields and metrics: presentation metadata that never changes a query result.

## Requirements

### Requirement: Fields and metrics carry display names and extended metadata
A field SHALL accept `display_name` and `extended_metadata` holding `group_labels` (a list of strings), `hidden` (a boolean), `default_aggregation` (one of `sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `median`, `stddev`, `variance`, `none`) and `default_time_granularity` (one of `day`, `week`, `month`, `quarter`, `year`, `auto`). A dataset-scoped or model-scoped metric SHALL accept `display_name` and `extended_metadata` holding `group_labels`, `hidden` and `desired_direction` (one of `higher_is_better`, `lower_is_better`, `neutral`). A value outside its vocabulary, a key Ossie does not define, or a property on the wrong kind of entity (such as `desired_direction` on a field) SHALL make the document invalid at load, save and import, with a typed error naming the entity and the key. Each SHALL load, be stored and export exactly as written (`models/stored-format`).

#### Scenario: Upstream's extended-metadata example round-trips
- **WHEN** the example of the vendored spec's "Extended Metadata" section is imported, stored, loaded, saved unchanged and exported
- **THEN** each step reproduces its text, and the fields and metric carry the display names, group labels, hidden flag, default aggregations, default time granularity and desired direction it declares

#### Scenario: A property on the wrong entity is refused
- **WHEN** a document's field declares `extended_metadata: {desired_direction: higher_is_better}`, and another's `extended_metadata: {default_aggregation: total}`
- **THEN** each document is invalid with a typed error naming the field and the key

### Requirement: Extended metadata are attributes on every surface
A field SHALL have the attributes `label` (its display label, stored as `display_name`), `hidden`, `group_labels`, `default_aggregation` and `default_time_granularity`; a dataset-scoped and a model-scoped metric SHALL have `label` (stored as `display_name`), `hidden`, `group_labels` and `desired_direction`. Each SHALL be readable and settable when creating and editing datasets and model-scoped metrics through Python, REST, MCP, the CLI and the client, checked when set as at load, a refused value leaving the entity unchanged. `inspect` and search SHALL show each set attribute of a field or metric, `default_aggregation` and `default_time_granularity` as the suggested aggregation and time bucket and `desired_direction` as whether a higher value is better.

#### Scenario: Setting metadata through MCP
- **WHEN** `edit_dataset` on MCP sets field `amount`'s `default_aggregation` to `sum` and `group_labels` to `[Revenue]`, and metric `refunds`' `desired_direction` to `lower_is_better`
- **THEN** the stored document's field `amount` carries `extended_metadata: {default_aggregation: sum, group_labels: [Revenue]}`, metric `refunds` carries `extended_metadata: {desired_direction: lower_is_better}`, and `inspect` of the dataset shows all three

#### Scenario: A model-scoped metric's display label
- **WHEN** a model-scoped metric `aov` is saved through REST with label `Average Order Value` and `hidden: true`
- **THEN** the stored metric carries `display_name: Average Order Value` and `extended_metadata: {hidden: true}`, and a query of `aov` returns its value with that label in the result metadata

#### Scenario: A refused value leaves the entity unchanged
- **WHEN** a field's `default_time_granularity` is set to `fortnight` through Python
- **THEN** the assignment fails with a typed error naming the field and the value, and the field is unchanged

### Requirement: A hidden metric is left out of listings, like a hidden field
A field or metric whose `hidden` is set SHALL be left out of every listing of a dataset's or model's members: `inspect`'s member lists and samples, the search index and its results, `datasets_summary`, the REST dataset response, the GraphQL schema's offered members, the SQL facade's catalog, and the names an error lists as a scope or as candidates. It SHALL stay queryable by name through every query surface that names members directly (GraphQL's schema is a listing, so a hidden member is not one of its fields, as for hidden fields today), SHALL stay referable from other definitions and from a stored query's extension fields, and MAY be an error's close-match guess. `hidden` SHALL NOT be access control: a member an access policy makes inaccessible SHALL stay refused wherever it is today (`models/model-access`), whatever its `hidden`.

#### Scenario: A hidden metric is unlisted and queryable
- **WHEN** dataset `orders` declares metrics `revenue` and `internal_margin`, the second with `hidden: true`
- **THEN** `inspect` of `orders`, a search for `margin`, the GraphQL schema and the facade catalog list `revenue` and not `internal_margin`, and a query naming `orders.internal_margin` returns its value

#### Scenario: A stored query's extension may name a hidden field
- **WHEN** a stored query's extension field names the hidden field `orders.cost`
- **THEN** the stored query converts and answers, while an extension naming a field an access policy makes inaccessible is still refused

#### Scenario: An error lists no hidden member
- **WHEN** `orders` holds the hidden field `cost` and the hidden metric `internal_margin`, and a native query reads `orders.cots` and another reads `orders.nosuch`
- **THEN** the first error suggests `cost`, and neither error lists `cost` or `internal_margin` among the dataset's fields or metrics

### Requirement: Extended metadata never change a query result
No `display_name`, `group_labels`, `hidden`, `desired_direction`, `default_aggregation` or `default_time_granularity` SHALL change the SQL SLayer generates or the rows any query returns: `default_aggregation` SHALL NOT restrict or extend a field's aggregations, and `default_time_granularity` SHALL NOT bucket a time dimension. The display label SHALL reach query result metadata as the member's label.

#### Scenario: Each property leaves results unchanged
- **WHEN** the same queries over fields and metrics run on a dataset without extended metadata, and with every property set on every field and metric (`default_aggregation: none` on a numeric field, `default_time_granularity: month` on a time field)
- **THEN** both runs generate the same SQL and return the same rows, and a query of `sum` over the `none` field and a raw-row query of the time field answer as before
