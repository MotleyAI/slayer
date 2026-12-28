## MODIFIED Requirements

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
