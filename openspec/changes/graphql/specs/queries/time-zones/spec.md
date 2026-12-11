## MODIFIED Requirements

### Requirement: The response reports the zone

A response SHALL carry `time_zone`: the query's zone when one is set, else null. The REST query endpoint's JSON response SHALL carry it as the key `time_zone`. A GraphQL response is the exception: it SHALL carry no `time_zone`, because each root field's zone is the `timeZone` argument the client sent.

#### Scenario: Zone reported
- **WHEN** a query with `time_zone: America/New_York` runs, and another without one
- **THEN** their responses carry `America/New_York` and null

#### Scenario: REST response carries the zone
- **WHEN** `POST /query` runs a query with `time_zone: America/New_York`, and another without one
- **THEN** the JSON responses carry `"time_zone": "America/New_York"` and `"time_zone": null`

#### Scenario: GraphQL without a zone
- **WHEN** the field `ordered_at` of `orders` declares the source zone `America/New_York` and a client selects `orders { ordered_at { value } }` through GraphQL
- **THEN** the values equal those of `POST /query` for the same body without `time_zone`, whose `time_zone` is null, and the GraphQL response has no `time_zone` key

### Requirement: Zones are settable on every surface

The query zone SHALL be accepted by the REST query endpoint and its run-by-name refinement, the MCP `query` tool and the CLI query JSON. A datasource's zone SHALL be settable by MCP `create_datasource` / `edit_datasource` and the CLI `datasources create --time-zone`, and a field's by the MCP dataset tools; inspect output SHALL show a datasource's and a field's zone. A field's `time_zone` SHALL be stored in the field's SLayer extension and exported with it; a datasource's in its configuration. Each SHALL round-trip unchanged. The GraphQL API SHALL accept it as the `timeZone` argument of a dataset root field (`graphql/requests` "A root field takes a time zone").

#### Scenario: MCP and REST
- **WHEN** MCP `query` and `POST /query` run the local-day scenario with `time_zone: America/New_York`
- **THEN** both return its rows

#### Scenario: GraphQL
- **WHEN** a GraphQL root field runs the local-day scenario with `timeZone: "America/New_York"`
- **THEN** it returns the rows that `POST /query` returns with `time_zone: America/New_York`

#### Scenario: Round trip
- **WHEN** a dataset with `ordered_at` (`time_zone: Asia/Tokyo`) and `local_slot` (`time_zone: civil`) is saved, loaded, exported to Ossie and imported, and a datasource with `time_zone: UTC` is saved and loaded
- **THEN** each zone is unchanged, and the exported document validates against the Ossie schema with the zones in the SLAYER extension
