## MODIFIED Requirements

### Requirement: Earlier schema names keep resolving
A data statement naming a relation by a schema a wire protocol advertised before this change — `public` or a
datasource's `postgres_schema` — SHALL resolve to the dataset it resolved to before, when no model of that name
exists, on the Postgres wire and on Flight SQL alike. A datasource's own name SHALL resolve as every SQL door reads
it (`lang/relations`). These names SHALL NOT be advertised (`facade/discovery`). A name that is both a model and an
earlier schema name SHALL be read as the model.

#### Scenario: public
- **WHEN** a Postgres-wire client runs `SELECT job FROM "public"."emp" LIMIT 1` against a datasource whose `postgres_schema` is unset
- **THEN** it returns a row of `emp`, and `information_schema.schemata` lists no `public`

#### Scenario: The datasource name on both wires
- **WHEN** a Postgres-wire client and a Flight SQL client each run `SELECT AGG(emp_count) AS n FROM query.emp` against the scott store, whose datasource is `query`
- **THEN** each returns `n = 14`, and neither lists a schema `query`
