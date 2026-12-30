## MODIFIED Requirements

### Requirement: Connection fields are checked when a datasource is saved and when it connects
A datasource's connection fields SHALL be checked by one rule set, applied when the datasource is saved
and again when it connects, and both SHALL raise the same typed SLayer error. The error SHALL name the
datasource, its type and each offending field, and SHALL NOT contain any field's value.

When the datasource is saved, a field whose value holds a `${NAME}` reference SHALL count as set for every
rule about which fields are set, and no rule about the form of its value (a URL that parses, a value from a
list of choices, a pattern) SHALL be applied to it. When the datasource connects, its references SHALL be
resolved first: an unset variable SHALL be reported as such, naming the datasource and the variables, before
any rule is applied; then the whole rule set SHALL be applied to the resolved values.

For a `databricks`, `oracle`, `athena`, `presto` or `spark` datasource with no `connection_string`,
the check SHALL refuse:
- a required field that is missing;
- two fields of an exclusive pair both set, or a field set without the one it depends on;
- a connection field the type does not read.

For a datasource of those types with a `connection_string`, the URL SHALL replace the fields that form
a URL; `connect_timeout` SHALL still apply, as SHALL `ca_certificate` on `oracle`, `presto` and `spark`
and `schema_name` on `oracle`; a `ca_certificate` on `databricks` or `athena`, which do not read it,
SHALL be refused exactly as it is without a `connection_string`; and otherwise only the refusals that
the other requirements of this capability state for a URL SHALL apply.

For a datasource of any other type, a connection field introduced with these types that the type does
not read SHALL give a warning when the datasource is saved, and SHALL NOT be refused.

A datasource with no `type` and no `connection_string` SHALL be refused with the same typed error. A
datasource of a type no dialect declares SHALL keep building `<type>://…` from its fields.

Every new connection field SHALL be unset by default, and `client_secret` and `ca_certificate` SHALL
NOT appear in the datasource's printed form.

#### Scenario: A missing required field is refused at save
- **WHEN** a databricks datasource with no `http_path` is saved
- **THEN** the save is refused with an error naming the datasource, type `databricks` and `http_path`,
  and nothing is stored

#### Scenario: The same refusal at connect
- **WHEN** that datasource is used to connect without having been saved
- **THEN** the same error is raised and no connection is attempted

#### Scenario: Two sign-ins are refused
- **WHEN** a databricks datasource sets `password` and also `client_id` with `client_secret`
- **THEN** it is refused, naming the three fields

#### Scenario: Half a service principal is refused
- **WHEN** a databricks datasource sets `client_id` without `client_secret`
- **THEN** it is refused, naming `client_secret`

#### Scenario: Oracle needs exactly one of service name and SID
- **WHEN** an oracle datasource sets both `service_name` and `sid`, and another sets neither
- **THEN** both are refused, naming `service_name` and `sid`

#### Scenario: Athena needs a results location or a workgroup
- **WHEN** an athena datasource sets neither `s3_staging_dir` nor `workgroup`
- **THEN** it is refused, naming both fields

#### Scenario: Presto needs a user
- **WHEN** a presto datasource has no `username`
- **THEN** it is refused, naming `username`, and the server's operating-system user is not sent

#### Scenario: A field the type does not read is refused
- **WHEN** an oracle datasource sets `http_path`, or a spark datasource sets `http_path` without
  `transport: http`, or an athena datasource sets `host`
- **THEN** each is refused, naming that field

#### Scenario: A CA certificate without TLS is refused
- **WHEN** a presto datasource built from fields sets `ca_certificate` and not `tls`
- **THEN** it is refused, naming `tls`

#### Scenario: A shipped type warns and still saves
- **WHEN** a postgres datasource that sets `http_path` is saved
- **THEN** the save succeeds with a warning naming `http_path` and type `postgres`

#### Scenario: Defaults raise no warning
- **WHEN** a postgres datasource that sets none of the new fields is saved, loaded and saved again
- **THEN** no warning is raised

#### Scenario: A raw URL skips the field requirements
- **WHEN** a databricks datasource has only a `connection_string` carrying a token and an `http_path`
- **THEN** it is not refused for missing `host` or `http_path` fields

#### Scenario: A datasource without a type
- **WHEN** a datasource with `host` set, no `type` and no `connection_string` builds its URL
- **THEN** a typed SLayer error naming the datasource and the missing `type` is raised

#### Scenario: Errors and printed forms carry no secret
- **WHEN** a datasource with `password`, `client_secret` and `ca_certificate` set is refused, and is
  printed
- **THEN** neither the error nor the printed form contains any of those values

#### Scenario: A CA certificate on a type that reads none is refused in both forms
- **WHEN** a databricks datasource and an athena datasource each set `ca_certificate`, once built from
  fields and once with a `connection_string`, and each is saved and is used to connect
- **THEN** all four are refused with the same typed error naming `ca_certificate`, and no engine is
  built

#### Scenario: A referenced connection string saves on every type
- **WHEN** a datasource of each type with a dialect, presto, oracle, redshift, athena, motherduck and spark
  included, is saved with `connection_string: ${DB_URL}`, with `DB_URL` unset
- **THEN** each save succeeds and stores `${DB_URL}`

#### Scenario: A referenced value skips its form check at save
- **WHEN** a spark datasource is saved with `transport: ${SPARK_TRANSPORT}`, and a motherduck datasource
  with `region: ${MD_REGION}`
- **THEN** both saves succeed

#### Scenario: A reference counts as set
- **WHEN** a databricks datasource with `http_path: ${HTTP_PATH}` and every other required field is saved
- **THEN** it is not refused for a missing `http_path`

#### Scenario: A malformed literal is still refused at save
- **WHEN** a presto datasource is saved with `connection_string: not a url`, and a spark datasource with
  `transport: carrier-pigeon`
- **THEN** both saves are refused as before

#### Scenario: A malformed resolved value is refused at connect
- **WHEN** a presto datasource saved with `connection_string: ${DB_URL}` connects with `DB_URL` set to
  `not a url`
- **THEN** it is refused with the same typed error a save of that literal raises, and no connection is
  attempted

#### Scenario: An unset variable is reported before the field rules
- **WHEN** a databricks datasource saved with `http_path: ${UNSET_HTTP_PATH}` connects with that variable
  unset
- **THEN** the error names the datasource and `UNSET_HTTP_PATH` as unset, and no field rule is reported
