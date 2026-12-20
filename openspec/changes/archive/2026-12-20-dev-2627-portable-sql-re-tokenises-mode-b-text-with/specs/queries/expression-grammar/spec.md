## MODIFIED Requirements

### Requirement: Ossie's grammar refusals hold under the strict conformances
Under `conformance="ossie"`, a filter using a construct the vendored `compliance/expressions/invalid.txt` lists — a `::` cast, a `?`, `:name` or `@name` parameter, a `[...]` array or subscript, a `{...}` literal, `LIKE ... ESCAPE`, a `*` or `t.*` outside a function call, or a query — SHALL fail with `E_INVALID_QUERY` before any database is read. Under `conformance="ossie"`, a `::` cast in a statement SHALL fail with the typed error naming `::` and its clause. Under the default conformance, `x::type` SHALL stay SLayer's spelling of `CAST(x AS type)`, and SLayer SHALL write it as `CAST(x AS type)` wherever it writes Ossie portable SQL.

#### Scenario: Each refusal holds in an ossie-l3 filter
- **WHEN** a query under `ossie` has a filter using each construct of `invalid.txt`'s "Constructs the grammar has no token or rule for" section, and separately a filter that is `SELECT a FROM t`
- **THEN** each fails with `E_INVALID_QUERY` and no SQL is executed

#### Scenario: A cast written with :: under ossie-l2
- **WHEN** `SELECT ename FROM scott_model.emp WHERE sal::int > 2000` runs under `ossie`
- **THEN** it fails with the typed error naming `::` and `WHERE`, while under `slayer` it returns the same rows as `CAST(sal AS INT) > 2000`

#### Scenario: A :: cast SLayer stores is written as CAST
- **WHEN** a dataset tool saves a field with expression `amount::int`
- **THEN** the stored portable expression is `CAST(amount AS int)` and the document passes the native validity check

#### Scenario: A :: cast to a multi-word or array type is written as CAST
- **WHEN** a dataset tool saves the fields `zoned` with expression `ts::TIMESTAMP WITH TIME ZONE` and `ids` with `codes::INT[]`
- **THEN** the stored portable expressions are `CAST(ts AS TIMESTAMP WITH TIME ZONE)` and `CAST(codes AS INT[])`, and a later save without edits stores them unchanged
