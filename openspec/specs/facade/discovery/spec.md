# facade/discovery Specification

## Purpose
How a BI wire protocol (Postgres wire, Arrow Flight SQL) lets a tool discover the relations of SLayer SQL through
standard metadata: which relations belong to a model, which of their columns are measures, how they are related, and
how they are described (`relational_semantics.md` §11).

## Requirements

### Requirement: The wire catalog is the relation catalog
Every catalog answer of a wire protocol SHALL list the relations a data statement of the same caller can name
(`lang/relations`), read from one snapshot of the caller's storage view: the same datasets, under the same model and
dataset names, with the same fields and measures. A dataset marked hidden SHALL NOT be listed and SHALL stay
queryable. A field marked hidden SHALL NOT be listed as a column of its relation, by a catalog answer or by
`DESCRIBE`, and SHALL stay selectable by name. A dataset holding a field whose type has no wire type SHALL NOT be listed, as before this change. A
dataset or field the caller's storage view withholds SHALL appear in no answer. A query-backed dataset SHALL be listed
with the columns and types of its final stage.

#### Scenario: A hidden dataset
- **WHEN** a model holds a hidden dataset `audit`
- **THEN** no catalog answer lists `audit`, and `SELECT COUNT(*) FROM <model>.audit` returns its count

#### Scenario: A hidden field
- **WHEN** `emp` holds a hidden field `ssn`
- **THEN** no catalog answer and no `DESCRIBE` lists `ssn`, and `SELECT ssn FROM <model>.emp` returns its values

#### Scenario: A query-backed dataset
- **WHEN** a dataset is backed by a query whose final stage returns `region` (text) and `total` (an aggregate, numeric)
- **THEN** it is listed with exactly those two columns and those types

### Requirement: One schema per model
Each semantic model SHALL be one schema, named as the model is, holding one table per listed dataset of the model, so
`<model>.<dataset>` names a relation in metadata as it does in a statement. Datasets of a datasource that belong to no
named model SHALL be listed under the schema named as the datasource. `information_schema.schemata` and `tables`,
`pg_namespace` and `pg_class`, and Flight SQL's `GetDbSchemas` and `GetTables` SHALL agree. Two models holding a
dataset of the same name SHALL each list it. No schema SHALL be listed for a name that only resolves for
compatibility (`facade/statements` › Earlier schema names keep resolving).

#### Scenario: Schemas are models
- **WHEN** a store holds the model `scott_model` and a datasource `warehouse` with two standalone datasets
- **THEN** the schemas are `scott_model` and `warehouse` (beside the system schemas), `scott_model` lists `emp`, `dept`, `salgrade`, `pet` and `bonus`, and no `public` schema exists

#### Scenario: The doors agree
- **WHEN** the schemas and tables are read through `information_schema`, through `pg_catalog`, and through Flight SQL `GetDbSchemas` / `GetTables`
- **THEN** the three lists are equal

### Requirement: Measures are columns marked as measures
A listed relation's columns SHALL be its fields, in dataset order, then its dataset metrics as measure columns. A
model-scoped metric SHALL NOT be a column. In `information_schema.columns` a measure's `data_type` SHALL be its base
type name followed by ` MEASURE` (`int8 MEASURE`), and `column_kind` SHALL be `MEASURE` for a measure and `FIELD` for
a field; `udt_name`, `pg_attribute` / `pg_type` and a Postgres row description SHALL give a measure its base type
alone. Flight SQL SHALL give a measure's Arrow field its base Arrow type and, in the field's `ARROW:FLIGHT:SQL:TYPE_NAME`
metadata, the type name a field of that type has followed by ` MEASURE`, in a table schema of `GetTables` and in a statement's schema. A client
that ignores the marker SHALL read a measure column's metadata and values as those of an ordinary column of the base
type.

#### Scenario: information_schema.columns
- **WHEN** a client reads `information_schema.columns` for `scott_model.emp`
- **THEN** it lists `empno` … `deptno` with `column_kind = 'FIELD'`, then `sum_sal`, `avg_sal`, `emp_count`, `comm_count`, `sum_comm`, `avg_comm` with `column_kind = 'MEASURE'`; `emp_count` has `data_type = 'int8 MEASURE'` and `udt_name = 'int8'`

#### Scenario: A client that ignores the marker
- **WHEN** psycopg runs `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno`, and pyarrow reads the same statement over Flight SQL
- **THEN** each reads `n` as an integer column with integer values

#### Scenario: Flight field metadata
- **WHEN** a Flight SQL client reads the table schema of `scott_model.emp` with `GetTables(include_schema)`
- **THEN** the field `emp_count` is an Arrow integer whose type-name metadata is that of the integer field `deptno` followed by ` MEASURE`

#### Scenario: A model-scoped metric
- **WHEN** a model holds a model-scoped metric `sal_per_dept`
- **THEN** no relation lists it as a column

### Requirement: Every listed column is selectable under each conformance
Every field a wire catalog lists SHALL be selectable alone with `SELECT <field> FROM <schema>.<table>` under each
conformance, returning its values with the listed type. Every measure it lists SHALL be selectable with
`SELECT AGG(<measure>) FROM <schema>.<table>` under each conformance, and bare under `slayer`, returning its value with
the listed base type.

#### Scenario: Every column of every relation
- **WHEN** each column listed for the scott model is selected as above over the Postgres wire and over Flight SQL, under `slayer` and under `ossie-l2`
- **THEN** every selection succeeds and returns values of the listed type

### Requirement: Relationships are RELATIONSHIP constraints
Each stored relationship whose target relation is listed SHALL be one row of `information_schema.table_constraints` on its source relation, with
`constraint_type = 'RELATIONSHIP'` and `constraint_name` the relationship's name, and SHALL appear on no other
relation; one whose target is hidden, withheld or absent SHALL be listed by no catalog answer and by no `DESCRIBE`, and
SHALL stay usable in a statement. `information_schema.key_column_usage` SHALL hold one row per joined column pair, in order, with the source
column. SLayer's columns of `table_constraints` SHALL give the rest: `target_table_schema`, `target_table_name`,
`target_columns` (comma-separated, in pair order) and `relationship_cardinality` (`ONE_TO_ONE`, `ONE_TO_MANY`,
`MANY_TO_ONE` or `MANY_TO_MANY`; `MANY_TO_ONE` when none is stored). A relationship SHALL NOT be listed as a foreign
key.

#### Scenario: A relationship on its source
- **WHEN** a client reads `information_schema.table_constraints` where `constraint_type = 'RELATIONSHIP'`
- **THEN** `emp_to_dept` is listed on `scott_model.emp` with target `scott_model.dept`, target columns `deptno` and cardinality `MANY_TO_ONE`, and `dept` lists no constraint for it

#### Scenario: A self-relationship and two to one target
- **WHEN** `emp` carries `emp_to_manager` to itself, and a relation carries two relationships to one target
- **THEN** each is its own row under its own name

#### Scenario: A relationship to a hidden dataset
- **WHEN** `emp` carries a relationship to a hidden dataset `audit`
- **THEN** no catalog answer and no `DESCRIBE` lists that relationship or names `audit`, and a statement following it returns rows

### Requirement: Labels and descriptions are comments
A dataset's description SHALL be its table's comment and a field's or measure's description its column's comment
(`pg_description`, `obj_description`, `col_description`, and the `description` column of
`information_schema.columns`); a label SHALL be in the `label` column of `information_schema.columns`. Flight SQL
SHALL carry a column's description in its field's `ARROW:FLIGHT:SQL:REMARKS` metadata.

#### Scenario: A measure's description
- **WHEN** `sum_sal` is described as "Total salary"
- **THEN** `col_description` of that column, `information_schema.columns.description` and the Flight field's remarks each read "Total salary"

### Requirement: The metric and dimension registries are gone
`INFORMATION_SCHEMA.METRICS` and `INFORMATION_SCHEMA.DIMENSIONS` SHALL NOT exist: a statement reading one SHALL fail
as a statement reading an unknown relation does. No relation SHALL list or resolve a column named for a field and an
aggregation (`sal_sum`), `row_count`, or a quoted dotted path (`"dept.dname"`); the same values are written
`SUM(sal)`, `COUNT(*)` and `dept.dname`.

#### Scenario: A removed relation and name
- **WHEN** a client runs `SELECT * FROM INFORMATION_SCHEMA.METRICS`, `SELECT sal_sum FROM scott_model.emp` and `SELECT row_count FROM scott_model.emp`
- **THEN** the first fails naming the unknown relation and the others naming the unknown column, while `SELECT SUM(sal), COUNT(*) FROM scott_model.emp` returns one row
