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
`MANY_TO_ONE` or `MANY_TO_MANY`; `MANY_TO_ONE` when none is stored). A relationship SHALL be listed as a foreign key
only as `Primary and foreign keys are listed where the model declares a key` gives, beside its `RELATIONSHIP` row.

#### Scenario: A relationship on its source
- **WHEN** a client reads `information_schema.table_constraints` where `constraint_type = 'RELATIONSHIP'`
- **THEN** `emp_to_dept` is listed on `scott_model.emp` with target `scott_model.dept`, target columns `deptno` and cardinality `MANY_TO_ONE`, and `dept` lists no `RELATIONSHIP` row for it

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

### Requirement: Primary and foreign keys are listed where the model declares a key
A listed relation whose dataset marks fields `primary_key`, every one of them listed, SHALL have one primary key named
`<dataset>_pkey` over those fields in field order. A stored relationship SHALL be one foreign key, named
`<relationship>_fkey`, exactly when the relation it references has a listed primary key, the relationship pairs each column of
that key exactly once and no other column, and its cardinality has a one side: a `MANY_TO_ONE` relationship (also
when none is stored) and a `ONE_TO_ONE` one SHALL be held by its source, referencing its target; a `ONE_TO_MANY` one
SHALL be held by its target, referencing its source; a `MANY_TO_MANY` one SHALL be no foreign key. A foreign key's
columns SHALL be ordered by the referenced key's columns. Both kinds SHALL be listed alike in `pg_constraint`
(`contype` `p` or `f`, with `conkey`, and `confrelid` and `confkey` for a foreign key), in `pg_index` and `pg_class` for
a primary key's index, in `information_schema.table_constraints` (`PRIMARY KEY`, `FOREIGN KEY`), `key_column_usage`
(with `position_in_unique_constraint` for a foreign key), `referential_constraints` and `constraint_column_usage`, and
through Flight SQL's `GetPrimaryKeys`, `GetImportedKeys`, `GetExportedKeys` and `GetCrossReference`, from the same
snapshot. A dataset with a hidden or withheld key field SHALL have no primary key and be referenced by no foreign key.

#### Scenario: A many-to-one relationship to a key
- **WHEN** `emp` declares `empno` as its key, `dept` declares `deptno`, and `emp_to_dept` joins `emp.deptno` to `dept.deptno` with no stored cardinality
- **THEN** `pg_constraint` lists `emp_pkey` and `dept_pkey` with `contype = 'p'`, and `emp_to_dept_fkey` on `emp` with `contype = 'f'`, `confrelid` the oid of `dept` and `conkey` / `confkey` the attribute numbers of `emp.deptno` / `dept.deptno`; `information_schema` lists the same three constraints with their key columns; Flight's `GetImportedKeys` for `emp` and `GetExportedKeys` for `dept` each return that foreign key

#### Scenario: Each cardinality
- **WHEN** three relationships from `a` to `b` pair `a.b_id` with `b`'s key `id`, as `MANY_TO_ONE`, `ONE_TO_ONE` and `MANY_TO_MANY`, and one from `b` to `a` pairs `b.id` with `a.b_id` as `ONE_TO_MANY`
- **THEN** the `MANY_TO_ONE`, `ONE_TO_ONE` and `ONE_TO_MANY` ones are each a foreign key held by `a` over `b_id` referencing `b_pkey`, and the `MANY_TO_MANY` one is none

#### Scenario: A composite key
- **WHEN** `lines` declares the key `(order_id, line_no)` and `shipments` carries a relationship pairing `shipments.line_no` with `lines.line_no` and `shipments.order_id` with `lines.order_id`
- **THEN** the foreign key's columns are `order_id`, `line_no` in that order, referencing `lines_pkey`

#### Scenario: No key, a partial key, a hidden key
- **WHEN** a relationship references a dataset with no declared key, another references only one column of a two-column key, and a third references a dataset whose key field is hidden
- **THEN** none is a foreign key, the hidden-key dataset has no primary key, and each relationship keeps its `RELATIONSHIP` row

### Requirement: The catalog relations are Postgres's
Every `pg_catalog` relation a wire protocol answers SHALL have the columns, column types and column order Postgres 14
gives it, with every `int2vector`, `oidvector` and array column an array whose elements are read with Postgres's
1-based subscripts, `unnest`, `generate_subscripts`, `= ANY(…)` and `array_length`, and an empty array where Postgres
has one. A `pg_catalog` relation a driver reads that holds nothing here (`pg_sequence` among them) SHALL be answered
empty with its Postgres columns. `format_type(oid, typmod)` SHALL return Postgres's name for every type the catalog
lists (`bigint`, `double precision`, `boolean`, `text`, `date`, `timestamp without time zone`, `time without time
zone`), `'???'` for an unknown oid and `'-'` for oid 0, and `json_build_object`, `pg_get_serial_sequence`, `pg_get_expr`,
`pg_get_constraintdef` and `information_schema._pg_expandarray` SHALL return what Postgres returns over the same rows,
and `pg_get_indexdef` the index's `CREATE UNIQUE INDEX` statement as SLayer writes Postgres SQL.

#### Scenario: SQLAlchemy reflects a table
- **WHEN** SQLAlchemy 1.4's Postgres inspector reads the columns, primary key, foreign keys, indexes, unique and check constraints and comment of `jaffle_shop.orders`
- **THEN** each call succeeds; the columns carry their Postgres types, the primary key is `id`, and the foreign keys hold `customer_id` → `customers.id`

#### Scenario: pgjdbc's key queries
- **WHEN** pgjdbc's `getPrimaryKeys` and `getImportedKeys` run for `orders`
- **THEN** they return `orders_pkey` over `id`, and the foreign key from `customer_id` to `customers.id`

#### Scenario: Array columns
- **WHEN** a client runs `SELECT conkey[1], array_length(conkey, 1) FROM pg_catalog.pg_constraint WHERE conname = 'orders_pkey'` and `SELECT a.attname FROM pg_catalog.pg_attribute a, pg_catalog.pg_constraint c WHERE c.conname = 'orders_pkey' AND a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)`
- **THEN** the first returns `(1, 1)` and the second `id`

#### Scenario: format_type
- **WHEN** a client runs `SELECT format_type(20, -1), format_type(701, -1), format_type(1114, -1), format_type(99999, -1), format_type(0, -1)`
- **THEN** it returns `bigint`, `double precision`, `timestamp without time zone`, `'???'` and `'-'`
