## RENAMED Requirements
- FROM: `### Requirement: The default conformance returns only fields for a top-level star`
- TO: `### Requirement: The default conformance reads a top-level star as its columns`

## MODIFIED Requirements

### Requirement: The default conformance reads a top-level star as its columns
Under `slayer`, `*` and `<relation>.*` in the outermost select list — of the statement, or of each branch of an
outermost set operation — SHALL be read as the explicit list of the relation's listed fields, in their declared
order, followed by its listed measure columns, in catalog order: the statement SHALL then mean what it means with
that list written in the star's place, bare measures read as `The default conformance reads a bare measure as its
evaluation` gives, `DISTINCT`, grouping, joins, `LIMIT` and `OFFSET` included. A relation with no measure column SHALL
expand to its fields alone, its rows unchanged. In a subquery or CTE, `*` SHALL carry fields and measure columns alike
under every conformance.

#### Scenario: Star over a relation with measures
- **WHEN** `SELECT * FROM scott_model.dept ORDER BY deptno` runs under `slayer`
- **THEN** it returns the four department rows with columns `deptno`, `dname`, `loc`, `dept_count`, each department's count of 1

#### Scenario: Star means its explicit list
- **WHEN** `SELECT * FROM scott_model.emp`, `SELECT DISTINCT * FROM scott_model.emp`, `SELECT d.* FROM scott_model.dept d JOIN scott_model.emp e ON d.deptno = e.deptno`, `SELECT * FROM scott_model.dept UNION ALL SELECT * FROM scott_model.dept`, `WITH x AS (SELECT * FROM scott_model.dept) SELECT * FROM x` and `SELECT * FROM scott_model.emp LIMIT 0` run under `slayer`
- **THEN** each answers exactly as the same statement with every star replaced by its relation's fields then measure columns: the same columns and rows, or the same refusal

#### Scenario: A relation without measures
- **WHEN** a relation `notes` has no measure column and holds two identical rows, and `SELECT * FROM <model>.notes` runs under `slayer`
- **THEN** it returns both rows

#### Scenario: Ossie Layer 2 keeps its refusal
- **WHEN** `SELECT * FROM scott_model.dept` runs under `ossie-l2`
- **THEN** it is refused as before this change, naming the top-level `*`
