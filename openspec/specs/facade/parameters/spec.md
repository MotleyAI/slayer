# facade/parameters Specification

## Purpose
How a value bound to a prepared statement on a BI wire protocol (Postgres wire, Arrow Flight SQL) enters the
statement: as a typed literal of the statement, never as text.

## Requirements

### Requirement: A bound value is a literal of the statement
A placeholder of a data statement (`lang/statements`: `$N` on the Postgres wire, `?` on Flight SQL) SHALL be bound to
the value the client sends, decoded by its wire type, and SHALL take part in the statement as a literal of that type
does. The statement's text SHALL NOT be rewritten: `$N` or `?` inside a string literal, a quoted identifier, a comment
or a dollar-quoted body is text and no placeholder. One `$N` MAY stand several times, and the numbers MAY appear in any
order. A value SHALL be accepted of every wire type a result column can have (boolean, integer, numeric, float, text,
date, time, timestamp, timestamp with time zone) and as NULL; a value of any other type SHALL be refused with an error
naming the type. A placeholder SHALL be accepted wherever a literal is: an operand, a function argument, an `IN` list
element, a `BETWEEN` bound, `LIMIT` and `OFFSET`.

#### Scenario: Values of each type
- **WHEN** a Postgres-wire client and a Flight SQL client each prepare `SELECT ename FROM scott_model.emp WHERE deptno = <p1> AND hiredate >= <p2> AND job = <p3> ORDER BY ename` and bind the integer `20`, the date `1981-01-01` and the text `ANALYST`
- **THEN** each returns `FORD`, `SCOTT`

#### Scenario: A placeholder in text is not one
- **WHEN** a Postgres-wire client prepares `SELECT '$1' AS a, ename /* $2 */ FROM scott_model.emp WHERE deptno = $1 -- $3` and binds `10`
- **THEN** the statement has one parameter, `a` is the text `$1` in every row, and the rows are those of department 10

#### Scenario: A text value is never SQL
- **WHEN** a client binds the text `x' OR '1'='1` to `SELECT ename FROM scott_model.emp WHERE job = $1`
- **THEN** no row is returned

#### Scenario: Repeated and reordered numbers
- **WHEN** a client prepares `SELECT ename FROM scott_model.emp WHERE sal > $2 AND deptno = $1 AND mgr <> $1` and binds `10`, `2000`
- **THEN** the statement has two parameters and returns the rows that predicate selects

#### Scenario: Limit, IN list and NULL
- **WHEN** a client prepares `SELECT ename FROM scott_model.emp WHERE deptno IN ($1, $2) AND comm IS NOT DISTINCT FROM $3 ORDER BY ename LIMIT $4` and binds `10`, `20`, NULL, `2`
- **THEN** it returns the first two names, by name, of the employees of departments 10 and 20 whose `comm` is NULL

#### Scenario: An unsupported value type
- **WHEN** a client binds a `bytea` value
- **THEN** the bind is refused with an error naming `bytea`

### Requirement: Parameters are counted and typed from the statement
The number of parameters of a prepared statement SHALL be the highest placeholder number it holds (the count of `?`
on Flight SQL), found by reading the statement, never by matching its text. A parameter's type SHALL be the type the
client declared for it; one the client left undeclared SHALL take the type of the value it is compared or combined
with where that is known, and text otherwise. A statement SHALL be describable before any value is bound, with the
columns and types it has once bound. Executing with a value missing SHALL be refused with an error naming the
parameter.

#### Scenario: Describe before bind
- **WHEN** a Postgres-wire client parses `SELECT ename, sal FROM scott_model.emp WHERE deptno = $1 AND hiredate > $2` declaring no types, and describes the statement
- **THEN** the parameter description holds an integer and a date type, and the row description a text and a numeric column

#### Scenario: A missing value
- **WHEN** a Flight SQL client executes a prepared `SELECT ename FROM scott_model.emp WHERE deptno = ?` without binding
- **THEN** it fails with an error naming parameter 1

### Requirement: An empty string bound to a non-text parameter is NULL
On the Postgres wire, an empty string bound, in text format, to a parameter whose type is not text SHALL be read as
NULL, as before this change.

#### Scenario: An empty date
- **WHEN** a client binds `''` to `$1` in `SELECT COUNT(*) AS n FROM scott_model.emp WHERE hiredate > $1`
- **THEN** the comparison is against NULL and `n` is 0

### Requirement: Flight SQL binds parameters
`CreatePreparedStatement` SHALL return the statement's parameter schema, one field per placeholder in order, beside
its result schema. A `DoPut` of `CommandPreparedStatementQuery` SHALL bind the one row of values it carries and return
a prepared-statement handle that carries the statement with those values; the server SHALL hold no state per handle,
so a handle stays usable for any number of `GetFlightInfo` and `DoGet` calls and after another client closes its own.
A `DoPut` carrying no row or more than one row SHALL be refused with an error saying one row is bound at a time; one
whose row does not match the parameter schema in count SHALL be refused naming both counts.

#### Scenario: Prepare, bind, execute
- **WHEN** a Flight SQL client prepares `SELECT ename FROM scott_model.emp WHERE deptno = ? ORDER BY ename`, binds `10`, and executes
- **THEN** the parameter schema holds one integer field, and the result is `CLARK`, `KING`, `MILLER`

#### Scenario: Rebinding
- **WHEN** the same client binds `20` to the same prepared statement and executes again
- **THEN** the result is the five employees of department 20

#### Scenario: Two rows
- **WHEN** a client's `DoPut` carries two rows of values
- **THEN** it is refused, saying one row is bound at a time
