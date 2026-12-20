## ADDED Requirements

### Requirement: An emitted identifier is one the database reads

Every identifier in SQL that SLayer emits for a database that declares the names it reads unquoted — a column, a
qualifier, a table, derived-table or CTE alias, or a CTE name, whether SLayer minted it or a user wrote it — SHALL be
one that database reads. A name that database cannot read unquoted SHALL be emitted quoted, exactly as written, at every occurrence in the statement, so its
definition and every read of it name the same object. This holds on every render path: the query statement and
every statement SLayer runs besides it (type probes, validation wraps, column-type probes, row and distinct counts).

Oracle declares its rule: a name is read unquoted only when it starts with a letter of any script and continues with
letters, digits, `_`, `$` or `#`; every other name SHALL be quoted on Oracle. A database that declares no rule keeps
sqlglot's quoting. A name a database reads unquoted SHALL be emitted as it is today, and no dialect's emitted SQL SHALL change other than by quoting a name that database cannot read unquoted.

#### Scenario: A grouped query ordered by a window runs on Oracle

- **WHEN** a query with population `orders` groups by `status` and orders by a window over its measure, on Oracle
- **THEN** every SLayer-minted identifier starting with `_` in the emitted SQL (the `_cm_<dataset>_windows` CTE name,
  the `_stage_inner` and `_outer` aliases, the `__slayer_id_<i>` and `__slayer_w_<i>` columns) is quoted at every
  occurrence
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected rows in the expected order

#### Scenario: A semi-join under a filter runs on Oracle

- **WHEN** a query with population `orders` filters on a field of a related dataset through a semi-join, on Oracle
- **THEN** no identifier in the emitted SQL is unquoted unless Oracle reads it unquoted
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected rows

#### Scenario: A multi-stage query runs on Oracle

- **WHEN** a query reads a previous stage's results (a `__slayer_stage_<name>` relation), on Oracle
- **THEN** the stage relation's name and every minted alias and column reading it are quoted at every occurrence
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected rows

#### Scenario: A first/last ranked pick runs on Oracle

- **WHEN** a query has a `first` or `last` aggregation compiled as a ranked subquery, on Oracle
- **THEN** the ranked subquery's minted aliases and columns are quoted at every occurrence
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected value

#### Scenario: A statement run besides the query quotes its minted names

- **WHEN** SLayer renders, for Oracle, a statement other than the query statement whose syntax holds a minted name
  starting with `_` (a type probe over a sample, a validation wrap)
- **THEN** that name is quoted at every occurrence

#### Scenario: Every name Oracle cannot read unquoted is quoted as written

- **WHEN** a statement for Oracle holds identifiers named `_x`, `__X`, `$x`, `#x` and `1x`, each as a column, a
  qualifier, a table alias, a derived-table alias and a CTE name
- **THEN** each is emitted quoted, with its case and characters exactly as written, at every occurrence

#### Scenario: A name Oracle reads unquoted is emitted as today

- **WHEN** a statement for Oracle holds identifiers named `a`, `Ab`, `x$y`, `x#y` and `ünï`, and an already-quoted
  `"_x"`
- **THEN** each is emitted exactly as it is today: the plain names unquoted, the quoted one quoted

#### Scenario: Other dialects are unchanged

- **WHEN** the same statements, with names starting with `_`, are rendered for every other dialect SLayer targets
- **THEN** the emitted SQL is byte-identical to what it is without this requirement
