## ADDED Requirements

### Requirement: Query output as a box table
`slayer query`, in its query and `--sql` forms, SHALL take `--format box`, which prints the rows as a table with
borders and padded columns, followed by the row count. The default SHALL stay `table`, on a terminal too. A result with
no rows SHALL print `No results.`, and an `--explain` plan SHALL print under `--format box` as it does under `table`.

#### Scenario: The box is opt-in
- **WHEN** a query runs on a terminal, once with no `--format` and once with `--format box`
- **THEN** the first prints the ` | `-separated lines and the second prints the box table

#### Scenario: A plan under --format box
- **WHEN** a query runs with `--explain --format box`
- **THEN** it prints what `--explain` prints

### Requirement: The layout of a box table
A box table SHALL align a column to the right when it has a number format or its values are all numbers or NULL, and any
other column to the left. It SHALL write NULL as a blank cell, as `table` does, and a control character inside a value
or a column name as an escape, so each row is one line, and SHALL pad by terminal cells, counting a wide character as two and a
combining one as none.

#### Scenario: Numbers and text
- **WHEN** a box table holds a column of numbers with a NULL among them, and a text column
- **THEN** the numbers line up on the right, the NULL cell is blank and the text lines up on the left

### Requirement: A box table cuts long text to fit a terminal
On a terminal, a box table wider than the terminal SHALL cut long text values, marked `…`, down to the wider of the
column's name and 12 cells. A number or a column name SHALL never be cut, and off a terminal nothing SHALL be.

#### Scenario: A narrow terminal
- **WHEN** a result holds a long text value and a number, and the box table is wider than the terminal
- **THEN** the text is cut to fit and ends in `…`, and the number shows all its digits
