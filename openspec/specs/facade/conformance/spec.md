# facade/conformance Specification

## Purpose
How a client of a BI wire protocol (Postgres wire, Arrow Flight SQL) chooses the conformance its statements are read
under, so the Ossie Layer 2 interface is reachable where its discovery channels are.

## Requirements

### Requirement: A connection selects its conformance
Every data statement of a connection SHALL be read under the connection's conformance (`lang/conformance`), `slayer`
unless the client chose otherwise. On the Postgres wire the client SHALL be able to choose it with the startup
parameter `options=-c slayer.conformance=<value>` and with `SET slayer.conformance = <value>` (also `TO`, quoted or
bare); `RESET slayer.conformance` SHALL restore the startup value, and `SHOW slayer.conformance` and
`current_setting('slayer.conformance')` SHALL return the current one. On Flight SQL the client SHALL choose it per call
with the header `x-slayer-conformance`. The values SHALL be `slayer` and `ossie`, in any letter case. The value
`ossie-l2` SHALL be read as `ossie`: the Postgres wire SHALL answer its choice with one NOTICE naming `ossie`, Flight
SQL, which has no channel for it, SHALL log the deprecation on the server, and `SHOW slayer.conformance` and
`current_setting('slayer.conformance')` SHALL return `ossie`. Any other value SHALL be refused with an error naming
`slayer` and `ossie`, on the Postgres wire with SQLSTATE `22023`, leaving the conformance unchanged. The value
`ossie-l3` SHALL be refused so, with a message that Ossie Layer 3 has no SQL query representation and is taken with a
native query by the REST API, MCP, the Python client and the CLI. The conformance SHALL NOT change what the catalog
advertises (`facade/discovery`).

#### Scenario: The default
- **WHEN** a client connects without the setting and runs `SELECT deptno, sum_sal FROM scott_model.emp ORDER BY deptno`
- **THEN** it returns the three department rows, the bare measure evaluated

#### Scenario: A startup option
- **WHEN** a client connects with `options=-c slayer.conformance=ossie` and runs the same statement, then `SELECT deptno, AGG(sum_sal) FROM scott_model.emp GROUP BY deptno`
- **THEN** the first is refused with the `AGG(sum_sal)` hint, and the second returns the three rows

#### Scenario: SET, SHOW and RESET
- **WHEN** a client connected with the default runs `SET slayer.conformance = 'ossie'`, `SHOW slayer.conformance`, `RESET slayer.conformance`, `SHOW slayer.conformance`
- **THEN** the two `SHOW`s return `ossie` and `slayer`

#### Scenario: A Flight header
- **WHEN** a Flight SQL client sends `SELECT deptno, sum_sal FROM scott_model.emp` with `x-slayer-conformance: ossie`, and again without the header
- **THEN** the first is refused and the second returns rows

#### Scenario: An unknown value
- **WHEN** a Postgres-wire client runs `SET slayer.conformance = 'strict'`
- **THEN** it fails with `22023` naming `slayer` and `ossie`, and the conformance is unchanged

#### Scenario: Ossie Layer 3
- **WHEN** a Postgres-wire client runs `SET slayer.conformance = 'ossie-l3'`, and a Flight SQL client sends a statement with `x-slayer-conformance: ossie-l3`
- **THEN** each is refused naming the doors that take a native query under `ossie`, and the Postgres-wire conformance is unchanged

#### Scenario: The deprecated spelling
- **WHEN** a Postgres-wire client runs `SET slayer.conformance = 'ossie-l2'` and `SHOW slayer.conformance`, then `SELECT deptno, sum_sal FROM scott_model.emp`, and a Flight SQL client sends that statement with `x-slayer-conformance: ossie-l2`
- **THEN** the `SET` is answered with one NOTICE naming `ossie`, the `SHOW` returns `ossie`, and both statements are refused as under `ossie`
