## MODIFIED Requirements

### Requirement: slayer query takes a conformance
`slayer query` SHALL accept `--conformance` with the values `slayer` (the default) and `ossie-l3`, and `--result-binding` with the values `json` (the default) and `sql`, and SHALL run the query under that conformance and result binding exactly as the engine does (`queries/ossie-l3-binding`); in every output format the columns SHALL be printed in order, each row's values in column order. A strict refusal SHALL print as the command's one error line, starting with `OssieQueryError: <code>`; any other value SHALL be refused by the argument parser.

#### Scenario: A strict refusal through the CLI
- **WHEN** `slayer query '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "tickets.ticket_count"]}' --conformance ossie-l3` runs on the Appendix B retail model
- **THEN** it exits non-zero with one stderr line starting `OssieQueryError: E_PARTIAL_DIMENSION_REACHABILITY`, naming `customers.region` and `tickets.ticket_count`

#### Scenario: Output names through the CLI
- **WHEN** `slayer query '{"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}' --conformance ossie-l3` runs on the same model, alone and with `--result-binding sql`
- **THEN** the first output's columns are `customers.region`, `orders.total_amount`, `returns.total_amount`, and the second's `region`, `total_amount`, `total_amount`
