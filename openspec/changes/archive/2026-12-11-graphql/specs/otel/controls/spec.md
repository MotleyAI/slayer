## MODIFIED Requirements

### Requirement: Sensitive data needs an explicit opt-in
`SLAYER_OTEL_CAPTURE_CONTENT` SHALL be one switch for content: the executed SQL, exception messages and stack traces, full log records, and for GraphQL the document, the operation name, and each root field's alias and translated query. `on`, `1`, `true` and `yes`, in any case, SHALL turn it on. Any other value, or no value, SHALL leave it off. The switch SHALL apply to the `slayer` command. A library caller SHALL pass `otel.instrument(capture_content=True)`.

#### Scenario: Switch values
- **WHEN** `SLAYER_OTEL_CAPTURE_CONTENT=" TRUE "` is set
- **THEN** content capture is on, and with `sql` it is off
