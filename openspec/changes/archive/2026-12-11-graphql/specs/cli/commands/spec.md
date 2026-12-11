## ADDED Requirements

### Requirement: serve takes --graphiql
`slayer serve` SHALL accept `--graphiql`, which serves the GraphiQL page at `GET /graphql` to a request that accepts `text/html`, as `graphql/requests` "GraphiQL page on request" states. Without the flag, `GET /graphql` SHALL serve no page.

#### Scenario: Flag given
- **WHEN** `slayer serve --graphiql` runs and a browser opens `GET /graphql` with `Accept: text/html`
- **THEN** the answer is the GraphiQL page, which sends its requests to the `POST /graphql` of its own address

#### Scenario: Flag not given
- **WHEN** `slayer serve` runs without `--graphiql` and a client sends `GET /graphql`
- **THEN** the answer is HTTP 405 with `Allow: POST`, and no GraphiQL page is served
