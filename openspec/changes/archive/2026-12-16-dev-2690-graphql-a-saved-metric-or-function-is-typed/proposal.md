## Why

The GraphQL schema types each saved metric and each function under `aggregate` by planning a query for it, and that query carries no `variables`. When it reads a query variable that has no default, the engine refuses it, so the member is typed `Value` and the build logs a "has no returned type" warning: a saved metric that reads the variable, every member of a dataset whose SQL or filter reads it (70 warnings on one build), and a saved metric that reads a connected dataset whose filter reads it. Aggregation parameters already get a stand-in when typed; query variables get none.

## What Changes

- The typing query of each saved metric and each function field gets a stand-in for each query variable that the typed dataset, or a dataset connected to it by relationships either way, uses outside a `{? ?}` block with no default of its own: the typed dataset's default when it has one, else `0`. A `__slayer_` variable gets none.
- The stand-ins come from those datasets alone and reach no request's query; the type cache stays valid, since it is already keyed on the same datasets.
- `docs/reference/graphql.md` "Query variables" says how a member's type is planned, and no longer says that `POST /query` compares a missing SQL or filter variable as text: it refuses it.

## Capabilities

### New Capabilities

### Modified Capabilities
- `graphql/schema`: a new requirement that a member's type is planned with a stand-in for each query variable with no default.

## Impact

- `slayer/graphql/members.py`: the stand-in mapping per dataset, threaded into the typing query.
- `docs/reference/graphql.md`: the "Query variables" section.
- Tests: `tests/gql/test_member_types.py`, `tests/gql/test_variables.py`.
- No API, storage or dependency change; schema types of affected members change from `Value` to their returned type.
