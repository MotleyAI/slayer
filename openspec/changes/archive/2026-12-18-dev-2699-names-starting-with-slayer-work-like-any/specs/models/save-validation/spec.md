## REMOVED Requirements

### Requirement: Dataset query variables do not use the reserved prefix
**Reason**: The translator's own query variables are now chosen distinct from every dataset and client variable (`graphql/requests` › The translator never reads a member by an alias), so no variable name needs to be kept free for them.
**Migration**: None. A dataset whose query variable starts with `__slayer_` saves and loads like any other; GraphQL treats the variable as any other variable that starts with `__` (`graphql/schema` › One object type and one aggregate type per dataset).
