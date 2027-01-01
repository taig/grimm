# Lookup kinds are a closed set that Grimm ships

Supersedes ADR 0001. Extended by ADR 0052, which adds `StartsWith` to the set. Extended by ADR 0055, which adds an answer, `counted`, and no kind. Extended by ADR 0061, which adds `ContainsNone` to the set. Extended by ADR 0075, which adds `Due` to the set, for the rows that are due, the most urgent first.

The lookup kinds a read model can declare are a closed set that Grimm ships: `Equal`, `Range`, `Contains`, `Ascending`, `Descending`, `Near` and `Overlaps`. Each comes with an in-memory and a Postgres implementation, and Grimm's own test suite proves that the two return the same rows, in the same order, with the same pages. Applications can't define kinds. We chose this over ADR 0001's open set of kinds, with Postgres implementations as SQL templates written by the application, because Grimm's point is that the in-memory store keeps the guarantees of the Postgres store, so tests can run against it. An application kind is written twice, once per store, and proving the two agree was the application's job (the published agreement kit). A closed set puts that burden on Grimm, where it is paid once.

## Consequences

- The kinds the first application needs are in the set: equality, ranges, membership, ordering, nearness (instead of PostGIS reads) and range overlap (instead of multirange columns). A kind it needs later is a change to Grimm, not code in the application.
- `Store` loses its `Kinds` type parameter, and `.supporting(…)`, the capability proof, `store-postgres-testkit` and the `geo`/`geo-postgres` modules go away. `Near` lives with the other kinds.
- How a kind is implemented in Postgres becomes internal. SQL templates may stay as the implementation technique, but they are no longer an API.
- A read that no kind expresses still has edge SQL against the read model's view. Such a read is tested against Postgres only.
