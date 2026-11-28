# Postgres lookup kinds are declared as SQL templates, not driver code

Superseded by ADR 0011.

A lookup kind's Postgres implementation is data: a column type, a write template that turns the extracted value into the column value, an index method with its operator class, and a predicate template (filter) or key template (ordering, also used for the cursor). Values and arguments cross as `jsonb` parameters encoded through the kind's schemas and are cast inside the template, with named holes checked when the store starts. We chose this over letting each kind write the Postgres driver's own fragments so that applications never depend on the driver Grimm picks, the driver can change without breaking anyone's kinds, and kinds stay introspectable values that the event model can export.

## Consequences

- Templates are untyped strings until startup, so a typo in an application's kind fails at boot rather than at compile time. The agreement kit (`store-postgres-testkit`) is what proves a kind's Postgres and in-memory implementations return the same rows.
- Every argument pays a `jsonb` encode and cast. That cost is accepted as small next to the lookup itself.
- In-memory implementations remain plain functions: they are opaque leaves, like decisions and upcasters.
