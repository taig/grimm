# The Postgres store builds its own pools from connection settings

Amended by ADR 0012: no `LISTEN` connection in v0. Amended by ADR 0036: the driver's exceptions stay behind the store as well. Amended by ADR 0058: besides its pools, every node holds one connection for as long as it has a store prepared or open.

`store-postgres` is constructed with connection settings (host, port, database, user, password, schema, pool sizes and an optional separate listen endpoint), not with the application's skunk session pool, and it opens every connection it uses itself. We chose this over taking a `Resource[F, Session[F]]`, as edomata does, even though the first application to be built on Grimm already runs a skunk pool it could share. There are two reasons. First, the driver stays out of Grimm's API, so it can change without breaking anyone, for the same reason lookup kinds are SQL templates (ADR 0001). Second, the store needs more than one kind of connection, and they have to be kept apart. The append's reveal pass fetches keys while that append holds a connection and the store-wide lock. If the key store drew from the same pool, the appenders queued on the lock could hold every connection, so the lock holder could never fetch its keys, and everything would stall until `lock_timeout`. So the key store always has a small pool of its own, even when it uses the same database and schema. `LISTEN` needs a direct connection that doesn't survive transaction pooling, so it gets its own endpoint.

## Consequences

- An application that also talks to the same database, such as edge SQL over the stable views, runs its own pool beside Grimm's. Size the database's connection limit for both.
- Grimm sets the session parameters it needs on its own connections (`plan_cache_mode = force_custom_plan`). Behind PgBouncer, which drops startup parameters it doesn't track, the role has to set it instead (`ALTER ROLE … SET`).
- Nothing in the application can share a transaction with an append. That was already the case, because the backend applies inline read models itself and hands out no session.
