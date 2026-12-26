# Grimm checks the extensions it needs and never creates them

Amends ADR 0020, whose `btree_gin` Grimm created itself under an advisory lock shared by every schema of the database. Amended by ADR 0059, under which acquiring a store creates its tables in a new schema, but no longer migrates them.

Acquiring a Postgres store derives the extensions its read models need, `btree_gin` if a GIN index joins equality columns, `btree_gist` if a GiST index does, and `cube` for points (ADR 0022), and looks them up in `pg_extension` before it creates or migrates anything. It refuses a database that lacks one as `Defect.MissingExtensions`, which carries the exact `CREATE EXTENSION IF NOT EXISTS …;` statements. Grimm never runs `CREATE EXTENSION`. We chose this, as the v0 spec (#54) asks, over creating them as #66 did, because creating an extension takes rights on the database that a store's role shouldn't need, and an operator who grants them once is better than a store that holds them always.

## Consequences

- A database is prepared once by whoever owns it. The test container creates every extension the lookup kinds need when it starts.
- A read model that needs no extension starts on a bare database, so an application without such lookups needs no preparation at all.
- The advisory lock for extensions is gone.
- Grimm names the extensions' types and functions, such as `cube`, without a schema, so an extension has to be installed in a schema on the store's `search_path`, as `CREATE EXTENSION` without `SCHEMA` does.
