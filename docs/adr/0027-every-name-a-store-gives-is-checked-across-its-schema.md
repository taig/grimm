# Every name a store gives is checked across its schema

Amends ADR 0019, whose refusal looked at one read model's columns and lookup indexes at a time. Implements the identifier refusals of #74.

In Postgres, every table, view and index of a schema shares one namespace, and Postgres silently cuts a name to 63 bytes. A read model's names could clash with another read model's, or with Grimm's own tables, without any single read model looking wrong: `VisitingV1`'s view is `visiting_v1`, the table of `Visiting`'s first version, `GrimmEvent`'s view is the table of events, and the lookups `byShelf` and `by_shelf` share an index. Acquiring a store now derives every name its read models give, in both stores, and refuses the first one, in their declared order, that is empty, starts with `grimm_`, exceeds 63 bytes, or is given twice: columns within their table, and tables, views and indexes across the schema. `Defect.Unnameable` names the read model, the name and why, and for a clash the read model that gave the name first. We chose one store-wide check over refusing in Postgres alone, which the ticket asked for, because ADR 0019 already has the in-memory store refuse exactly what Postgres would, so a model that passes its fast tests also starts on Postgres.

## Consequences

- Grimm names each read model table's primary key itself, `<table>_pkey`, which is the name Postgres would have picked. Postgres picks another name when that one is taken, so leaving it to Postgres would let a later view or index fail to create. Checking that name too means a version's table name has at most 58 bytes.
- The schema name is checked before any connection opens, as `Defect.UnnameableSchema`: an empty name isn't valid, and a cut name would share its schema with another name's, but not the advisory locks, which are keyed by `hashtext` of the whole name.
- Versions that are stored but no longer declared aren't checked. A new read model whose view is the table of a version that is no longer declared fails on Postgres's own error.
