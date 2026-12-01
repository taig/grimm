# Tag index at store size

`TagIndexBenchmark` in `store-postgres`'s tests measures the `text[]` tag column of `grimm_event` and its GIN index (`fastupdate = off`) at store size. It fails if Postgres plans Grimm's own read statement, or the condition of its append, without `grimm_event_tags`. It asserts no timings, since a shared CI runner can't hold to them. It prints what it measured.

It runs with every other Postgres suite. To run it alone: `sbt "store-postgres/testOnly io.taig.grimm.store.postgres.TagIndexBenchmark"`.

## The store

- 1,000,000 events, filled by one `INSERT … SELECT` through the index, the way appends write it
- 100,000 members, each with 10 events, spread over 10 consecutive shelves of 1,000. So a member's tag selects 10 events, a shelf's selects 1,000, and a member's and a shelf's together select one.
- five event types, and every query names all of them
- `ANALYZE` after filling, then 50 warm-up runs and 50 measured runs of each statement

## Results

2026-12-01, Apple M3 Pro, 18 GB, Docker 29.10.1, `postgis/postgis:18-3.7` with `fsync=off`, the suite running alone:

| Statement | Median | p95 |
| --- | --- | --- |
| A decision's read of one member's 10 events | 6.7 ms | 11.1 ms |
| A read of one member on one shelf, 1 event | 4.2 ms | 6.5 ms |
| A read of one shelf's 1,000 events | 33.1 ms | 70.3 ms |
| A conditional append of one event, its condition on one member | 6.0 ms | 8.7 ms |

Filling the million events took 27 s. Runs vary by up to a factor of two, more so when other suites share the container.

Postgres reads one or two tags through `grimm_event_tags`. An append condition whose decision read up to the current head scans the few positions after it through the primary key, and filters them by tag. A condition from further back goes through the GIN index.

Each figure includes Grimm's own work around the statement: reading the head first on a connection of its own, as a decision does, checking a connection out of the pool, and decoding the rows.
